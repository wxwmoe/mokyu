use crate::{
    app::App,
    authorization::Principal,
    content::codec,
    control::{managed_keys, recovery},
    model::journal::{
        record::Material,
        restore::{Progress, Selection, Unlocked},
    },
    storage::{
        journal::{import::Import, source},
        marker, model,
    },
};
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

async fn fresh_key(app: &App, job: Uuid) -> Result<Uuid> {
    let name = format!("journal-write-{}", job.simple());
    if let Some(key) = app.managed_keys.resolve_block(&name).await? {
        return Ok(key.id);
    }
    Ok(managed_keys::create_record(
        app,
        &Principal::System,
        managed_keys::ManagedKeyInput {
            name,
            purpose: "block".into(),
            algorithm: Some("aes-256-gcm".into()),
        },
    )
    .await?
    .id)
}

async fn restore(app: &App, id: Uuid, token: Uuid, progress: &mut Progress) -> Result<()> {
    #[cfg(feature = "fault-injection")]
    crate::faults::point("journal-recovery-before-import").await;
    let job = app.journal.recovery(id).await?;
    let mut unlocked = Unlocked::open(&job.source, id, &app.secrets.credential_key)?;
    let Selection {
        project,
        buckets,
        destination,
        exclusive_takeover,
        complete_journal_upload,
    } = job.selection.context("missing recovery selection")?.0;
    let target = job.target_storage.context("missing recovery target")?;
    let native_scan = if let Some(native) = &unlocked.native {
        let scan = recovery::native::scanner(
            app,
            unlocked
                .source
                .connection
                .cluster_id
                .context("missing recovery cluster")?,
            native.backup_group.clone(),
        )
        .await?;
        let data =
            if exclusive_takeover && app.storage_records.enabled_by_id(target).await?.is_none() {
                scan.recover(
                    native.catalog,
                    &unlocked.source,
                    &native.head,
                    &app.storage.disk,
                    Some(&unlocked.cut),
                )
                .await?
            } else if native.backup_group.is_some() {
                scan.map(
                    native.catalog,
                    &unlocked.source,
                    &native.head,
                    &app.storage.disk,
                    Some(&unlocked.cut),
                    false,
                )
                .await?
            } else {
                scan.replay(
                    native.catalog,
                    &unlocked.source,
                    &native.head,
                    &app.storage.disk,
                    Some(&unlocked.cut),
                )
                .await?
            };
        Some((scan, data))
    } else {
        None
    };
    let source_store = if let (Some((scan, _)), Some(native)) = (&native_scan, &unlocked.native)
        && let Some(group) = &native.backup_group
    {
        ensure!(!exclusive_takeover, "a backup source is read-only");
        let archive = crate::storage::native::recovery::archive::Archive::new(
            scan.clone(),
            native.catalog,
            unlocked.source.connection.id,
            group,
        )?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("journal-backup-source-opened").await;
        model::Store::connect_native(
            &unlocked.source.connection,
            source::options(),
            crate::storage::native::store::Authority::Recovery(Arc::new(archive)),
            None,
        )?
    } else {
        recovery::native::connect(app, &unlocked.source.connection)?
    };
    let origin = source_store.backend.clone();
    let source_storage = unlocked.source.connection.id;
    let local = crate::storage::journal::local::Local::new(&unlocked.source.connection)?;
    let mut pin = match &local {
        Some(l) => Some(l.lock(exclusive_takeover).await?),
        None => None,
    };
    let doc = marker::Document::probe(origin.as_ref())
        .await?
        .context("missing recovery marker")?;
    let existing = marker::journal(&doc.value)?.context("journal descriptor disappeared")?;
    ensure!(
        marker::identity(&doc.value)?.storage_id == source_storage
            && (existing == unlocked.source.journal
                || unlocked
                    .claim
                    .as_ref()
                    .is_some_and(|claim| claim.descriptor == existing)),
        "source ownership changed"
    );
    if native_scan.is_none()
        && exclusive_takeover
        && (unlocked.claim.is_none() || local.is_some() && existing == unlocked.source.journal)
    {
        if complete_journal_upload {
            unlocked.cut = unlocked
                .source
                .salvage(origin.as_ref(), &unlocked.cut)
                .await?;
        } else {
            let (_, latest) = unlocked
                .source
                .view_locked(origin.as_ref(), None, None, local.as_ref())
                .await?;
            ensure!(
                latest == unlocked.cut,
                "journal advanced after exclusive preview"
            );
        }
    }
    let selected = buckets.keys().copied().collect::<BTreeSet<_>>();
    let (native_scan, catalog, cut) = match native_scan {
        Some((scan, (catalog, cut))) => (Some(scan), catalog, cut),
        None => {
            let (catalog, cut) = unlocked
                .source
                .view_locked(
                    origin.as_ref(),
                    Some(&unlocked.cut),
                    (!exclusive_takeover).then_some(&selected),
                    local.as_ref(),
                )
                .await?;
            (None, catalog, cut)
        }
    };
    if !exclusive_takeover {
        drop(pin.take());
    }
    let mut required = BTreeSet::new();
    for bucket in buckets.keys() {
        ensure!(
            catalog.buckets.contains_key(bucket),
            "bucket missing at selected recovery point"
        );
        required.extend(catalog.required_keys(*bucket)?);
    }
    // Native physical IDs are unique within a deployment. Check before taking ownership.
    if unlocked.claim.is_none() {
        use crate::model::journal::record::Kind;
        for bucket in &selected {
            let mut after = Vec::new();
            loop {
                let page = catalog.materials_after(*bucket, &after)?;
                let Some((last, _)) = page.last() else { break };
                after.clone_from(last);
                let mut ids = BTreeMap::<Kind, BTreeSet<Uuid>>::new();
                for (_, material) in page {
                    match material {
                        Material::Chunk { chunk } => {
                            ids.entry(Kind::Member).or_default().insert(chunk.uuid);
                            ids.entry(Kind::Chunk)
                                .or_default()
                                .insert(chunk.location_id);
                        }
                        Material::Member { pack, chunk, .. } => {
                            ids.entry(Kind::Member).or_default().insert(chunk.uuid);
                            let reference = crate::model::journal::record::Reference {
                                kind: Kind::Pack,
                                id: pack,
                                member: None,
                            };
                            let Material::Pack { pack } = catalog.material(reference)? else {
                                anyhow::bail!("invalid recovery pack");
                            };
                            ids.entry(Kind::Pack).or_default().insert(pack.location_id);
                        }
                        Material::Raw { source } => {
                            ids.entry(Kind::Raw).or_default().insert(source.location_id);
                        }
                        Material::Fragment { id, .. } => {
                            ids.entry(Kind::Fragment).or_default().insert(id);
                        }
                        Material::Pack { .. } => anyhow::bail!("invalid standalone pack range"),
                    }
                }
                for (kind, ids) in ids {
                    let ids: Vec<_> = ids.into_iter().collect();
                    ensure!(
                        !app.journal
                            .recovery_location_conflict(target, kind, &ids)
                            .await?,
                        "recovery data is already registered on another storage in this deployment"
                    );
                }
            }
        }
    }
    for key in &required {
        ensure!(
            !app.journal
                .recovery_key_conflict(&catalog.key(*key, &unlocked.source)?)
                .await?,
            "historical key is in use for new encryption"
        );
    }
    if exclusive_takeover {
        if unlocked.claim.is_none() {
            let key = codec::Key::new("aes-256-gcm", unlocked.source.material)?;
            unlocked.claim = Some(crate::storage::journal::history::Claim::freeze(
                &existing,
                source_storage,
                cut.point.clone(),
                &app.secrets.credential_key,
                &key,
                !required.is_empty(),
                doc.revision(),
                native_scan.is_some(),
            )?);
            app.journal
                .recovery_intent(id, token, &unlocked.seal(id, &app.secrets.credential_key)?)
                .await?;
        }
        if native_scan.is_some() {
            if app.storage_records.enabled_by_id(target).await?.is_none() {
                recovery::register(
                    app,
                    &unlocked,
                    unlocked.source.connection.identity_marker.clone(),
                    None,
                )
                .await?;
            }
            if existing == unlocked.claim.as_ref().unwrap().descriptor {
                native_takeover(
                    app,
                    id,
                    token,
                    &unlocked,
                    native_scan.as_ref().unwrap(),
                    source_store
                        .native
                        .as_ref()
                        .context("missing native source")?,
                    !required.is_empty(),
                )
                .await?;
            }
        } else {
            let claim = unlocked.claim.as_ref().unwrap();
            let descriptor = &claim.descriptor;
            #[cfg(feature = "fault-injection")]
            crate::faults::point("journal-takeover-intent").await;
            let value = if existing == *descriptor {
                claim.verify(origin.as_ref()).await?;
                doc.value
            } else {
                ensure!(
                    existing == unlocked.source.journal && claim.revision == doc.revision(),
                    "takeover source revision changed"
                );
                claim.publish(origin.as_ref(), local.as_ref()).await?;
                #[cfg(feature = "fault-injection")]
                crate::faults::point("journal-takeover-history").await;
                let write = match &local {
                    Some(local) => {
                        doc.set_local_locked(origin.as_ref(), local, descriptor)
                            .await
                    }
                    None => doc.set_journal(origin.as_ref(), descriptor).await,
                };
                match write {
                    Ok(updated) => updated,
                    Err(error) => {
                        let read = marker::Document::read(origin.as_ref())
                            .await?
                            .context("cannot verify takeover")?;
                        if marker::journal(&read.value)?.as_ref() != Some(descriptor) {
                            return Err(error);
                        }
                        read.value
                    }
                }
            };
            drop(pin.take());
            let write_key = if required.is_empty() {
                None
            } else {
                Some(fresh_key(app, id).await?)
            };
            #[cfg(feature = "fault-injection")]
            crate::faults::point("journal-recovery-claimed").await;
            recovery::register(app, &unlocked, value, write_key).await?;
            app.journal
                .recovery_adopt(id, token, target, descriptor)
                .await?;
        }
    }
    let row = app
        .storage_records
        .enabled_by_id(target)
        .await?
        .context("destination storage is disabled")?;
    let to = model::Connection::unprotect(&model::Record::from(row), &app.secrets.credential_key)?;
    let destination_store = recovery::native::connect(app, &to)?.backend;
    marker::verify_store(destination_store.as_ref(), &to.identity_marker).await?;
    if !exclusive_takeover {
        ensure!(
            destination == Some(target) && source_storage != target,
            "invalid copy scope"
        );
        if !required.is_empty() && app.managed_keys.for_storage(target).await?.is_none() {
            let key = fresh_key(app, id).await?;
            let name = app.storage_records.view(target).await?.name;
            crate::control::storage::set_current_key(app, name, Some(key.to_string())).await?;
        }
    }
    let mut keys = BTreeMap::new();
    for kid in required {
        let k = &catalog.key(kid, &unlocked.source)?;
        let protected = codec::protect(
            &k.material,
            &app.secrets.credential_key,
            format!("managed-key-{kid}").as_bytes(),
        )?;
        app.journal.recovery_key(id, token, k, &protected).await?;
        keys.insert(kid, codec::Key::new(&k.algorithm, k.material)?);
        app.storage.ensure_key_loaded(Some(kid)).await?;
        ensure!(
            app.secrets.key_for_id(Some(kid)).is_some_and(
                |loaded| loaded.algorithm == k.algorithm && loaded.material == k.material
            ),
            "recovery key material differs"
        );
    }
    let source_layout = crate::storage::location::Layout::for_local(local.is_some());
    let import = Import {
        source_layout,
        target_layout: crate::storage::location::Layout::for_local(to.r#type == "local"),
        app,
        job: id,
        token,
        target,
        same: exclusive_takeover,
        origin: origin.clone(),
        destination: destination_store,
        client: (to.r#type == "s3")
            .then(|| source::client(&to))
            .transpose()?,
        keys,
        catalog: &catalog,
    };
    let mut errors = Vec::new();
    for (bucket, name) in &buckets {
        let src = &catalog.buckets[bucket];
        let generation = src.generation.parse()?;
        let (_, published, after) = app
            .journal
            .recovery_bucket(
                id,
                token,
                *bucket,
                name,
                generation,
                src.sequence.parse()?,
                exclusive_takeover,
            )
            .await?;
        if !published {
            let result: Result<()> = async {
                let mut after = after.unwrap_or_default();
                loop {
                    let mut batch = Vec::with_capacity(64);
                    let mut spans = 0;
                    while batch.len() < 64 && spans < 512 {
                        let Some(change) = catalog.next_object(*bucket, generation, &after)? else {
                            break;
                        };
                        let locations = Vec::with_capacity(change.ranges.len());
                        after = change.key.clone().context("missing recovery object key")?;
                        spans += change.ranges.len();
                        batch.push((change, locations));
                    }
                    if batch.is_empty() {
                        break;
                    }
                    import.resolve(*bucket, &mut batch).await?;
                    app.journal.recovery_items(id, token, &batch).await?;
                }
                app.journal
                    .recovery_publish(id, token, *bucket, project, target)
                    .await?;
                Ok(())
            }
            .await;
            if let Err(e) = result {
                errors.push(format!("{name}: {e}"));
                continue;
            }
        }
        app.journal.recovery_clean_items(id, token, *bucket).await?;
        if !progress.recovered_buckets.contains(name) {
            progress.recovered_buckets.push(name.clone());
        }
    }
    ensure!(errors.is_empty(), "{}", errors.join(", "));
    if exclusive_takeover {
        let mut files = origin.list(None);
        let mut candidates = 0;
        while let Some(file) = files.try_next().await? {
            let key = file.location.as_ref();
            let addr = source_layout.parse_chunk_or_pack(key).or_else(|| {
                key.strip_prefix("objects/")
                    .and_then(|name| source_layout.parse_name(name))
            });
            if let Some(addr) = addr {
                use crate::model::journal::record::{Kind, Reference};
                let kind = if key.starts_with("objects/") {
                    Kind::Raw
                } else if key.starts_with("packs/") {
                    Kind::Pack
                } else {
                    Kind::Chunk
                };
                if catalog.known(Reference {
                    kind,
                    id: addr,
                    member: None,
                })? {
                    continue;
                }
                app.journal
                    .recovery_orphan(id, token, addr, key, i64::try_from(file.size)?)
                    .await?;
                candidates += 1;
            }
        }
        progress.candidate_files = candidates;
    }
    if exclusive_takeover && let Some(scan) = &native_scan {
        native_takeover(
            app,
            id,
            token,
            &unlocked,
            scan,
            source_store
                .native
                .as_ref()
                .context("missing native source")?,
            !import.keys.is_empty(),
        )
        .await?;
    }
    Ok(())
}

async fn native_takeover(
    app: &App,
    id: Uuid,
    token: Uuid,
    unlocked: &Unlocked,
    scan: &Arc<crate::storage::native::recovery::scan::Scanner>,
    store: &crate::storage::native::store::Store,
    encrypted: bool,
) -> Result<()> {
    use crate::{model::storage_recovery::verify, storage::native::store::Publication};
    let native = unlocked
        .native
        .as_ref()
        .context("missing native recovery source")?;
    let storage = unlocked.source.connection.id;
    let claim = unlocked
        .claim
        .as_ref()
        .context("missing native takeover intent")?;
    let mut after = 0;
    while after < native.head.publication.revision {
        let page = app
            .storage_clusters
            .catalog_proofs(native.catalog, after, native.head.publication.revision)
            .await?;
        ensure!(!page.is_empty(), "missing recovered publication history");
        for proof in page {
            ensure!(
                proof.publication.revision == after + 1,
                "recovered publication history has a gap"
            );
            let mut manifest = scan.anchor.clone();
            while manifest.digest()? != proof.publication.manifest {
                ensure!(
                    manifest.revision > 1,
                    "unknown recovered publication layout"
                );
                manifest = verify::layout(
                    app.storage_clusters.as_ref(),
                    native.catalog,
                    &manifest,
                    manifest.revision as u64 - 1,
                )
                .await?;
            }
            app.journal
                .native_restore_publication(id, token, &proof, &manifest)
                .await?;
            after = proof.publication.revision;
        }
    }
    let (_, targets) = app
        .storage_clusters
        .placement_snapshot(store.cluster)
        .await?;
    for target in targets {
        if target.run.is_none() || target.expires <= chrono::Utc::now().timestamp_micros() {
            continue;
        }
        let mut names = scan.namespaces(target.device.media_id).await?;
        while let Some(entry) = names.try_next().await? {
            if Uuid::parse_str(&entry.name).ok() == Some(storage) {
                ensure!(
                    entry.error.is_none(),
                    "recovery media publication is damaged"
                );
                let head = entry.proof.context("recovery media has no publication")?;
                app.journal
                    .native_restore_receipt(id, token, target.device.media_id, &head)
                    .await?;
                break;
            }
        }
    }
    let part = claim.write_native(store, id).await?;
    app.storage
        .native_control
        .publish(storage, part.intent.payload, id)
        .await?;
    #[cfg(feature = "fault-injection")]
    crate::faults::point("journal-takeover-history").await;
    let backend = recovery::native::connect(app, &unlocked.source.connection)?.backend;
    let doc = marker::Document::read(backend.as_ref())
        .await?
        .context("missing native recovery marker")?;
    let value = if marker::journal(&doc.value)?.as_ref() == Some(&claim.descriptor) {
        claim.verify(backend.as_ref()).await?;
        doc.value
    } else {
        marker::verify(&doc.value, &unlocked.source.connection.identity_marker)?;
        ensure!(
            doc.revision() == claim.revision,
            "native takeover marker changed"
        );
        let mut options = object_store::PutOptions::default();
        options.extensions.insert(Publication {
            owner: id,
            area: crate::content::fragment::Area::Blocks,
        });
        doc.set_journal_options(backend.as_ref(), &claim.descriptor, options)
            .await?
    };
    #[cfg(feature = "fault-injection")]
    crate::faults::point("journal-takeover-root").await;
    let proof = app
        .journal
        .native_takeover_prepare(id, token, &part, &value, &app.secrets.credential_key)
        .await?;
    store
        .publish_evidence(app.journal.as_ref(), token, &proof)
        .await?;
    #[cfg(feature = "fault-injection")]
    crate::faults::point("journal-takeover-evidence").await;
    app.journal
        .native_takeover_acknowledge(id, token, &proof)
        .await?;
    app.journal
        .recovery_adopt(id, token, storage, &claim.descriptor)
        .await?;
    if encrypted && app.managed_keys.for_storage(storage).await?.is_none() {
        let key = fresh_key(app, id).await?;
        crate::control::storage::set_current_key(
            app,
            unlocked.storage_name.clone(),
            Some(key.to_string()),
        )
        .await?;
    }
    app.storage.refresh_store(storage).await?;
    Ok(())
}

async fn process(app: &App, id: Uuid) -> Result<()> {
    let token = Uuid::new_v4();
    if !app.journal.recovery_claim(id, token).await? {
        return Ok(());
    }
    let mut progress = app.journal.recovery(id).await?.progress.0;
    let renew = async {
        let interval = Duration::from_secs(15);
        let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            timer.tick().await;
            match app.journal.recovery_claim(id, token).await {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                // Publication can hold SQLite's writer until the fenced transaction commits.
                Err(error) if matches!(error.downcast_ref(), Some(sqlx::Error::PoolTimedOut)) => {
                    tracing::debug!(job=%id, "waiting to renew recovery lease");
                }
                Err(error) => return Err(error),
            }
        }
    };
    let result = tokio::select! {
        result = restore(app, id, token, &mut progress) => result,
        result = renew => return result,
    };
    let error = result.err().map(|e| {
        e.to_string()
            .chars()
            .filter(|c| !c.is_control())
            .take(512)
            .collect::<String>()
    });
    app.journal
        .recovery_save(
            id,
            token,
            if error.is_some() {
                "failed"
            } else {
                "completed"
            },
            &progress,
            error.as_deref(),
        )
        .await
}

pub(super) async fn run(app: Arc<App>) -> Result<()> {
    let mut expiry = tokio::time::interval(Duration::from_secs(3600));
    loop {
        let wake = app.wake_maintenance.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if !app.control_admission.closed() && app.writable().is_ok() {
            match app.journal.recovery_jobs().await {
                Ok(ids) => {
                    for id in ids {
                        let Some(_control) = app.control_admission.enter() else {
                            break;
                        };
                        if let Err(error) = process(&app, id).await {
                            tracing::warn!(job=%id,%error,"metadata recovery interrupted")
                        }
                    }
                }
                Err(error) => tracing::warn!(%error,"cannot list metadata recoveries"),
            }
        }
        tokio::select! {
            _ = wake => (),
            _ = tokio::time::sleep(Duration::from_secs(3)) => (),
            _ = expiry.tick() => {
                if let Some(_control) = app.control_admission.enter()
                    && app.writable().is_ok()
                    && let Err(error) = app.journal.expire_recovery_previews().await {
                    tracing::warn!(%error, "cannot expire recovery previews");
                }
            }
        }
    }
}
