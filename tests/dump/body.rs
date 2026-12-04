use super::*;
use crate::{
    dump::origin::Location,
    storage::{journal::source::Source, marker, model},
};
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use std::sync::Arc;

fn origin(store: Arc<InMemory>) -> Result<Backend> {
    let deployment = Uuid::new_v4();
    let id = Uuid::new_v4();
    let key = codec::Key::new("aes-256-gcm", [13; 32])?;
    Ok(Backend {
        deployment,
        location: Location {
            uri: "/source".into(),
            endpoint: None,
            region: None,
        },
        store,
        source: Source {
            connection: model::Connection {
                id,
                r#type: "local".into(),
                cluster_id: None,
                path: None,
                region: None,
                prefix: String::new(),
                endpoint_url: None,
                remote_bucket_name: None,
                access: None,
                secret: None,
                identity_marker: marker::create(deployment, id)?,
            },
            journal: marker::Journal::create(id, &key)?,
            material: [13; 32],
        },
    })
}

#[tokio::test]
async fn raw_ranges_are_bound_to_the_verified_source() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let origin = origin(store.clone())?;
    let id = Uuid::new_v4();
    let db = Connection::open_in_memory()?;
    let reader = Reader::new(&db, &origin, 0)?;
    let path = "objects/test";
    let mut bytes = vec![42; RAW_WINDOW as usize + 100];
    let md5 = Md5::digest(&bytes);
    let size = bytes.len() as u64;
    store.put(&Path::from(path), bytes.clone().into()).await?;
    assert_eq!(
        reader
            .raw(path, id, size, &md5, RAW_WINDOW - 4, 8)
            .await?
            .as_ref(),
        [42; 8]
    );
    bytes[RAW_WINDOW as usize + 99] ^= 1;
    store.put(&Path::from(path), bytes.into()).await?;
    assert!(
        reader
            .raw(path, id, size, &md5, RAW_WINDOW + 98, 1)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn staged_raw_verifies_the_resumed_bytes_before_releasing_the_tail() -> Result<()> {
    use std::io::Write;
    let store = Arc::new(InMemory::new());
    let origin = origin(store.clone())?;
    let db = Connection::open_in_memory()?;
    db.execute_batch(include_str!("../../src/storage/journal/catalog.sql"))?;
    let reader = Reader::new(&db, &origin, 0)?;
    let data = vec![17; RAW_WINDOW as usize + 123];
    let item = Item {
        key: "video".into(),
        size: data.len() as i64,
        seq: 1,
    };
    let bucket = Uuid::new_v4();
    let material = Material::Raw {
        source: crate::model::raw::RawSource {
            id: crate::model::Id::Integer(1),
            location_id: Uuid::new_v4(),
            address: None,
            home_storage_id: None,
            storage_id: origin.source.connection.id,
            size: item.size,
            page_size: crate::content::raw_pages::Size::legacy(),
            digest: Some(Md5::digest(&data).to_vec()),
            state: "ready".into(),
            medium: "shared".into(),
            pending_upload: false,
            revision: 1,
            quarantine_code: None,
        },
    };
    let reference = serde_json::to_vec(&material.reference())?;
    db.execute(
        "INSERT INTO materials(ref,size,value) VALUES(?,?,?)",
        params![reference, item.size, serde_json::to_vec(&material)?],
    )?;
    db.execute(
        "INSERT INTO spans VALUES(?,1,0,0,?,?)",
        params![bucket, item.size, reference],
    )?;
    assert!(reader.whole_raw(bucket, &item)?);
    let path = Path::from(import::path(&material, true, reader.layout)?);
    let mut changed = data.clone();
    changed[1] ^= 1;
    store.put(&path, changed.clone().into()).await?;
    let mut restored = tempfile::tempfile()?;
    restored.write_all(&data[..20])?;
    let stream = reader.raw_stream(bucket, &item, RAW_WINDOW, Some((restored, 20)));
    let complete = stream.try_collect::<Vec<_>>().await?.concat();
    assert_eq!(complete, data);
    let mut failed = reader.raw_stream(bucket, &item, RAW_WINDOW, None);
    assert_eq!(failed.try_next().await?.unwrap().len(), RAW_WINDOW as usize);
    assert!(failed.try_next().await.is_err());
    db.execute("UPDATE spans SET length=length-1", [])?;
    assert!(!reader.whole_raw(bucket, &item)?);
    Ok(())
}

#[test]
fn object_checksums_cover_only_their_declared_scope() -> Result<()> {
    use crate::dump::verify::LogicalDigest;
    let mut attrs = Attributes {
        origin: None,
        history: None,
        size: 3,
        etag: "900150983cd24fb0d6963f7d28e17f72".into(),
        metadata: serde_json::json!({}),
        checksums: serde_json::json!({}),
        payload: "cdc".into(),
        modified_us: 0,
    };
    let mut check = LogicalDigest::new(&attrs)?.unwrap();
    check.digest.update(b"abc");
    check.digest.finish(None)?;
    let mut check = LogicalDigest::new(&attrs)?.unwrap();
    check.digest.update(b"abd");
    assert!(check.digest.finish(None).is_err());
    attrs.etag = "900150983cd24fb0d6963f7d28e17f72-2".into();
    attrs.checksums = serde_json::json!({"type":"COMPOSITE","sha256":"part-checksum-2"});
    assert!(LogicalDigest::new(&attrs)?.is_none());
    Ok(())
}
