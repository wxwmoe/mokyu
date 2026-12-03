use super::{Draft, Ledger, policy::WriteMode};
use crate::storage::journal::{
    Format, FrameType, Sequence,
    batch::{self, PlainFrame, Record},
    draft_path, segment_path,
};
use anyhow::{Context, Result, ensure};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

#[derive(Clone, sqlx::FromRow)]
pub(crate) struct File {
    pub encrypt_frames: bool,
    pub id: Uuid,
    pub storage_id: Uuid,
    pub epoch: Uuid,
    pub first_seq: i64,
    pub last_seq: i64,
    pub previous_digest: Vec<u8>,
    pub digest: Vec<u8>,
    pub byte_count: i64,
    pub mode: String,
    pub state: String,
    pub opened_us: i64,
    pub oldest_us: i64,
    pub part_cut: i64,
    pub part_since_us: Option<i64>,
    pub upload_opened_us: Option<i64>,
    pub upload_id: Option<String>,
}
impl File {
    pub async fn multipart_progress(
        &self,
        db: &dyn super::JournalStore,
    ) -> Result<MultipartProgress> {
        let parts = if self.mode == "multipart" {
            db.parts(self.id).await?
        } else {
            Vec::new()
        };
        let (confirmed_count, confirmed_bytes) = self.confirmed_prefix(&parts)?;
        Ok(MultipartProgress {
            parts,
            confirmed_count,
            confirmed_bytes,
        })
    }

    fn confirmed_prefix(&self, parts: &[Part]) -> Result<(usize, i64)> {
        let mut end = 0_i64;
        let mut count = 0;
        for (i, part) in parts.iter().enumerate() {
            ensure!(
                part.file_id == self.id
                    && part.number == i32::try_from(i + 1)?
                    && part.byte_offset == end
                    && part.byte_count > 0
                    && part.digest.len() == 32
                    && self.upload_id.is_some(),
                "invalid journal part receipt"
            );
            let next = end
                .checked_add(part.byte_count)
                .context("journal part overflow")?;
            if next > self.part_cut {
                ensure!(
                    self.state == "sealed" && next == self.byte_count && i + 1 == parts.len(),
                    "invalid final journal part boundary"
                );
                break;
            }
            let Some(etag) = &part.etag else {
                ensure!(i + 1 == parts.len(), "missing journal part acknowledgement");
                break;
            };
            ensure!(!etag.is_empty(), "empty journal part ETag");
            end = next;
            count += 1;
        }
        Ok((count, end))
    }

    pub fn upload_buffers(&self, multipart: &MultipartProgress) -> Result<usize> {
        let tail = self
            .byte_count
            .checked_sub(multipart.confirmed_bytes)
            .context("invalid journal part offset")?;
        let largest = if self.state == "sealed" {
            multipart.parts[..multipart.confirmed_count]
                .iter()
                .map(|p| p.byte_count)
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        Ok(usize::try_from(tail.max(largest))?.saturating_mul(2))
    }

    pub fn path(&self) -> Result<String> {
        Ok(segment_path(self.epoch, u64::try_from(self.first_seq)?))
    }
}

#[derive(Clone, sqlx::FromRow)]
pub(crate) struct Part {
    pub file_id: Uuid,
    pub number: i32,
    pub byte_offset: i64,
    pub byte_count: i64,
    pub digest: Vec<u8>,
    pub etag: Option<String>,
}

pub(crate) struct MultipartProgress {
    pub parts: Vec<Part>,
    pub confirmed_count: usize,
    pub confirmed_bytes: i64,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Page {
    pub bucket: Uuid,
    pub seq: i64,
    pub number: i32,
}

pub(crate) struct Member {
    pub file: Uuid,
    pub page: Page,
    pub offset: i64,
    pub bytes: i64,
    pub final_page: bool,
}

pub(crate) struct Allocation {
    pub revision: i64,
    pub base: i64,
    pub base_digest: Option<Vec<u8>>,
    pub base_open: Option<Uuid>,
    pub files: Vec<File>,
    pub frames: Vec<(Uuid, i64, Vec<u8>)>,
    pub members: Vec<Member>,
    pub pages: Vec<Page>,
    pub dictionary: Vec<([u8; 32], [u8; 32], Uuid)>,
    pub sequence: i64,
    pub digest: [u8; 32],
    pub open: Option<Uuid>,
}

pub(crate) struct Input {
    encrypted: bool,
    record: Entry,
    page: Option<Page>,
    end: bool,
    time: i64,
    dictionary: Option<([u8; 32], [u8; 32])>,
}

#[derive(serde::Serialize)]
#[serde(untagged)]
enum Entry {
    Business(Record),
    Physical(crate::model::storage_recovery::Physical),
}

pub(crate) fn unpack(
    format: &Format<'_>,
    drafts: Vec<Draft>,
) -> Result<(Vec<Input>, Vec<[u8; 32]>)> {
    let mut records = Vec::new();
    let mut dictionary = BTreeMap::new();
    for draft in drafts {
        let path = draft_path(draft.bucket_id, draft.seq, draft.page);
        let frame = format.decode(FrameType::Draft, &path, &draft.encrypted)?;
        ensure!(
            frame.consumed == draft.encrypted.len()
                && frame.sequence.first == u64::try_from(draft.page)? + 1
                && frame.sequence.first == frame.sequence.last
                && frame.sequence.previous == [0; 32],
            "invalid staged journal page"
        );
        let page = Page {
            bucket: draft.bucket_id,
            seq: draft.seq,
            number: draft.page,
        };
        let data: Vec<Record> = serde_json::from_slice(&frame.bytes)?;
        ensure!(
            !data.is_empty() && data.len() <= 512,
            "invalid staged journal record count"
        );
        let last = data.len() - 1;
        for (index, record) in data.into_iter().enumerate() {
            let identity = match &record {
                Record::Key(k) => Some(serde_json::to_vec(&("key", k.id))?),
                Record::Material(m) => Some(serde_json::to_vec(&("material", m.reference()))?),
                _ => None,
            };
            let mut mark = None;
            if let Some(identity) = identity {
                let id = *blake3::hash(&identity).as_bytes();
                let hash = match &record {
                    Record::Key(wrapped) => {
                        let key = wrapped.open(format)?;
                        *blake3::hash(&serde_json::to_vec(&(
                            key.id,
                            key.algorithm,
                            blake3::hash(&key.material).as_bytes(),
                        ))?)
                        .as_bytes()
                    }
                    _ => *blake3::hash(&serde_json::to_vec(&record)?).as_bytes(),
                };
                if let Some(old) = dictionary.insert(id, hash) {
                    ensure!(old == hash, "conflicting journal dictionary entry");
                    continue;
                }
                mark = Some((id, hash));
            }
            let end = index == last && draft.final_page;
            ensure!(
                !end || matches!(record, Record::Change { .. }),
                "journal event has no final record"
            );
            records.push(Input {
                encrypted: frame.encrypted,
                record: Entry::Business(record),
                page: Some(page),
                end,
                time: draft.recorded_us,
                dictionary: mark,
            });
        }
    }
    Ok((records, dictionary.into_keys().collect()))
}

fn trim_known(records: Vec<Input>, known: Vec<(Vec<u8>, Vec<u8>)>) -> Result<Vec<Input>> {
    let known: HashMap<_, _> = known.into_iter().collect();
    let mut kept = Vec::new();
    for input in records {
        if let Some((id, hash)) = input.dictionary
            && let Some(old) = known.get(id.as_slice())
        {
            ensure!(
                old.as_slice() == hash,
                "published journal dictionary disagrees"
            );
            continue;
        }
        kept.push(input);
    }
    Ok(kept)
}

impl Allocation {
    fn append(
        &mut self,
        file: &mut File,
        data: Vec<u8>,
        last: i64,
        digest: [u8; 32],
    ) -> Result<()> {
        let offset = file.byte_count;
        file.byte_count = offset
            .checked_add(i64::try_from(data.len())?)
            .context("journal segment length overflow")?;
        file.last_seq = last;
        file.digest = digest.to_vec();
        self.sequence = last;
        self.digest = digest;
        self.frames.push((file.id, offset, data));
        Ok(())
    }

    fn seal(&mut self, format: &Format<'_>, mut file: File, native: bool) -> Result<()> {
        let format = Format {
            encrypted: file.encrypt_frames,
            ..*format
        };
        let sequence = Sequence {
            first: u64::try_from(file.first_seq)?,
            last: u64::try_from(file.last_seq)?,
            previous: file.digest.as_slice().try_into()?,
        };
        let data = if native {
            native_frame(&format, &file, FrameType::Seal, sequence, &[], &[])?
        } else {
            format.encode(FrameType::Seal, &file.path()?, sequence, &[])?
        };
        let digest = *blake3::hash(&data).as_bytes();
        let last = file.last_seq;
        self.append(&mut file, data, last, digest)?;
        file.state = "sealed".into();
        self.files.push(file);
        Ok(())
    }

    fn current(&self, ledger: &Ledger, oldest: i64, epoch: Uuid, native: bool) -> Result<File> {
        Ok(File {
            encrypt_frames: false,
            id: Uuid::new_v4(),
            storage_id: ledger.storage_id,
            epoch,
            first_seq: self
                .sequence
                .checked_add(1)
                .context("journal sequence exhausted")?,
            last_seq: self.sequence,
            previous_digest: self.digest.to_vec(),
            digest: self.digest.to_vec(),
            byte_count: 0,
            mode: if native || ledger.local || ledger.policy.mode == WriteMode::Put {
                "put"
            } else {
                "multipart"
            }
            .into(),
            state: "open".into(),
            opened_us: ledger.now_us,
            oldest_us: oldest,
            part_cut: 0,
            part_since_us: None,
            upload_opened_us: None,
            upload_id: None,
        })
    }
}

pub(crate) fn allocate(
    ledger: &Ledger,
    current: Option<File>,
    input: Vec<Input>,
    known: Vec<(Vec<u8>, Vec<u8>)>,
    format: &Format<'_>,
) -> Result<Allocation> {
    allocate_frames(ledger, current, input, known, format, false)
}

fn native_frame(
    format: &Format<'_>,
    file: &File,
    kind: FrameType,
    sequence: Sequence,
    physical: &[u8],
    business: &[u8],
) -> Result<Vec<u8>> {
    crate::storage::journal::recovery::encode(
        format,
        &file.path()?,
        &crate::storage::journal::recovery::Envelope {
            payload: file.id,
            revision: 1,
            batch: file.id,
            kind,
            sequence,
        },
        physical,
        business,
    )
}

pub(crate) fn allocate_native(
    ledger: &Ledger,
    input: Vec<Input>,
    physical: Vec<crate::model::storage_recovery::Physical>,
    known: Vec<(Vec<u8>, Vec<u8>)>,
    format: &Format<'_>,
) -> Result<Allocation> {
    ensure!(
        !ledger.local && ledger.open_file.is_none() && ledger.storage_id == format.storage,
        "invalid native journal ledger"
    );
    ensure!(
        physical.len() <= 256,
        "native physical batch exceeds its bound"
    );
    let mut records = Vec::with_capacity(physical.len() + input.len());
    for record in physical {
        record.validate(format.storage)?;
        records.push(Input {
            encrypted: false,
            record: Entry::Physical(record),
            page: None,
            end: false,
            time: ledger.now_us,
            dictionary: None,
        });
    }
    records.extend(input);
    allocate_frames(ledger, None, records, known, format, true)
}

fn allocate_frames(
    ledger: &Ledger,
    current: Option<File>,
    input: Vec<Input>,
    known: Vec<(Vec<u8>, Vec<u8>)>,
    format: &Format<'_>,
    native: bool,
) -> Result<Allocation> {
    let policy = &ledger.policy;
    policy.validate(ledger.local || native)?;
    let mut plan = Allocation {
        revision: ledger.revision,
        base: ledger.allocated_seq,
        base_digest: ledger.allocated_digest.clone(),
        base_open: ledger.open_file,
        files: Vec::new(),
        frames: Vec::new(),
        members: Vec::new(),
        pages: Vec::new(),
        dictionary: Vec::new(),
        sequence: ledger.allocated_seq,
        digest: ledger
            .allocated_digest
            .as_deref()
            .map(<[u8; 32]>::try_from)
            .transpose()?
            .unwrap_or([0; 32]),
        open: ledger.open_file,
    };
    ensure!(
        current.as_ref().map(|f| f.id) == ledger.open_file
            && current
                .as_ref()
                .is_none_or(|f| f.state == "open" && f.epoch == format.epoch),
        "stale open journal file"
    );
    let inputs = trim_known(input, known)?;
    let mut entries = Vec::new();
    let mut owners = Vec::new();
    let mut pages = std::collections::BTreeSet::new();
    for item in inputs {
        if let Some(page) = item.page {
            pages.insert(page);
        }
        owners.push((
            item.page,
            item.time,
            item.end,
            item.dictionary,
            item.encrypted,
            matches!(item.record, Entry::Physical(_)),
        ));
        entries.push(item.record);
    }
    plan.pages.extend(pages);
    let max = usize::try_from(policy.segment_bytes)?;
    let mut active = current;
    let mut start = 0;
    for group in owners.chunk_by(|a, b| a.4 == b.4 && a.5 == b.5) {
        let encrypted = group[0].4;
        let frame_format = Format {
            encrypted,
            ..*format
        };
        let seal_bytes = if native {
            crate::storage::journal::recovery::overhead(&segment_path(format.epoch, 1), encrypted)?
        } else {
            Format::overhead(encrypted)
        };
        let batch_limit = max
            .checked_sub(2 * (seal_bytes - Format::overhead(encrypted)))
            .context("native journal segment is too small")?;
        for frame in batch::frames(&entries[start..start + group.len()], batch_limit, encrypted)? {
            let oldest = frame
                .origins
                .iter()
                .map(|(i, _, _)| group[*i].1)
                .min()
                .context("journal frame has no members")?;
            let mut file = match active.take() {
                Some(f) => f,
                None => plan.current(ledger, oldest, format.epoch, native)?,
            };
            let encode = |f: &File, part: &PlainFrame| -> Result<_> {
                if native {
                    let first = u64::try_from(f.last_seq)?
                        .checked_add(1)
                        .context("journal sequence exhausted")?;
                    let last = first
                        .checked_add(u64::from(part.records) - 1)
                        .context("journal sequence exhausted")?;
                    let mappings = group[0].5;
                    let data = native_frame(
                        &frame_format,
                        f,
                        if mappings {
                            FrameType::Mappings
                        } else {
                            FrameType::Changes
                        },
                        Sequence {
                            first,
                            last,
                            previous: f.digest.as_slice().try_into()?,
                        },
                        if mappings { &part.bytes } else { &[] },
                        if mappings { &[] } else { &part.bytes },
                    )?;
                    let digest = *blake3::hash(&data).as_bytes();
                    return Ok((data, last, digest));
                }
                batch::encode_frame(
                    &frame_format,
                    &f.path()?,
                    u64::try_from(f.last_seq)?
                        .checked_add(1)
                        .context("journal sequence exhausted")?,
                    f.digest.as_slice().try_into()?,
                    part,
                )
            };
            let (mut bytes, mut last, mut hash) = encode(&file, &frame)?;
            if file.byte_count > 0 && file.byte_count as usize + bytes.len() + seal_bytes > max {
                plan.seal(format, file, native)?;
                file = plan.current(ledger, oldest, format.epoch, native)?;
                (bytes, last, hash) = encode(&file, &frame)?;
            }
            ensure!(
                file.byte_count as usize + bytes.len() + seal_bytes <= max,
                "journal frame exceeds segment limit"
            );
            file.encrypt_frames = encrypted;
            file.oldest_us = file.oldest_us.min(oldest);
            file.part_since_us = Some(file.part_since_us.unwrap_or(oldest).min(oldest));
            let mut shares = BTreeMap::new();
            for (index, weight, complete) in frame.origins {
                let (page, _, final_event, mark, _, _) = group[index];
                let Some(page) = page else {
                    continue;
                };
                let share = shares.entry(page).or_insert((0i64, false));
                share.0 += i64::try_from(weight)?;
                share.1 |= complete && final_event;
                if complete && let Some((id, hash)) = mark {
                    plan.dictionary.push((id, hash, file.id));
                }
            }
            for (page, (bytes, final_page)) in shares {
                plan.members.push(Member {
                    file: file.id,
                    page,
                    offset: file.byte_count,
                    bytes,
                    final_page,
                });
            }
            plan.append(&mut file, bytes, i64::try_from(last)?, hash)?;
            active = Some(file);
        }
        start += group.len();
    }
    plan.open = None;
    if let Some(mut file) = active {
        let format = &Format {
            encrypted: file.encrypt_frames,
            ..*format
        };
        let seal_bytes = if native {
            crate::storage::journal::recovery::overhead(&file.path()?, file.encrypt_frames)?
        } else {
            Format::overhead(file.encrypt_frames)
        };
        let bytes = usize::try_from(file.byte_count)? + seal_bytes;
        let (rollover, commit) = if ledger.local {
            (bytes + seal_bytes > max, !plan.pages.is_empty())
        } else if policy.mode == WriteMode::Put {
            let age = ledger.now_us.saturating_sub(file.oldest_us) / 1_000_000;
            (policy.put_due(bytes, age, false), false)
        } else {
            let part_due = file
                .part_since_us
                .zip(policy.part_max_wait_seconds)
                .is_some_and(|(since, seconds)| {
                    ledger.now_us.saturating_sub(since) >= i64::from(seconds) * 1_000_000
                });
            let tail = file.byte_count - file.part_cut;
            let full = tail >= i64::from(policy.part_target_bytes)
                || part_due && tail >= i64::from(super::policy::MIN_PART);
            let expired = policy.multipart_max_open_seconds.is_some_and(|s| {
                ledger.now_us.saturating_sub(file.opened_us) >= i64::from(s) * 1_000_000
            });
            (
                expired
                    || (part_due && tail > 0 && tail < i64::from(super::policy::MIN_PART))
                    || (full && bytes + seal_bytes > max),
                full,
            )
        };
        let due = native || ledger.flush_requested || bytes >= max || rollover;
        if !due && commit {
            let data = format.encode(
                FrameType::PartCommit,
                &file.path()?,
                Sequence {
                    first: u64::try_from(file.first_seq)?,
                    last: u64::try_from(file.last_seq)?,
                    previous: file.digest.as_slice().try_into()?,
                },
                &[],
            )?;
            let hash = *blake3::hash(&data).as_bytes();
            let last = file.last_seq;
            plan.append(&mut file, data, last, hash)?;
            if !ledger.local {
                file.part_cut = file.byte_count;
            }
            file.part_since_us = None;
        }
        if due {
            plan.seal(format, file, native)?;
        } else {
            plan.open = Some(file.id);
            if !plan.frames.is_empty() {
                plan.files.push(file);
            }
        }
    }
    Ok(plan)
}
