use crate::model::Id;
use clap::Subcommand;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use uuid::Uuid;

#[derive(Subcommand, Serialize, Deserialize)]
pub enum Command {
    Init {
        username: String,
        #[arg(long = "stdin")]
        password_stdin: bool,
        #[arg(skip)]
        password: Option<String>,
        #[arg(long)]
        require_change: bool,
    },
    Status {
        #[arg(long)]
        ready: bool,
    },
    #[command(subcommand)]
    Styles(Styles),
    #[command(subcommand)]
    Bucket(Buckets),
    #[command(name = "cred")]
    #[command(subcommand)]
    Credential(Credentials),
    #[command(subcommand)]
    Token(Tokens),
    Audit {
        #[arg(long)]
        after: Option<String>,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        action: Option<String>,
    },
    #[command(subcommand)]
    Domain(Domains),
    #[command(subcommand)]
    User(Users),
    #[command(subcommand)]
    Project(Projects),
    #[command(subcommand)]
    Quota(Quotas),
    #[command(subcommand)]
    Gc(Gc),
    #[command(subcommand)]
    Cleanup(Cleanup),
    #[command(subcommand)]
    Maintenance(Maintenance),
    #[command(subcommand)]
    Task(Tasks),
    #[command(name = "storage")]
    #[command(subcommand)]
    Storages(Storages),
    #[command(subcommand)]
    Settings(Settings),
    #[command(name = "key")]
    #[command(subcommand)]
    Keys(Keys),
    #[command(subcommand)]
    Cluster(Cluster),
    #[command(subcommand)]
    StorageCluster(StorageClusters),
    #[command(subcommand)]
    Setup(Setup),
    #[command(subcommand)]
    Integrity(Integrity),
    #[command(subcommand)]
    Pack(Packs),
    #[command(subcommand)]
    Cache(Cache),
}
#[derive(Subcommand)]
pub enum Cache {
    Status,
    Flush {
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value = "5m", requires = "wait")]
        timeout: String,
    },
}

impl Serialize for Cache {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(match self {
            Self::Status => "Status",
            Self::Flush { .. } => "Flush",
        })
    }
}

impl<'de> Deserialize<'de> for Cache {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match String::deserialize(deserializer)?.as_str() {
            "Status" => Ok(Self::Status),
            "Flush" => Ok(Self::Flush {
                wait: false,
                timeout: "5m".into(),
            }),
            value => Err(serde::de::Error::unknown_variant(
                value,
                &["Status", "Flush"],
            )),
        }
    }
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Packs {
    Status,
    Run {
        #[arg(long = "mode", default_value = "pack")]
        mode: String,
    },
    Unpack {
        id: Option<Id>,
        #[arg(long, conflicts_with = "id")]
        all: bool,
        #[arg(long)]
        execute: bool,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Integrity {
    Quarantines {
        #[arg(long)]
        storage: Uuid,
        #[arg(long, value_enum)]
        source: crate::model::source::SourceType,
        #[arg(long, default_value = "")]
        after: String,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    Quarantine {
        #[arg(long)]
        storage: Uuid,
        #[arg(long, value_enum)]
        source: crate::model::source::SourceType,
        id: String,
        #[arg(long)]
        confirm: Option<String>,
    },
    Recheck {
        #[arg(long)]
        storage: Uuid,
        #[arg(long, value_enum)]
        source: crate::model::source::SourceType,
        id: String,
        #[arg(long)]
        confirm: Option<String>,
    },
    Check {
        #[arg(long, value_enum, default_value = "metadata")]
        mode: crate::worker::integrity::Mode,
        #[arg(long)]
        bucket: Option<String>,
        #[arg(long, requires = "bucket")]
        key: Option<String>,
    },
    Issues {
        id: Uuid,
        #[arg(long, default_value = "0")]
        after: String,
        #[arg(long, default_value_t = 100)]
        limit: i64,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Buckets {
    List,
    RecoveryWindow {
        name: String,
        #[arg(long)]
        seconds: Option<i64>,
    },
    TimePreview {
        name: String,
        at: chrono::DateTime<chrono::Utc>,
        #[arg(value_enum)]
        scope: crate::model::time_recovery::Scope,
        #[arg(long, default_value = "")]
        key: String,
        #[arg(long)]
        target: Option<String>,
        #[arg(long, default_value = "")]
        target_prefix: String,
        #[arg(long)]
        in_place: bool,
    },
    TimeRestore {
        id: Uuid,
        #[arg(long, conflicts_with = "after")]
        digest: Option<String>,
        #[arg(long)]
        after: Option<String>,
    },
    Versioning {
        name: String,
        #[arg(value_enum)]
        mode: Option<crate::model::history::Versioning>,
    },
    Versions {
        name: String,
        #[arg(long, default_value = "")]
        prefix: String,
        #[arg(long)]
        key_marker: Option<String>,
        #[arg(long)]
        version_marker: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i32,
    },
    PreviewRetention {
        name: String,
        #[arg(long, default_value_t = 30)]
        days: u32,
        #[arg(long, default_value_t = 3)]
        keep: u32,
    },
    RestoreVersion {
        name: String,
        key: String,
        version_id: String,
    },
    DeleteVersion {
        name: String,
        key: String,
        version_id: String,
    },
    Mirroring {
        name: String,
        #[command(subcommand)]
        command: Mirroring,
    },
    Journal {
        name: String,
        #[arg(long, requires = "revision")]
        enabled: Option<bool>,
        #[arg(long, requires = "enabled")]
        revision: Option<i64>,
    },
    Tiering {
        name: String,
        #[command(subcommand)]
        command: Tiering,
    },
    Create {
        name: String,
        #[arg(long)]
        project: Option<Uuid>,
        #[arg(long)]
        storage: Option<Uuid>,
    },
    Delete {
        name: String,
    },
    Cors {
        name: String,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Purge {
        name: String,
        #[arg(long)]
        execute: bool,
        #[arg(skip)]
        confirm_bucket: Option<Uuid>,
        #[arg(skip)]
        confirmed: bool,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Mirroring {
    Show,
    Set {
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Preview {
        key: String,
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(skip)]
        document: Option<Value>,
    },
    Test {
        key: String,
        #[arg(long)]
        backup: bool,
    },
    Blocks {
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    Unblock {
        key: String,
    },
    Status {
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    Pause {
        task: Uuid,
    },
    Resume {
        task: Uuid,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Tiering {
    Show,
    Preview {
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Set {
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    State {
        action: crate::model::tiering::Transition,
        #[arg(long)]
        revision: i64,
    },
    Units(TierPage),
    Usage(TierPage),
}
#[derive(clap::Args, Serialize, Deserialize)]
pub struct TierPage {
    pub unit: crate::model::tiering::Unit,
    #[arg(long)]
    pub after: Option<Uuid>,
    #[arg(long, default_value_t = 64)]
    pub limit: u16,
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Gc {
    Status,
    MarkUnreferenced,
    Run,
    Pause,
    Resume,
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Cleanup {
    Status,
    Run,
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Maintenance {
    Enable,
    Disable,
    Status,
    Pause {
        task: String,
    },
    Resume {
        task: String,
    },
    Run {
        task: String,
    },
    PackCreation {
        #[arg(value_parser=["stop","resume"])]
        action: String,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Tasks {
    List,
    Show { id: Uuid },
    Pause { id: Uuid },
    Resume { id: Uuid },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Storages {
    List,
    Recovery {
        #[command(subcommand)]
        command: Recoveries,
    },
    Journal {
        name: String,
        #[command(subcommand)]
        command: Journals,
    },
    Create {
        name: String,
        #[arg(value_parser = ["local", "s3", "mokyu"])]
        r#type: String,
        #[arg(long)]
        cluster_id: Option<Uuid>,
        #[arg(long = "init")]
        initialize: bool,
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        path: Option<PathBuf>,
        #[arg(short = 'e', long)]
        endpoint: Option<String>,
        #[arg(short = 'b', long)]
        bucket: Option<String>,
        #[arg(short = 'r', long)]
        region: Option<String>,
        #[arg(short = 'p', long, default_value = "")]
        prefix: String,
        #[arg(short = 'a', long = "access")]
        access_key: Option<String>,
        #[arg(short = 's', long = "secret")]
        secret_key: Option<String>,
        #[arg(long = "read")]
        read_concurrency: Option<i32>,
        #[arg(long = "upload")]
        upload_concurrency: Option<i32>,
        #[arg(long = "control")]
        control_concurrency: Option<i32>,
    },
    Update {
        name: String,
        #[arg(long, value_parser = ["local", "s3", "mokyu"])]
        r#type: Option<String>,
        #[arg(long)]
        path: Option<PathBuf>,
        #[arg(long)]
        key: Option<String>,
        #[arg(short = 'e', long)]
        endpoint: Option<String>,
        #[arg(short = 'b', long)]
        bucket: Option<String>,
        #[arg(short = 'r', long)]
        region: Option<String>,
        #[arg(short = 'p', long)]
        prefix: Option<String>,
        #[arg(short = 'a', long = "access")]
        access_key: Option<String>,
        #[arg(short = 's', long = "secret")]
        secret_key: Option<String>,
        #[arg(long)]
        enabled: Option<bool>,
        #[arg(long = "read")]
        read_concurrency: Option<i32>,
        #[arg(long = "clear-read")]
        clear_read_concurrency: bool,
        #[arg(long = "upload")]
        upload_concurrency: Option<i32>,
        #[arg(long = "clear-upload")]
        clear_upload_concurrency: bool,
        #[arg(long = "control")]
        control_concurrency: Option<i32>,
        #[arg(long = "clear-control")]
        clear_control_concurrency: bool,
    },
    Check {
        name: String,
    },
    Show {
        name: String,
    },
    Key {
        #[command(subcommand)]
        command: StorageKey,
    },
    #[command(name = "profile")]
    Profile {
        #[command(subcommand)]
        command: StorageProfiles,
    },
    #[command(name = "rewrite")]
    Rewrite {
        storage: String,
        #[command(subcommand)]
        command: RewriteCommand,
    },
    Sweep {
        #[arg(long)]
        storage: Option<Uuid>,
        #[arg(long)]
        execute: bool,
        #[arg(long)]
        preview: Option<Uuid>,
        #[arg(skip)]
        confirm_prefix: Option<String>,
        #[arg(long = "age", default_value = "48h")]
        older_than: String,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Recoveries {
    Probe {
        file: PathBuf,
        #[arg(long)]
        namespace: Option<Uuid>,
        /// Recover from this independent backup group into another backend.
        #[arg(long, requires = "namespace")]
        backup_group: Option<String>,
        #[arg(long, conflicts_with = "key_stdin")]
        unlock: bool,
        #[arg(long)]
        key_stdin: bool,
        #[arg(skip)]
        document: Option<Value>,
        #[arg(skip)]
        deployment_key: Option<String>,
    },
    Start {
        id: Uuid,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Show {
        id: Uuid,
    },
    Cancel {
        id: Uuid,
        revision: String,
    },
    Retry {
        id: Uuid,
        revision: String,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Journals {
    Show,
    Snapshots {
        #[arg(value_parser=["append","compact","new"])]
        action: Option<String>,
    },
    Set {
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Flush,
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum StorageKey {
    Set { storage: String, key: String },
    Clear { storage: String },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum StorageProfiles {
    Show {
        name: String,
    },
    /// List applicable templates and current node constraints without saving.
    Presets {
        name: String,
    },
    /// Preview a preset; use --draft to emit JSON for an explicit profile set.
    Preset {
        name: String,
        #[arg(value_parser = ["reliable", "cached", "throughput"])]
        preset: String,
        #[arg(long)]
        draft: bool,
    },
    /// Validate a complete draft and show changes without saving.
    Preview {
        name: String,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Set {
        name: String,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum RewriteCommand {
    Preview {
        #[arg(long = "key")]
        target_key: Option<String>,
    },
    Start {
        #[arg(long = "key")]
        target_key: Option<String>,
        #[arg(long)]
        confirm: String,
    },
    Status,
    Pause,
    Resume,
    Retry,
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Settings {
    Get {
        section: String,
    },
    Set {
        section: String,
        file: PathBuf,
        #[arg(long = "rev")]
        revision: Option<i64>,
        #[arg(skip)]
        document: Option<Value>,
    },
    Reset {
        section: String,
    },
    #[command(subcommand)]
    #[command(name = "web")]
    Control(ControlSettings),
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum ControlSettings {
    Show,
    Set {
        #[arg(long)]
        origin: Option<String>,
        #[arg(long)]
        secure_cookie: Option<bool>,
        #[arg(long)]
        session_lifetime: Option<String>,
        #[arg(long)]
        gravatar_base_url: Option<String>,
        #[arg(long = "rev")]
        revision: Option<i64>,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Keys {
    List,
    ReplacePreview {
        source: Uuid,
        #[arg(long, conflicts_with = "name")]
        target: Option<Uuid>,
        #[arg(long)]
        name: Option<String>,
    },
    Replacement {
        id: Uuid,
    },
    Replace {
        id: Uuid,
    },
    Create {
        name: String,
        #[arg(value_parser = ["access", "signing", "block"])]
        purpose: String,
        #[arg(short = 'a', long, value_parser = ["aes-256-gcm", "chacha20-poly1305"])]
        algorithm: Option<String>,
    },
    Revoke {
        id: Uuid,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Cluster {
    Status,
    Rekey {
        node: Uuid,
        #[arg(long)]
        generation: i64,
    },
    Handoff {
        node: Uuid,
        #[arg(value_enum, requires = "revision")]
        action: Option<crate::model::node::HandoffAction>,
        #[arg(long, requires = "action")]
        revision: Option<i64>,
    },
    Create {
        name: String,
        #[arg(value_parser = ["data", "worker", "node", "storage", "relay"])]
        role: String,
    },
    Rotate {
        name: String,
        #[arg(long)]
        confirm: bool,
    },
    Mode {
        #[arg(value_parser = ["single", "single_control", "cluster"])]
        mode: String,
    },
    Nodes {
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
        #[arg(long)]
        after: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        contact: Option<String>,
        #[arg(long)]
        work: Option<String>,
        #[arg(long)]
        configuration: Option<String>,
        #[arg(long)]
        section: Option<String>,
    },
    Release {
        name: String,
        #[arg(long)]
        confirm: bool,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Setup {
    Token,
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Credentials {
    List {
        #[arg(long)]
        after: Option<String>,
    },
    Create {
        bucket: String,
        #[arg(long)]
        read_only: bool,
        #[arg(long)]
        label: Option<String>,
        #[arg(long = "ttl")]
        expires_in: Option<String>,
    },
    Grant {
        access_key: String,
        bucket: String,
        #[arg(long)]
        read_only: bool,
    },
    Revoke {
        access_key: String,
        bucket: String,
    },
    Disable {
        access_key: String,
    },
    Enable {
        access_key: String,
    },
    Delete {
        access_key: String,
    },
    Show {
        access_key: String,
    },
    Rotate {
        access_key: String,
        #[arg(long, default_value = "24h")]
        overlap: String,
        #[arg(long = "ttl")]
        expires_in: Option<String>,
    },
    Update {
        access_key: String,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Permissions {
        access_key: String,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Tokens {
    List {
        username: String,
        #[arg(long)]
        after: Option<Uuid>,
    },
    Create {
        username: String,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Update {
        id: Uuid,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Revoke {
        id: Uuid,
    },
}
impl Command {
    pub fn allows_bootstrap(&self) -> bool {
        matches!(
            self,
            Self::Init { .. }
                | Self::Status { .. }
                | Self::Cluster(Cluster::Release { .. } | Cluster::Mode { .. })
        )
    }

    pub fn audit_action(&self) -> Option<&'static str> {
        match self {
            Self::Styles(Styles::Export(_)) => None,
            Self::Styles(Styles::Import(args)) => args
                .document
                .as_ref()
                .is_some_and(|doc| doc.get("apply").and_then(Value::as_bool) == Some(true))
                .then_some("image_styles.import"),
            Self::Init { .. }
            | Self::Status { .. }
            | Self::Audit { .. }
            | Self::Bucket(
                Buckets::List
                | Buckets::Versioning { mode: None, .. }
                | Buckets::Versions { .. }
                | Buckets::PreviewRetention { .. }
                | Buckets::Journal { enabled: None, .. },
            )
            | Self::Bucket(Buckets::Mirroring {
                command:
                    Mirroring::Show
                    | Mirroring::Preview { .. }
                    | Mirroring::Status { .. }
                    | Mirroring::Blocks { .. },
                ..
            })
            | Self::Bucket(Buckets::Tiering {
                command:
                    Tiering::Show | Tiering::Preview { .. } | Tiering::Units(_) | Tiering::Usage(_),
                ..
            })
            | Self::Credential(Credentials::List { .. } | Credentials::Show { .. })
            | Self::Token(Tokens::List { .. })
            | Self::Domain(Domains::List)
            | Self::User(Users::List)
            | Self::Project(Projects::List)
            | Self::Quota(Quotas::Show { .. })
            | Self::Gc(Gc::Status)
            | Self::Cleanup(Cleanup::Status)
            | Self::Maintenance(Maintenance::Status)
            | Self::Task(Tasks::List | Tasks::Show { .. })
            | Self::Integrity(Integrity::Issues { .. } | Integrity::Quarantines { .. })
            | Self::Pack(Packs::Status)
            | Self::Cache(Cache::Status)
            | Self::Storages(
                Storages::List
                | Storages::Show { .. }
                | Storages::Recovery {
                    command: Recoveries::Show { .. },
                }
                | Storages::Journal {
                    command: Journals::Show | Journals::Snapshots { action: None },
                    ..
                },
            )
            | Self::Storages(Storages::Profile {
                command:
                    StorageProfiles::Show { .. }
                    | StorageProfiles::Presets { .. }
                    | StorageProfiles::Preset { .. }
                    | StorageProfiles::Preview { .. },
            })
            | Self::Settings(Settings::Control(ControlSettings::Show) | Settings::Get { .. })
            | Self::Keys(Keys::List | Keys::Replacement { .. })
            | Self::Setup(Setup::Token)
            | Self::Cluster(
                Cluster::Status | Cluster::Nodes { .. } | Cluster::Handoff { action: None, .. },
            )
            | Self::StorageCluster(
                StorageClusters::List
                | StorageClusters::Sources { .. }
                | StorageClusters::Space { .. }
                | StorageClusters::Backups { .. },
            ) => None,
            Self::Bucket(_) => Some("bucket.change"),
            Self::Credential(_) => Some("credential.change"),
            Self::Token(_) => Some("token.change"),
            Self::Domain(_) => Some("domain.change"),
            Self::User(_) => Some("user.change"),
            Self::Project(_) => Some("project.change"),
            Self::Quota(_) => Some("quota.update"),
            Self::Gc(_) => Some("gc.change"),
            Self::Cleanup(_) => Some("cleanup.run"),
            Self::Maintenance(_) => Some("maintenance.change"),
            Self::Task(_) => Some("task.change"),
            Self::Storages(_) => Some("storage.change"),
            Self::Settings(_) => Some("runtime.settings"),
            Self::Keys(_) => Some("managed_key.change"),
            Self::Cluster(_) => Some("cluster.change"),
            Self::StorageCluster(_) => Some("storage_cluster.change"),
            Self::Integrity(Integrity::Quarantine { .. }) => Some("source.quarantine"),
            Self::Integrity(Integrity::Recheck { .. }) => Some("source.recheck"),
            Self::Integrity(_) => Some("integrity.check"),
            Self::Pack(_) => Some("pack.change"),
            Self::Cache(_) => Some("cache.flush"),
        }
    }
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Domains {
    List,
    /// Bind a custom domain to a bucket.
    Set {
        /// Hostname only, without a scheme or port.
        host: String,
        bucket: String,
    },
    Delete {
        host: String,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Quotas {
    #[command(name = "get")]
    Show {
        #[arg(value_parser=["project","bucket"])]
        scope: String,
        id: Uuid,
    },
    Set {
        #[arg(value_parser=["project","bucket"])]
        scope: String,
        id: Uuid,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Projects {
    List,
    Create {
        name: String,
    },
    Update {
        id: Uuid,
        name: String,
        #[arg(long, default_value = "")]
        description: String,
        #[arg(long)]
        allow_bucket_create: bool,
    },
    Delete {
        id: Uuid,
    },
    Mode {
        enabled: bool,
    },
}
#[derive(Subcommand, Serialize, Deserialize)]
pub enum Users {
    List,
    Create {
        username: String,
        #[arg(long, default_value="admin", value_parser=["admin","member"])]
        role: String,
        #[arg(long)]
        require_change: bool,
        #[arg(long = "stdin")]
        password_stdin: bool,
        #[arg(skip)]
        password: Option<String>,
    },
    Password {
        username: String,
        #[arg(long)]
        require_change: bool,
        #[arg(long = "stdin")]
        password_stdin: bool,
        #[arg(skip)]
        password: Option<String>,
    },
    Disable {
        username: String,
    },
    Enable {
        username: String,
    },
    Role {
        username: String,
        #[arg(value_parser=["admin","member"])]
        role: String,
    },
    Membership {
        username: String,
        project: Uuid,
        file: PathBuf,
        #[arg(skip)]
        document: Option<Value>,
    },
    Leave {
        username: String,
        project: Uuid,
    },
    Delete {
        username: String,
    },
}

#[derive(Subcommand, Serialize, Deserialize)]
pub enum Styles {
    Import(StyleImport),
    Export(StyleExport),
}
#[derive(clap::Args, Serialize, Deserialize)]
pub struct StyleImport {
    #[arg(long)]
    pub bucket: String,
    #[arg(long, conflicts_with = "file", required_unless_present = "file")]
    pub text: Option<String>,
    #[arg(long, conflicts_with = "text", required_unless_present = "text")]
    pub file: Option<PathBuf>,
    #[arg(long, default_value = "")]
    pub name_prefix: String,
    #[arg(long, default_value = "error", value_enum)]
    pub on_conflict: crate::model::image_styles::Conflict,
    #[arg(long)]
    pub dry_run: bool,
    #[arg(long = "line", value_delimiter = ',')]
    pub lines: Vec<u64>,
    #[arg(skip)]
    pub document: Option<Value>,
}
#[derive(clap::Args, Serialize, Deserialize)]
pub struct StyleExport {
    #[arg(long)]
    pub bucket: String,
    #[arg(long)]
    pub output: Option<PathBuf>,
    #[arg(long, conflicts_with = "names")]
    pub name_prefix: Option<String>,
    #[arg(long = "name", conflicts_with = "name_prefix")]
    pub names: Vec<String>,
    #[arg(skip)]
    pub document: Option<Value>,
}

#[derive(Subcommand, Serialize, Deserialize)]
pub enum StorageClusters {
    List,
    Health {
        id: Uuid,
    },
    Space {
        id: Uuid,
    },
    Rebuild {
        id: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        backup_group: Option<String>,
        #[arg(long)]
        bytes_per_second: Option<i64>,
    },
    Sync {
        id: Uuid,
        media: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        bytes_per_second: Option<i64>,
    },
    Scrub {
        id: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        bytes_per_second: Option<i64>,
    },
    CancelRun {
        id: Uuid,
        job: Uuid,
        #[arg(long)]
        revision: i64,
    },
    Replace {
        id: Uuid,
        source: Uuid,
        target: Option<Uuid>,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        bytes_per_second: Option<i64>,
    },
    Move {
        id: Uuid,
        job: Uuid,
        #[arg(value_parser=["pause","resume","cancel"])]
        action: String,
        #[arg(long)]
        revision: i64,
    },
    Backups {
        id: Uuid,
        #[arg(long)]
        after: Option<Uuid>,
    },
    VerifyBackups {
        id: Uuid,
        #[arg(long)]
        revision: i64,
    },
    Repair {
        id: Uuid,
        fragment: Uuid,
    },
    Sources {
        id: Uuid,
        media: Uuid,
        #[arg(long)]
        after: Option<Uuid>,
    },
    Takeover {
        name: String,
        #[arg(required=true, num_args=1..)]
        media: Vec<Uuid>,
    },
    /// Create a cluster. Defaults to two copies, 1 MiB shards per stripe and four concurrent reads.
    Create {
        name: String,
        /// Cluster policy as JSON. A new layout applies to new writes until a rebuild moves existing data.
        #[arg(long)]
        policy: Option<String>,
    },
    Update {
        id: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        name: String,
        #[arg(long)]
        policy: String,
    },
    Members {
        id: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(required=true, num_args=1..)]
        media: Vec<Uuid>,
    },
    Preview {
        id: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(required=true, num_args=1..)]
        media: Vec<Uuid>,
    },
    Enable {
        id: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(required=true, num_args=1..)]
        media: Vec<Uuid>,
    },
    State {
        id: Uuid,
        media: Uuid,
        #[arg(long)]
        revision: i64,
        #[arg(value_parser=["available","paused","spare"])]
        state: String,
    },
}
