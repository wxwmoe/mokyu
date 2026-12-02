use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{ErrorKind, Read},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant, SystemTime},
};
use tokio::{net::TcpStream, time::timeout};

const MAX_BYTES: u64 = 256 * 1024;
const RETRY: Duration = Duration::from_secs(10);
type Table = HashMap<String, Arc<[IpAddr]>>;

#[derive(Clone, Default)]
pub(crate) struct Hosts(Option<Arc<Source>>);

struct Source {
    path: PathBuf,
    required: bool,
    table: RwLock<Table>,
    stamp: Mutex<Option<(SystemTime, u64, u64)>>,
    failed: Mutex<HashMap<SocketAddr, Instant>>,
}

impl Source {
    fn reload(&self) -> Result<()> {
        let mut stamp = self.stamp.lock().unwrap();
        let file = match fs::File::open(&self.path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound && !self.required => {
                if stamp.take().is_some() {
                    self.table.write().unwrap().clear();
                    self.failed.lock().unwrap().clear();
                }
                return Ok(());
            }
            Err(e) => return Err(e).context("cannot open node hosts file"),
        };
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.len() <= MAX_BYTES,
            "invalid node hosts file size or type"
        );
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&meta);
        #[cfg(not(unix))]
        let inode = 0;
        let next = (meta.modified()?, meta.len(), inode);
        if stamp.as_ref() == Some(&next) {
            return Ok(());
        }
        let mut bytes = Vec::new();
        file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 <= MAX_BYTES,
            "node hosts file is too large"
        );
        let table = parse(std::str::from_utf8(&bytes)?)?;
        if *self.table.read().unwrap() != table {
            *self.table.write().unwrap() = table;
            self.failed.lock().unwrap().clear();
        }
        *stamp = Some(next);
        Ok(())
    }
}

fn parse(text: &str) -> Result<Table> {
    let mut table = HashMap::<String, Vec<IpAddr>>::new();
    for (i, raw) in text.lines().enumerate() {
        let line = i + 1;
        let mut fields = raw.split('#').next().unwrap_or("").split_ascii_whitespace();
        let Some(value) = fields.next() else { continue };
        let ip: IpAddr = value
            .parse()
            .with_context(|| format!("invalid IP on node hosts line {line}"))?;
        ensure!(
            !ip.is_unspecified() && !ip.is_multicast(),
            "invalid destination on node hosts line {line}"
        );
        let mut names = fields.peekable();
        ensure!(
            names.peek().is_some(),
            "missing name on node hosts line {line}"
        );
        for name in names {
            let name = name.strip_suffix('.').unwrap_or(name);
            ensure!(
                name.len() <= 253
                    && name.split('.').all(|part| !part.is_empty()
                        && part.len() <= 63
                        && !part.starts_with('-')
                        && !part.ends_with('-')
                        && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')),
                "invalid name on node hosts line {line}"
            );
            let ips = table.entry(name.to_ascii_lowercase()).or_default();
            if !ips.contains(&ip) {
                ensure!(
                    ips.len() < 64,
                    "too many addresses on node hosts line {line}"
                );
                ips.push(ip);
            }
        }
    }
    Ok(table.into_iter().map(|(n, v)| (n, v.into())).collect())
}

impl Hosts {
    pub(crate) fn load(base: &Path, configured: Option<&Path>) -> Result<Self> {
        let source = Arc::new(Source {
            path: configured.map_or_else(|| PathBuf::from("/config/hosts"), |p| base.join(p)),
            required: configured.is_some(),
            table: Default::default(),
            stamp: Default::default(),
            failed: Default::default(),
        });
        source
            .reload()
            .with_context(|| format!("reading {}", source.path.display()))?;
        Ok(Self(Some(source)))
    }

    pub(crate) async fn watch(&self) {
        let Some(source) = &self.0 else {
            return std::future::pending().await;
        };
        let mut error = None;
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let worker = source.clone();
            let next = tokio::task::spawn_blocking(move || worker.reload())
                .await
                .map_err(anyhow::Error::from)
                .and_then(|r| r)
                .err()
                .map(|e| format!("{e:#}"));
            if error != next
                && let Some(cause) = &next
            {
                tracing::warn!(path=%source.path.display(), %cause, "could not reload node hosts");
            }
            error = next;
        }
    }

    pub(crate) fn addresses(&self, host: &str) -> Option<Arc<[IpAddr]>> {
        let table = self.0.as_ref()?.table.read().unwrap();
        if table.is_empty() || host.parse::<IpAddr>().is_ok() {
            return None;
        }
        table
            .get(&host.trim_end_matches('.').to_ascii_lowercase())
            .cloned()
    }

    pub(crate) fn has_entries(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|s| !s.table.read().unwrap().is_empty())
    }

    pub(crate) fn available(&self, address: SocketAddr) -> bool {
        self.0.as_ref().is_none_or(|s| {
            s.failed
                .lock()
                .unwrap()
                .get(&address)
                .is_none_or(|at| at.elapsed() >= RETRY)
        })
    }

    pub(crate) async fn dial(&self, host: &str, port: u16) -> Result<(TcpStream, bool)> {
        let Some(candidates) = self.addresses(host) else {
            return Ok((TcpStream::connect((host, port)).await?, false));
        };
        let mut excluded = HashSet::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        for ip in candidates.iter() {
            let addr = SocketAddr::new(*ip, port);
            excluded.insert(addr);
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() || !self.available(addr) {
                continue;
            }
            if let Ok(Ok(socket)) = timeout(
                left.min(Duration::from_millis(600)),
                TcpStream::connect(addr),
            )
            .await
            {
                return Ok((socket, true));
            }
            if let Some(source) = &self.0 {
                let mut failed = source.failed.lock().unwrap();
                failed.retain(|_, at| at.elapsed() < RETRY);
                if failed.len() < 4096 {
                    failed.insert(addr, Instant::now());
                }
            }
        }
        let addresses: Vec<_> = tokio::net::lookup_host((host, port))
            .await?
            .filter(|a| !excluded.contains(a))
            .collect();
        ensure!(
            !addresses.is_empty(),
            "no alternative address for node endpoint"
        );
        Ok((TcpStream::connect(addresses.as_slice()).await?, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reload_keeps_the_last_valid_map_and_accepts_an_empty_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("custom");
        assert!(Hosts::load(dir.path(), Some(Path::new("custom"))).is_err());
        fs::write(
            &path,
            "::1 Local.Example. alias # v6\n127.0.0.1 alias\n::1 alias\n",
        )?;
        let hosts = Hosts::load(dir.path(), Some(Path::new("custom")))?;
        assert_eq!(
            hosts.addresses("ALIAS.").unwrap().as_ref(),
            ["::1".parse::<IpAddr>()?, "127.0.0.1".parse()?]
        );
        assert!(hosts.addresses("missing.example").is_none());
        assert!(hosts.addresses("127.0.0.1").is_none());
        fs::write(&path, "broken address\n")?;
        assert!(hosts.0.as_ref().unwrap().reload().is_err());
        assert!(hosts.addresses("local.example").is_some());
        fs::write(&path, "")?;
        hosts.0.as_ref().unwrap().reload()?;
        assert!(!hosts.has_entries());
        Ok(())
    }

    #[tokio::test]
    async fn local_mapping_precedes_dns_and_preserves_the_port() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let target = listener.local_addr()?;
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("hosts");
        fs::write(&file, "127.0.0.1 custom.invalid\n127.0.0.2 localhost\n")?;
        let hosts = Hosts::load(dir.path(), Some(&file))?;
        let (socket, mapped) = hosts.dial("custom.invalid", target.port()).await?;
        assert!(mapped);
        assert_eq!(socket.peer_addr()?, target);
        let (socket, mapped) = hosts.dial("localhost", target.port()).await?;
        assert!(!mapped);
        assert_eq!(socket.peer_addr()?, target);
        assert!(!hosts.available(SocketAddr::new("127.0.0.2".parse()?, target.port())));
        Ok(())
    }
}
