#[cfg(target_os = "linux")]
pub(super) fn prefer_bbr(socket: &impl std::os::fd::AsFd) -> Option<String> {
    choose(socket, b"bbr")
}

#[cfg(target_os = "linux")]
fn choose(socket: &impl std::os::fd::AsFd, name: &[u8]) -> Option<String> {
    let socket = socket2::SockRef::from(socket);
    if let Err(error) = socket.set_tcp_congestion(name) {
        tracing::debug!(%error,"using the system TCP congestion algorithm");
    }
    socket.tcp_congestion().ok().and_then(|value| {
        let end = value.iter().position(|&b| b == 0).unwrap_or(value.len());
        std::str::from_utf8(&value[..end]).ok().map(str::to_owned)
    })
}

#[cfg(not(target_os = "linux"))]
pub(super) fn prefer_bbr<T>(_socket: &T) -> Option<String> {
    None
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #[tokio::test]
    async fn unavailable_congestion_algorithm_preserves_the_active_default() -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let before = socket2::SockRef::from(&listener).tcp_congestion()?;
        assert_eq!(
            super::choose(&listener, b"unavailable").unwrap().as_bytes(),
            before.split(|&b| b == 0).next().unwrap()
        );
        let effective = super::prefer_bbr(&listener).unwrap();
        println!(
            "system={} requested=bbr effective={effective}",
            String::from_utf8(before)?.trim_end_matches(char::from(0))
        );
        Ok(())
    }
}
