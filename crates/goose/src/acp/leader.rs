use crate::config::paths::Paths;
use anyhow::{bail, Result};
use std::path::PathBuf;
#[cfg(unix)]
use {
    crate::acp::server::{serve, AcpBuiltinSelection},
    crate::acp::server_factory::{AcpServer, AcpServerFactoryConfig},
    crate::agents::GoosePlatform,
    anyhow::Context,
    std::path::Path,
    std::sync::Arc,
    std::time::Duration,
    tokio::io::AsyncWriteExt,
    tokio::net::{UnixListener, UnixStream},
    tokio_util::compat::{TokioAsyncReadCompatExt as _, TokioAsyncWriteCompatExt as _},
    tracing::{debug, info, warn},
};

/// Environment override for the leader socket path, mainly for tests and
/// non-default installs.
pub const LEADER_SOCKET_ENV: &str = "GOOSE_LEADER_SOCKET";

/// Default Unix socket of the local goose leader daemon.
pub fn default_socket_path() -> PathBuf {
    if let Some(path) = std::env::var_os(LEADER_SOCKET_ENV) {
        if !path.is_empty() {
            return PathBuf::from(path);
        }
    }
    Paths::data_dir().join("leader.sock")
}

/// Runs the local leader daemon: one process owns sessions and serves every
/// attached client (emagent, terminal attach, other ACP clients) over a Unix
/// socket, each on its own ACP connection.
#[cfg(unix)]
pub async fn run_leader(
    socket: Option<PathBuf>,
    builtins: Vec<String>,
    enable_scheduler: bool,
) -> Result<()> {
    let socket_path = socket.unwrap_or_else(default_socket_path);
    let listener = bind_listener(&socket_path).await?;
    let _guard = SocketGuard(socket_path.clone());

    let server = Arc::new(AcpServer::new(AcpServerFactoryConfig {
        builtins: AcpBuiltinSelection::from_requested(builtins),
        config_dir: Paths::config_dir(),
        goose_platform: GoosePlatform::GooseCli,
        additional_source_roots: Vec::new(),
        session_cwd: None,
        enable_scheduler,
    }));

    info!(socket = %socket_path.display(), "goose leader listening");
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .context("accept leader connection")?;
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            serve_leader_client(server, stream).await;
        });
    }
}

#[cfg(unix)]
async fn serve_leader_client(server: Arc<AcpServer>, stream: UnixStream) {
    let (read_half, write_half) = stream.into_split();
    let incoming = read_half.compat();
    let outgoing = write_half.compat_write();
    match server.create_connection().await {
        Ok(connection) => {
            if let Err(error) = serve(connection, incoming, outgoing).await {
                debug!(%error, "leader client connection closed with an error");
            }
        }
        Err(error) => warn!(%error, "failed to create an ACP connection for a leader client"),
    }
}

/// Connects stdio ACP clients to the leader, starting it on demand when needed.
#[cfg(unix)]
pub async fn run_proxy(
    socket: Option<PathBuf>,
    builtins: Vec<String>,
    enable_scheduler: bool,
    auto_start: bool,
) -> Result<()> {
    let socket_path = socket.unwrap_or_else(default_socket_path);
    let stream = connect_or_start(&socket_path, builtins, enable_scheduler, auto_start).await?;
    proxy_stdio(stream).await
}

#[cfg(unix)]
pub async fn connect_or_start(
    socket_path: &Path,
    builtins: Vec<String>,
    enable_scheduler: bool,
    auto_start: bool,
) -> Result<UnixStream> {
    match UnixStream::connect(socket_path).await {
        Ok(stream) => Ok(stream),
        Err(error) => {
            if !auto_start {
                return Err(error)
                    .with_context(|| format!("connect to goose leader {}", socket_path.display()));
            }
            spawn_leader(socket_path, &builtins, enable_scheduler)?;
            connect_with_retry(socket_path, Duration::from_secs(10)).await
        }
    }
}

#[cfg(unix)]
async fn connect_with_retry(socket_path: &Path, timeout: Duration) -> Result<UnixStream> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let error = match UnixStream::connect(socket_path).await {
            Ok(stream) => return Ok(stream),
            Err(error) => error,
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(error).with_context(|| {
                format!(
                    "timed out waiting for goose leader at {}",
                    socket_path.display()
                )
            });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(unix)]
fn spawn_leader(socket_path: &Path, builtins: &[String], enable_scheduler: bool) -> Result<()> {
    let executable = std::env::current_exe().context("resolve current goose executable")?;
    let mut command = std::process::Command::new(executable);
    command.arg("leader").arg("--socket").arg(socket_path);
    for builtin in builtins {
        command.arg("--with-builtin").arg(builtin);
    }
    if enable_scheduler {
        command.arg("--enable-scheduler");
    }
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Run the leader in its own session so it outlives the stdio proxy.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    command.spawn().context("start goose leader")?;
    Ok(())
}

#[cfg(unix)]
async fn bind_listener(socket_path: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent).with_context(|| {
            format!("create goose leader socket directory {}", parent.display())
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }

    loop {
        match UnixListener::bind(socket_path) {
            Ok(listener) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))
                        .with_context(|| {
                        format!(
                            "restrict permissions of goose leader socket {}",
                            socket_path.display()
                        )
                    })?;
                }
                return Ok(listener);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                if UnixStream::connect(socket_path).await.is_ok() {
                    bail!(
                        "a goose leader is already listening on {}",
                        socket_path.display()
                    );
                }
                let _ = std::fs::remove_file(socket_path);
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("bind goose leader socket {}", socket_path.display()))
            }
        }
    }
}

#[cfg(unix)]
async fn proxy_stdio(stream: UnixStream) -> Result<()> {
    let (mut socket_read, mut socket_write) = stream.into_split();
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let upstream = async {
        let result = tokio::io::copy(&mut stdin, &mut socket_write).await;
        let _ = socket_write.shutdown().await;
        result
    };
    let downstream = async {
        let result = tokio::io::copy(&mut socket_read, &mut stdout).await;
        let _ = stdout.flush().await;
        result
    };
    tokio::pin!(upstream);
    tokio::pin!(downstream);

    tokio::select! {
        result = &mut upstream => {
            result.context("forward stdin to goose leader")?;
            downstream.await.context("forward goose leader output")?;
        }
        result = &mut downstream => {
            result.context("forward goose leader output")?;
        }
    }
    Ok(())
}

#[cfg(unix)]
struct SocketGuard(PathBuf);

#[cfg(unix)]
impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(not(unix))]
pub async fn run_leader(
    _socket: Option<PathBuf>,
    _builtins: Vec<String>,
    _enable_scheduler: bool,
) -> Result<()> {
    bail!("goose leader requires a Unix domain socket")
}

#[cfg(not(unix))]
pub async fn run_proxy(
    _socket: Option<PathBuf>,
    _builtins: Vec<String>,
    _enable_scheduler: bool,
    _auto_start: bool,
) -> Result<()> {
    bail!("goose --leader requires a Unix domain socket")
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bind_listener_refuses_a_live_socket() {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("leader.sock");
        let first = bind_listener(&socket_path).await.unwrap();
        let error = bind_listener(&socket_path).await.unwrap_err();
        assert!(error.to_string().contains("already listening"));
        drop(first);
    }

    #[tokio::test]
    async fn bind_listener_replaces_a_stale_socket() {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("leader.sock");
        std::fs::write(&socket_path, b"stale").unwrap();
        let listener = bind_listener(&socket_path).await.unwrap();
        assert!(socket_path.exists());
        drop(listener);
    }
}
