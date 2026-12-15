use anyhow::{bail, Result};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builtins = Vec::new();
    let mut args = std::env::args().skip(1);
    let mut leader = false;
    let mut leader_socket: Option<PathBuf> = None;
    let mut leader_daemon = false;
    let mut enable_scheduler = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "leader" => {
                leader_daemon = true;
            }
            "--leader" => {
                leader = true;
            }
            "--leader-socket" | "--socket" => {
                let Some(value) = args.next() else {
                    bail!("{arg} requires a path");
                };
                leader_socket = Some(PathBuf::from(value));
            }
            "--enable-scheduler" => {
                enable_scheduler = true;
            }
            "--with-builtin" => {
                let Some(value) = args.next() else {
                    bail!("--with-builtin requires a comma-separated value");
                };
                builtins.extend(
                    value
                        .split(',')
                        .filter(|name| !name.is_empty())
                        .map(str::to_owned),
                );
            }
            "-h" | "--help" => {
                println!("Usage: goose-acp [--with-builtin <NAME,...>] [--leader [--leader-socket <PATH>]]");
                return Ok(());
            }
            "-V" | "--version" => {
                println!("goose-acp {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            unknown => bail!("unknown argument: {unknown}"),
        }
    }

    #[cfg(feature = "online-model-meta")]
    goose::model_catalog::initialize();

    if leader_daemon {
        return goose::acp::leader::run_leader(leader_socket, builtins, enable_scheduler).await;
    }
    if leader {
        return goose::acp::leader::run_proxy(leader_socket, builtins, enable_scheduler, true)
            .await;
    }
    goose::acp::server::run(builtins, enable_scheduler).await
}
