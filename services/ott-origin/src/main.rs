use anyhow::Result;
use clap::{Parser, Subcommand};
use ott_origin::api::build_router;
use ott_origin::channel_hub::OriginState;
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing::info;

#[derive(Parser)]
#[command(name = "ott-origin", about = "StreamCore Cloud OTT Origin & JIT Chunk Minter")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Start the OTT origin HTTP/1.1 API & streaming server.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        #[arg(long, default_value = "/tmp/streamcore-origin")]
        storage_dir: PathBuf,
        #[arg(long, default_value_t = 64)]
        cache_mib: usize,
        #[arg(long, default_value_t = 64)]
        max_clients: u32,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match Cli::parse().cmd {
        Cmd::Serve {
            bind,
            storage_dir,
            cache_mib,
            max_clients,
        } => {
            let state = OriginState::new(storage_dir, cache_mib * 1024 * 1024, max_clients)?;
            let app = build_router(state);
            let listener = tokio::net::TcpListener::bind(bind).await?;
            info!("StreamCore ott-origin listening on http://{}", listener.local_addr()?);
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
                .await?;
        }
    }
    Ok(())
}
