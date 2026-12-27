use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use ott_origin::api::build_router;
use ott_origin::channel_hub::{OriginConfig, OriginState, DEFAULT_MAX_CHANNELS};
use ott_origin::server::{self, ServerLimits};
use ott_origin::{moq_server, tls, upload};
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing::{info, warn};

#[derive(Parser)]
#[command(name = "ott-origin", about = "StreamCore Cloud OTT Origin & JIT Chunk Minter")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Start the OTT origin HTTP/1.1 API & optional QUIC/MoQ streaming server.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        #[arg(long)]
        moq_bind: Option<SocketAddr>,
        #[arg(long)]
        moq_cert_der: Option<PathBuf>,
        #[arg(long)]
        moq_key_der: Option<PathBuf>,
        #[arg(long, default_value = "default")]
        default_channel: String,
        #[arg(long, default_value = "/tmp/streamcore-origin")]
        storage_dir: PathBuf,
        #[arg(long, default_value_t = 64)]
        cache_mib: usize,
        #[arg(long, default_value_t = 64)]
        max_clients: u32,
        /// Each channel can use up to --cache-mib of memory.
        #[arg(long, default_value_t = DEFAULT_MAX_CHANNELS)]
        max_channels: usize,
        #[arg(long, default_value_t = ServerLimits::default().max_connections)]
        max_connections: usize,
        /// Let mint and EPG URLs use http:// origins on private or loopback addresses.
        #[arg(long)]
        allow_private_origins: bool,
    },
}

/// Read from the environment, because arguments are visible to every local user.
const API_TOKEN_ENV: &str = "SC_API_TOKEN";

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
            moq_bind,
            moq_cert_der,
            moq_key_der,
            default_channel,
            storage_dir,
            cache_mib,
            max_clients,
            max_channels,
            max_connections,
            allow_private_origins,
        } => {
            let api_token = std::env::var(API_TOKEN_ENV).ok().filter(|t| !t.is_empty());
            if api_token.is_none() && !bind.ip().is_loopback() {
                warn!(
                    "{bind} is reachable from other machines and {API_TOKEN_ENV} is not set: \
                     anyone who can connect may upload, delete and control channels"
                );
            }
            let state = OriginState::with_config(OriginConfig {
                storage_dir,
                cache_bytes: cache_mib.saturating_mul(1024 * 1024),
                max_clients,
                max_upload_bytes: upload::max_upload_bytes_from_env()?,
                max_channels,
                allow_private_origins,
                api_token,
            })?;

            let moq_ep = if let Some(addr) = moq_bind {
                let (cert, key) = match (moq_cert_der, moq_key_der) {
                    (Some(c), Some(k)) => tls::load_der_cert_and_key(&c, &k)?,
                    (None, None) => {
                        let (leaf, key, _ca) = tls::generate_ephemeral_ca_and_leaf()?;
                        (leaf, key)
                    }
                    _ => bail!("specify both --moq-cert-der and --moq-key-der, or neither"),
                };
                let server_cfg = tls::build_server_config(cert, key)?;
                let ep = quinn::Endpoint::server(server_cfg, addr)?;
                info!("StreamCore ott-origin MoQ/QUIC listening on quic://{}", ep.local_addr()?);
                let ep_bg = ep.clone();
                let st_bg = state.clone();
                let def_ch = default_channel.clone();
                tokio::spawn(async move {
                    moq_server::serve_moq_endpoint(ep_bg, st_bg, def_ch).await;
                });
                Some(ep)
            } else {
                None
            };

            let app = build_router(state);
            let listener = tokio::net::TcpListener::bind(bind).await?;
            info!("StreamCore ott-origin HTTP listening on http://{}", listener.local_addr()?);
            let limits = ServerLimits {
                max_connections: max_connections.max(1),
                ..Default::default()
            };
            server::serve(listener, app, limits, server::shutdown_signal()).await;
            if let Some(ep) = moq_ep {
                ep.close(0u32.into(), b"shutdown");
            }
        }
    }
    Ok(())
}
