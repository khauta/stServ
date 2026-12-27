use anyhow::{bail, Context, Result};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::collections::hash_map::RandomState;
use std::fs;
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[allow(deprecated)]
fn ring_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn load_der_cert_and_key(
    cert_path: &Path,
    key_path: &Path,
) -> Result<(CertificateDer<'static>, PrivateKeyDer<'static>)> {
    let cert_bytes = fs::read(cert_path)
        .with_context(|| format!("failed to read TLS cert {}", cert_path.display()))?;
    let key_bytes = fs::read(key_path)
        .with_context(|| format!("failed to read TLS key {}", key_path.display()))?;
    Ok((
        CertificateDer::from(cert_bytes),
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes)),
    ))
}

/// Generate an ephemeral RFC-5280 root CA + `CA:FALSE` ECDSA P-256 leaf cert.
pub fn generate_ephemeral_ca_and_leaf() -> Result<(
    CertificateDer<'static>,
    PrivateKeyDer<'static>,
    CertificateDer<'static>,
)> {
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "streamcore_ott_tls_{}_{}_{:016x}",
        std::process::id(),
        seq,
        RandomState::new().build_hasher().finish()
    ));
    // The private key passes through here, so the directory must be new and ours
    // alone: another local user could prepare one under a predictable name.
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(&dir)?;
    let _guard = TempDirGuard(dir.clone());

    let ca_key = dir.join("ca_key.pem");
    let ca_cert_pem = dir.join("ca.pem");
    let ca_cert_der = dir.join("ca.der");
    let leaf_ec = dir.join("leaf_ec.pem");
    let leaf_key_der = dir.join("leaf_key.der");
    let leaf_csr = dir.join("leaf.csr");
    let leaf_ext = dir.join("leaf.ext");
    let leaf_cert_der = dir.join("leaf.der");

    fs::write(
        &leaf_ext,
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )?;

    let run = |args: &[&str]| -> Result<()> {
        let out = Command::new("openssl").args(args).output()?;
        if !out.status.success() {
            bail!(
                "openssl failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    };

    run(&["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", ca_key.to_str().unwrap()])?;
    run(&[
        "req", "-new", "-x509", "-key", ca_key.to_str().unwrap(),
        "-out", ca_cert_pem.to_str().unwrap(), "-days", "7",
        "-subj", "/CN=StreamCore-OTT-Ephemeral-CA",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    ])?;
    run(&[
        "x509", "-in", ca_cert_pem.to_str().unwrap(),
        "-outform", "DER", "-out", ca_cert_der.to_str().unwrap(),
    ])?;
    run(&["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", leaf_ec.to_str().unwrap()])?;
    run(&[
        "pkcs8", "-topk8", "-nocrypt", "-inform", "PEM", "-in", leaf_ec.to_str().unwrap(),
        "-outform", "DER", "-out", leaf_key_der.to_str().unwrap(),
    ])?;
    run(&[
        "req", "-new", "-key", leaf_ec.to_str().unwrap(),
        "-out", leaf_csr.to_str().unwrap(), "-subj", "/CN=localhost",
    ])?;
    run(&[
        "x509", "-req", "-in", leaf_csr.to_str().unwrap(),
        "-CA", ca_cert_pem.to_str().unwrap(), "-CAkey", ca_key.to_str().unwrap(),
        "-CAcreateserial", "-days", "7", "-extfile", leaf_ext.to_str().unwrap(),
        "-outform", "DER", "-out", leaf_cert_der.to_str().unwrap(),
    ])?;

    let (leaf_cert, leaf_key) = load_der_cert_and_key(&leaf_cert_der, &leaf_key_der)?;
    let ca_cert = CertificateDer::from(fs::read(&ca_cert_der)?);
    Ok((leaf_cert, leaf_key, ca_cert))
}

pub fn build_server_config(
    cert: CertificateDer<'static>,
    key: PrivateKeyDer<'static>,
) -> Result<quinn::ServerConfig> {
    let mut tls = rustls::ServerConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)?;
    tls.alpn_protocols = vec![b"sc-moq/1".to_vec()];
    let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)?;
    let mut cfg = quinn::ServerConfig::with_crypto(Arc::new(quic_crypto));
    let mut transport = quinn::TransportConfig::default();
    // Viewers open one control stream and nothing else; more would only tie up memory.
    transport.max_concurrent_uni_streams(0u32.into());
    transport.max_concurrent_bidi_streams(1u32.into());
    // Keeps viewers connected while a channel is quiet; dead peers still time out.
    transport.keep_alive_interval(Some(std::time::Duration::from_secs(10)));
    transport.stream_receive_window(65_536u32.into());
    cfg.transport_config(Arc::new(transport));
    Ok(cfg)
}

pub fn build_pinned_client_config(ca_cert: CertificateDer<'static>) -> Result<quinn::ClientConfig> {
    build_pinned_client_config_with_window(ca_cert, None)
}

pub fn build_pinned_client_config_with_window(
    ca_cert: CertificateDer<'static>,
    stream_receive_window: Option<u32>,
) -> Result<quinn::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca_cert)?;
    let mut tls = rustls::ClientConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"sc-moq/1".to_vec()];
    let quic_crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)?;
    let mut cfg = quinn::ClientConfig::new(Arc::new(quic_crypto));
    if let Some(win) = stream_receive_window {
        let mut transport = quinn::TransportConfig::default();
        transport.stream_receive_window(win.into());
        cfg.transport_config(Arc::new(transport));
    }
    Ok(cfg)
}
