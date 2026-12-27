//! Which asset URLs a client may make the server open.
//!
//! `/mint` and EPG entries carry URLs, so without limits any caller could read local
//! files (`file:///...`) or reach services only this host can see (cloud metadata,
//! databases, admin panels).

use anyhow::{bail, Context, Result};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub enum SourcePolicy {
    /// No checks: for URLs written by the operator or by code.
    Unrestricted,
    /// `file://` only below `file_root`; `http://` only to public addresses, or also
    /// to private and loopback ones when `allow_private` is set.
    Restricted {
        file_root: PathBuf,
        allow_private: bool,
    },
}

impl SourcePolicy {
    pub(crate) async fn resolve_file(&self, path: &str) -> Result<PathBuf> {
        let Self::Restricted { file_root, .. } = self else {
            return Ok(PathBuf::from(path));
        };
        // Resolving symlinks and `..` first means the check is on the real target. One
        // message for "missing" and "forbidden", so it cannot be used to probe the disk.
        const DENIED: &str = "local asset not found in the storage directory";
        let root = tokio::fs::canonicalize(file_root).await.context(DENIED)?;
        match tokio::fs::canonicalize(Path::new(path)).await {
            Ok(real) if real.starts_with(&root) => Ok(real),
            _ => bail!(DENIED),
        }
    }

    /// Resolve `host` and keep only permitted addresses. The caller must connect to
    /// these exact addresses: resolving again would allow DNS rebinding.
    pub(crate) async fn resolve_host(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>> {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let addrs = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio::net::lookup_host((host, port)),
        )
        .await
        .map_err(|_| anyhow::anyhow!("timed out resolving origin host {host}"))?
        .with_context(|| format!("failed to resolve origin host {host}"))?;
        let allowed: Vec<_> = addrs.filter(|a| self.allows(a.ip())).collect();
        if allowed.is_empty() {
            bail!(
                "origin host {host} is not a public address; start the server with \
                 --allow-private-origins to permit private networks"
            );
        }
        Ok(allowed)
    }

    fn allows(&self, ip: IpAddr) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Restricted { allow_private, .. } => match classify(ip) {
                Reach::Public => true,
                Reach::Private => *allow_private,
                Reach::Never => false,
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Reach {
    Public,
    Private,
    /// Link-local (cloud metadata lives at 169.254.169.254), multicast, reserved.
    Never,
}

fn classify(ip: IpAddr) -> Reach {
    match ip {
        IpAddr::V4(v4) => classify_v4(v4),
        IpAddr::V6(v6) => classify_v6(v6),
    }
}

fn classify_v4(ip: Ipv4Addr) -> Reach {
    let [a, b, c, _] = ip.octets();
    match (a, b, c) {
        (0, ..) | (169, 254, _) | (224..=255, ..) => Reach::Never,
        (10 | 127, ..) | (172, 16..=31, _) | (192, 168, _) => Reach::Private,
        // Carrier-grade NAT, IETF protocol assignments, benchmarking.
        (100, 64..=127, _) | (192, 0, 0) | (198, 18..=19, _) => Reach::Private,
        _ => Reach::Public,
    }
}

fn classify_v6(ip: Ipv6Addr) -> Reach {
    let s = ip.segments();
    let embedded = |hi: u16, lo: u16| {
        let ([a, b], [c, d]) = (hi.to_be_bytes(), lo.to_be_bytes());
        classify_v4(Ipv4Addr::new(a, b, c, d))
    };
    match s {
        [0, 0, 0, 0, 0, 0, 0, 1] => Reach::Private,
        // IPv4-mapped, IPv4-compatible, NAT64 and 6to4 all lead to an IPv4 host.
        [0, 0, 0, 0, 0, 0xffff | 0, hi, lo] | [0x64, 0xff9b, 0, 0, 0, 0, hi, lo] => {
            embedded(hi, lo)
        }
        [0x2002, hi, lo, ..] => embedded(hi, lo),
        [0xfc00..=0xfdff, ..] => Reach::Private,
        [0x2000..=0x3fff, ..] => Reach::Public,
        _ => Reach::Never,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_are_classified_including_ipv4_hidden_in_ipv6() {
        for (ip, want) in [
            ("93.184.216.34", Reach::Public),
            ("172.32.0.1", Reach::Public),
            ("2606:4700::1111", Reach::Public),
            ("127.0.0.1", Reach::Private),
            ("10.1.2.3", Reach::Private),
            ("172.31.255.255", Reach::Private),
            ("192.168.0.9", Reach::Private),
            ("100.100.100.200", Reach::Private),
            ("::1", Reach::Private),
            ("fd00::1", Reach::Private),
            ("::ffff:127.0.0.1", Reach::Private),
            ("169.254.169.254", Reach::Never),
            ("0.0.0.0", Reach::Never),
            ("255.255.255.255", Reach::Never),
            ("::", Reach::Never),
            ("fe80::1", Reach::Never),
            ("ff02::1", Reach::Never),
            ("::ffff:169.254.169.254", Reach::Never),
            ("64:ff9b::a9fe:a9fe", Reach::Never),
            ("2002:a9fe:a9fe::1", Reach::Never),
        ] {
            assert_eq!(classify(ip.parse().unwrap()), want, "{ip}");
        }
    }

    #[tokio::test]
    async fn files_outside_the_root_are_refused_with_one_message() {
        let dir = std::env::temp_dir().join(format!("sc_policy_{}", uuid::Uuid::new_v4()));
        let root = dir.join("root");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("ok.mp4"), b"x").unwrap();
        std::fs::write(dir.join("secret"), b"x").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(dir.join("secret"), root.join("link")).unwrap();
        let policy = SourcePolicy::Restricted {
            file_root: root.clone(),
            allow_private: false,
        };
        let check = |p: PathBuf| {
            let policy = policy.clone();
            async move { policy.resolve_file(p.to_str().unwrap()).await }
        };
        assert!(check(root.join("ok.mp4")).await.is_ok());
        let mut errors = Vec::new();
        for bad in [
            dir.join("secret"),
            root.join("../secret"),
            root.join("link"),
            dir.join("missing"),
        ] {
            errors.push(check(bad).await.unwrap_err().to_string());
        }
        errors.dedup();
        assert_eq!(errors.len(), 1, "{errors:?}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
