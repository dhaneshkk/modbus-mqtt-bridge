//! TLS for the MQTT connection: rustls with the aws-lc-rs provider and the
//! X25519MLKEM768 hybrid post-quantum key exchange offered first.

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use rumqttc::tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, NamedGroup, RootCertStore,
        crypto::{
            CryptoProvider, SupportedKxGroup,
            aws_lc_rs::{self, kx_group},
        },
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
        version::{TLS12, TLS13},
    },
};
use tokio::{net::TcpStream, time::timeout};

use crate::config::{KeyExchange, TlsConfig};

/// Key exchange groups offered to the broker, in preference order.
///
/// `hybrid` puts X25519MLKEM768 (ML-KEM-768 + X25519) first, so a broker that
/// supports it negotiates a post-quantum key, and keeps classical groups as a
/// fallback for brokers that don't. `post_quantum_only` offers nothing else.
pub fn kx_groups(mode: KeyExchange) -> Vec<&'static dyn SupportedKxGroup> {
    match mode {
        KeyExchange::Hybrid => vec![
            kx_group::X25519MLKEM768,
            kx_group::X25519,
            kx_group::SECP256R1,
            kx_group::SECP384R1,
        ],
        KeyExchange::PostQuantumOnly => vec![kx_group::X25519MLKEM768],
    }
}

/// Builds the rustls client configuration for the MQTT connection.
pub fn client_config(tls: &TlsConfig) -> Result<Arc<ClientConfig>> {
    let provider = CryptoProvider {
        kx_groups: kx_groups(tls.key_exchange),
        ..aws_lc_rs::default_provider()
    };

    // X25519MLKEM768 is a TLS 1.3 group, so post-quantum-only implies TLS 1.3 only.
    let versions: &[_] = match tls.key_exchange {
        KeyExchange::Hybrid => &[&TLS13, &TLS12],
        KeyExchange::PostQuantumOnly => &[&TLS13],
    };

    let builder = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .context("TLS protocol versions are not supported by the crypto provider")?
        .with_root_certificates(load_roots(&tls.ca_file)?);

    let config = match (&tls.client_cert_file, &tls.client_key_file) {
        (Some(cert), Some(key)) => builder
            .with_client_auth_cert(load_certs(cert)?, load_key(key)?)
            .context("invalid MQTT client certificate or key")?,
        (None, None) => builder.with_no_client_auth(),
        // Rejected by `AppConfig::validate`; kept here so the function is safe on its own.
        _ => bail!("mqtt.tls.client_cert_file and client_key_file must be set together"),
    };

    Ok(Arc::new(config))
}

/// Opens a TCP connection and completes a TLS handshake with the broker, returning the
/// negotiated key exchange group. Used by `--healthcheck` and by tests.
pub async fn handshake(
    config: Arc<ClientConfig>,
    host: &str,
    port: u16,
    limit: Duration,
) -> Result<NamedGroup> {
    let server_name = ServerName::try_from(host.to_string())
        .with_context(|| format!("'{host}' is not a valid TLS server name"))?;
    let stream = timeout(limit, async {
        let tcp = TcpStream::connect((host, port))
            .await
            .with_context(|| format!("failed to connect to mqtt broker {host}:{port}"))?;
        TlsConnector::from(config)
            .connect(server_name, tcp)
            .await
            .with_context(|| format!("TLS handshake with mqtt broker {host}:{port} failed"))
    })
    .await
    .context("mqtt TLS handshake timed out")??;

    stream
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .map(|group| group.name())
        .context("TLS handshake finished without a key exchange group")
}

fn load_roots(path: &Path) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in load_certs(path)? {
        roots
            .add(cert)
            .with_context(|| format!("invalid CA certificate in {}", path.display()))?;
    }
    Ok(roots)
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("failed to read certificates from {}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("failed to parse certificates in {}", path.display()))?;
    if certs.is_empty() {
        bail!("no PEM certificates found in {}", path.display());
    }
    Ok(certs)
}

fn load_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .with_context(|| format!("failed to read private key from {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_offers_post_quantum_group_first() {
        let groups: Vec<_> = kx_groups(KeyExchange::Hybrid)
            .iter()
            .map(|group| group.name())
            .collect();
        assert_eq!(groups[0], NamedGroup::X25519MLKEM768);
        assert!(groups.contains(&NamedGroup::X25519), "classical fallback");
    }

    #[test]
    fn post_quantum_only_offers_nothing_else() {
        let groups: Vec<_> = kx_groups(KeyExchange::PostQuantumOnly)
            .iter()
            .map(|group| group.name())
            .collect();
        assert_eq!(groups, vec![NamedGroup::X25519MLKEM768]);
    }
}
