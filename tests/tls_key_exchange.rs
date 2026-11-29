//! Checks which TLS key exchange the bridge negotiates, against a rustls server
//! with a configurable set of groups.

mod common;

use std::{sync::Arc, time::Duration};

use common::TestCerts;
use modbus_mqtt_bridge::{
    config::{KeyExchange, TlsConfig},
    tls,
};
use rumqttc::tokio_rustls::{
    TlsAcceptor,
    rustls::{
        NamedGroup, ServerConfig,
        crypto::{
            CryptoProvider, SupportedKxGroup,
            aws_lc_rs::{self, kx_group},
        },
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};
use tokio::net::TcpListener;

/// Starts a TLS server that offers only `groups`, accepts one handshake, and
/// returns its port.
async fn server(certs: &TestCerts, groups: Vec<&'static dyn SupportedKxGroup>) -> u16 {
    let provider = CryptoProvider {
        kx_groups: groups,
        ..aws_lc_rs::default_provider()
    };
    let chain = CertificateDer::pem_file_iter(&certs.server_cert)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(&certs.server_key).unwrap();
    let config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let _ = acceptor.accept(stream).await;
        }
    });
    port
}

async fn negotiate(
    mode: KeyExchange,
    groups: Vec<&'static dyn SupportedKxGroup>,
) -> anyhow::Result<NamedGroup> {
    let certs = TestCerts::generate(&format!("kx_{mode:?}_{}", groups.len()));
    let port = server(&certs, groups).await;
    let client = tls::client_config(&TlsConfig {
        ca_file: certs.ca.clone(),
        client_cert_file: None,
        client_key_file: None,
        key_exchange: mode,
    })?;
    tls::handshake(client, "localhost", port, Duration::from_secs(3)).await
}

#[tokio::test]
async fn hybrid_negotiates_ml_kem_when_the_broker_supports_it() {
    // The server lists X25519 first; the client still gets X25519MLKEM768
    // because that is the key share it sends first.
    let group = negotiate(
        KeyExchange::Hybrid,
        vec![kx_group::X25519, kx_group::X25519MLKEM768],
    )
    .await
    .unwrap();
    assert_eq!(group, NamedGroup::X25519MLKEM768);
}

#[tokio::test]
async fn hybrid_falls_back_to_x25519_for_classical_brokers() {
    let group = negotiate(KeyExchange::Hybrid, vec![kx_group::X25519])
        .await
        .unwrap();
    assert_eq!(group, NamedGroup::X25519);
}

#[tokio::test]
async fn post_quantum_only_negotiates_ml_kem() {
    let group = negotiate(
        KeyExchange::PostQuantumOnly,
        vec![kx_group::X25519, kx_group::X25519MLKEM768],
    )
    .await
    .unwrap();
    assert_eq!(group, NamedGroup::X25519MLKEM768);
}

#[tokio::test]
async fn post_quantum_only_refuses_classical_brokers() {
    let error = negotiate(KeyExchange::PostQuantumOnly, vec![kx_group::X25519])
        .await
        .expect_err("handshake must fail without ML-KEM");
    assert!(format!("{error:#}").contains("TLS handshake"));
}
