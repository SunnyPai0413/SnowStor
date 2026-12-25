//! TLS certificate loading, ephemeral self-signed generation, and rustls/quinn
//! server configuration helpers.

use std::fs;
use std::io::BufReader;
use std::path::Path;
use std::sync::{Arc, Once};

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use thiserror::Error;

static CRYPTO_PROVIDER_INIT: Once = Once::new();

/// Install the `ring` rustls crypto provider exactly once per process.
#[allow(deprecated)]
pub fn install_crypto_provider() {
    CRYPTO_PROVIDER_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    install_crypto_provider();
    if let Some(provider) = rustls::crypto::CryptoProvider::get_default() {
        return provider.clone();
    }
    #[allow(deprecated)]
    {
        Arc::new(rustls::crypto::ring::default_provider())
    }
}

/// Errors produced while loading or configuring TLS material.
#[derive(Debug, Error)]
pub enum TlsError {
    /// Filesystem read failure.
    #[error("TLS I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// A certificate path was configured without a private key path.
    #[error("TLS certificate path provided without a private key path")]
    MissingKeyPath,
    /// A private key path was configured without a certificate path.
    #[error("TLS private key path provided without a certificate path")]
    MissingCertPath,
    /// No PEM certificate blocks were found.
    #[error("no certificates found in {0}")]
    NoCertificates(String),
    /// No PEM private key block was found.
    #[error("no private key found in {0}")]
    NoPrivateKey(String),
    /// Ephemeral certificate generation failed.
    #[error("certificate generation failed: {0}")]
    Rcgen(String),
    /// rustls configuration failed.
    #[error("rustls configuration failed: {0}")]
    Rustls(String),
    /// quinn configuration failed.
    #[error("quinn configuration failed: {0}")]
    Quinn(String),
}

/// Loaded TLS certificate chain and private key material.
pub struct TlsMaterial {
    /// Certificate chain encoded as PEM.
    pub cert_pem: String,
    /// Parsed DER certificate chain.
    pub certs: Vec<CertificateDer<'static>>,
    /// Parsed private key.
    pub key: PrivateKeyDer<'static>,
}

impl TlsMaterial {
    /// Load TLS material from PEM files, or generate an ephemeral self-signed
    /// certificate when both paths are `None`.
    pub fn load(cert_path: Option<&Path>, key_path: Option<&Path>) -> Result<Self, TlsError> {
        install_crypto_provider();
        match (cert_path, key_path) {
            (Some(cert_path), Some(key_path)) => Self::from_pem_files(cert_path, key_path),
            (None, None) => Self::generate_ephemeral(),
            (Some(_), None) => Err(TlsError::MissingKeyPath),
            (None, Some(_)) => Err(TlsError::MissingCertPath),
        }
    }

    /// Load TLS material from explicit PEM files.
    pub fn from_pem_files(cert_path: &Path, key_path: &Path) -> Result<Self, TlsError> {
        install_crypto_provider();
        let cert_bytes = fs::read(cert_path)?;
        let key_bytes = fs::read(key_path)?;

        let cert_pem = String::from_utf8_lossy(&cert_bytes).into_owned();
        let mut cert_reader = BufReader::new(cert_bytes.as_slice());
        let certs = rustls_pemfile::certs(&mut cert_reader)
            .collect::<Result<Vec<CertificateDer<'static>>, std::io::Error>>()?;
        if certs.is_empty() {
            return Err(TlsError::NoCertificates(cert_path.display().to_string()));
        }

        let mut key_reader = BufReader::new(key_bytes.as_slice());
        let key = rustls_pemfile::private_key(&mut key_reader)?
            .ok_or_else(|| TlsError::NoPrivateKey(key_path.display().to_string()))?;

        Ok(Self {
            cert_pem,
            certs,
            key,
        })
    }

    /// Generate an ephemeral self-signed certificate valid for `localhost`,
    /// `127.0.0.1`, and `::1`.
    pub fn generate_ephemeral() -> Result<Self, TlsError> {
        install_crypto_provider();
        let certified = rcgen::generate_simple_self_signed(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
            "::1".to_string(),
        ])
        .map_err(|err| TlsError::Rcgen(err.to_string()))?;

        let cert_pem = certified.cert.pem();
        let certs = vec![certified.cert.der().clone()];

        let key_pem = certified.key_pair.serialize_pem();
        let mut key_reader = BufReader::new(key_pem.as_bytes());
        let key = rustls_pemfile::private_key(&mut key_reader)?
            .ok_or_else(|| TlsError::NoPrivateKey("generated ephemeral key".to_string()))?;

        Ok(Self {
            cert_pem,
            certs,
            key,
        })
    }

    /// Build a rustls server configuration for TCP HTTPS with HTTP/2 and
    /// HTTP/1.1 ALPN.
    pub fn build_tcp_server_config(&self) -> Result<rustls::ServerConfig, TlsError> {
        let provider = crypto_provider();
        let mut config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|err| TlsError::Rustls(err.to_string()))?
            .with_no_client_auth()
            .with_single_cert(self.certs.clone(), self.key.clone_key())
            .map_err(|err| TlsError::Rustls(err.to_string()))?;
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(config)
    }

    /// Build a quinn server configuration for HTTP/3 over QUIC with `h3` ALPN.
    pub fn build_quic_server_config(&self) -> Result<quinn::ServerConfig, TlsError> {
        let provider = crypto_provider();
        let mut tls_config = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|err| TlsError::Rustls(err.to_string()))?
            .with_no_client_auth()
            .with_single_cert(self.certs.clone(), self.key.clone_key())
            .map_err(|err| TlsError::Rustls(err.to_string()))?;
        tls_config.alpn_protocols = vec![b"h3".to_vec()];

        let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls_config)
            .map_err(|err| TlsError::Quinn(err.to_string()))?;
        Ok(quinn::ServerConfig::with_crypto(Arc::new(quic_crypto)))
    }
}
