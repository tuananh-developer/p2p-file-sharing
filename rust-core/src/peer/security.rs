use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use rcgen::{
    CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, RsaKeySize, PKCS_RSA_SHA256,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, UnixTime};
use rustls::{
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    server::danger::{ClientCertVerified, ClientCertVerifier},
    CertificateError, DistinguishedName, DigitallySignedStruct, SignatureScheme,
};
use sha2::{Digest, Sha256};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use x509_parser::prelude::*;
use ::time::{Duration as TimeDuration, OffsetDateTime};
use uuid::Uuid;

use super::PeerError;

pub const TLS_PROTOCOL: &str = "TLSv1.3";
const IDENTITY_KEY_FILE: &str = "identity-rsa3072.pk8";
const IDENTITY_CERT_FILE: &str = "identity-rsa3072.cer";
const TRUSTED_PEERS_FILE: &str = "trusted-peer-fingerprints.txt";
const TRUSTED_IDENTITIES_FILE: &str = "trusted-peer-identities.txt";
const BLOCKED_FINGERPRINTS_FILE: &str = "blocked-peer-fingerprints.txt";

/// Owns a persistent local RSA-3072 X.509 identity and explicit peer pins.
///
/// The same DER filenames and fingerprint format are used by the Java peer
/// implementation, allowing the Rust runtime to reuse an existing identity.
pub struct PeerSecurityContext {
    directory: PathBuf,
    private_key_der: Vec<u8>,
    certificate_der: Vec<u8>,
    local_fingerprint: String,
    local_peer_id: Uuid,
    trusted_fingerprints: Arc<RwLock<BTreeSet<String>>>,
    trusted_identities: Arc<RwLock<BTreeMap<Uuid, String>>>,
    blocked_fingerprints: Arc<RwLock<BTreeSet<String>>>,
    persistence_lock: Mutex<()>,
    crypto_provider: Arc<rustls::crypto::CryptoProvider>,
}

impl PeerSecurityContext {
    pub fn new(directory: impl AsRef<Path>) -> Result<Self, PeerError> {
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory).map_err(|error| {
            PeerError::with_cause(
                "TLS_INITIALIZATION_FAILED",
                "Could not create the peer security directory.",
                error,
            )
        })?;
        restrict_directory_permissions(&directory);

        let key_path = directory.join(IDENTITY_KEY_FILE);
        let certificate_path = directory.join(IDENTITY_CERT_FILE);
        let key_exists = key_path.exists();
        let certificate_exists = certificate_path.exists();
        if key_exists != certificate_exists {
            return Err(PeerError::new(
                "TLS_INITIALIZATION_FAILED",
                "Peer identity files are incomplete. Refusing to silently replace the identity.",
            ));
        }

        let (private_key_der, certificate_der) = if key_exists {
            ensure_not_symlink(&key_path)?;
            ensure_not_symlink(&certificate_path)?;
            (
                fs::read(&key_path).map_err(|error| {
                    PeerError::with_cause(
                        "TLS_INITIALIZATION_FAILED",
                        "Could not read the saved peer private key.",
                        error,
                    )
                })?,
                fs::read(&certificate_path).map_err(|error| {
                    PeerError::with_cause(
                        "TLS_INITIALIZATION_FAILED",
                        "Could not read the saved peer certificate.",
                        error,
                    )
                })?,
            )
        } else {
            let (key, certificate) = generate_identity()?;
            write_identity_file(&key_path, &key).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not persist the local peer private key.",
                    error,
                )
            })?;
            if let Err(error) = write_identity_file(&certificate_path, &certificate) {
                let _ = fs::remove_file(&key_path);
                return Err(PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not persist the local peer certificate.",
                    error,
                ));
            }
            (key, certificate)
        };

        let local_fingerprint = certificate_fingerprint(&certificate_der)?;
        let local_peer_id = stable_peer_id(&certificate_der);
        let trusted_path = directory.join(TRUSTED_PEERS_FILE);
        let mut trusted_fingerprints = BTreeSet::new();
        if trusted_path.exists() {
            ensure_not_symlink(&trusted_path)?;
            let content = fs::read_to_string(&trusted_path).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not read the trusted peer fingerprint store.",
                    error,
                )
            })?;
            for line in content.lines() {
                let value = line.trim();
                if !value.is_empty() {
                    trusted_fingerprints.insert(Self::normalize_fingerprint(value)?);
                }
            }
            restrict_file_permissions(&trusted_path);
        }

        let identities_path = directory.join(TRUSTED_IDENTITIES_FILE);
        let mut trusted_identities = BTreeMap::new();
        if identities_path.exists() {
            ensure_not_symlink(&identities_path)?;
            let content = fs::read_to_string(&identities_path).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not read the trusted peer identity store.",
                    error,
                )
            })?;
            for line in content.lines() {
                let mut fields = line.split_whitespace();
                let peer_id = fields.next().and_then(|value| Uuid::parse_str(value).ok())
                    .ok_or_else(|| PeerError::new("TLS_INITIALIZATION_FAILED", "The trusted peer identity store contains an invalid peer ID."))?;
                let fingerprint = fields.next()
                    .ok_or_else(|| PeerError::new("TLS_INITIALIZATION_FAILED", "The trusted peer identity store contains an invalid fingerprint."))?;
                if fields.next().is_some() {
                    return Err(PeerError::new("TLS_INITIALIZATION_FAILED", "The trusted peer identity store contains malformed data."));
                }
                let fingerprint = Self::normalize_fingerprint(fingerprint)?;
                if trusted_identities.insert(peer_id, fingerprint).is_some() {
                    return Err(PeerError::new("TLS_INITIALIZATION_FAILED", "The trusted peer identity store contains a duplicate peer ID."));
                }
            }
            let mut seen_fingerprints = BTreeSet::new();
            if trusted_identities.values().any(|fingerprint| !seen_fingerprints.insert(fingerprint.clone())) {
                return Err(PeerError::new("TLS_INITIALIZATION_FAILED", "The trusted peer identity store maps one certificate to multiple peer IDs."));
            }
            restrict_file_permissions(&identities_path);
        }

        let blocked_path = directory.join(BLOCKED_FINGERPRINTS_FILE);
        let mut blocked_fingerprints = BTreeSet::new();
        if blocked_path.exists() {
            ensure_not_symlink(&blocked_path)?;
            let content = fs::read_to_string(&blocked_path).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not read the blocked peer fingerprint store.",
                    error,
                )
            })?;
            for line in content.lines() {
                let value = line.trim();
                if !value.is_empty() {
                    blocked_fingerprints.insert(Self::normalize_fingerprint(value)?);
                }
            }
            restrict_file_permissions(&blocked_path);
        }

        // Building both configurations validates the saved PKCS#8 key and
        // confirms that it matches the saved certificate.
        let crypto_provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let trusted_fingerprints = Arc::new(RwLock::new(trusted_fingerprints));
        let context = Self {
            directory,
            private_key_der,
            certificate_der,
            local_fingerprint,
            local_peer_id,
            trusted_fingerprints,
            trusted_identities: Arc::new(RwLock::new(trusted_identities)),
            blocked_fingerprints: Arc::new(RwLock::new(blocked_fingerprints)),
            persistence_lock: Mutex::new(()),
            crypto_provider,
        };
        context.build_client_config()?;
        context.build_server_config()?;
        Ok(context)
    }

    pub fn local_fingerprint(&self) -> &str {
        &self.local_fingerprint
    }

    /// Stable device identity derived from the persisted installation certificate.
    pub fn local_peer_id(&self) -> Uuid {
        self.local_peer_id
    }

    /// Calculates the SHA-256 fingerprint of a certificate received during TLS.
    pub fn fingerprint_for_peer_certificate(&self, der: &[u8]) -> Result<String, PeerError> {
        certificate_fingerprint(der)
    }

    /// Derives the peer ID from the presented certificate so an endpoint
    /// cannot claim another device's ID in the application-level handshake.
    pub fn peer_id_for_peer_certificate(&self, der: &[u8]) -> Result<Uuid, PeerError> {
        certificate_fingerprint(der)?;
        Ok(stable_peer_id(der))
    }

    /// Trusts a peer certificate on first use and permanently binds it to its
    /// stable peer ID. A different certificate for the same peer ID is rejected.
    /// This is TOFU: it detects identity changes after first contact, but does
    /// not authenticate the publisher or protect the very first contact from MITM.
    pub fn trust_peer_identity(&self, peer_id: Uuid, fingerprint: &str) -> Result<bool, PeerError> {
        if peer_id == self.local_peer_id {
            return Err(PeerError::new("INVALID_PEER_IDENTITY", "A device cannot trust its own peer identity."));
        }
        let normalized = Self::normalize_fingerprint(fingerprint)?;
        if read_unpoisoned(&self.blocked_fingerprints).contains(&normalized) {
            return Err(PeerError::new(
                "PEER_IDENTITY_REVOKED",
                "This peer certificate was explicitly untrusted on this device. Re-trust its fingerprint manually before connecting again.",
            ));
        }
        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut updated = read_unpoisoned(&self.trusted_identities).clone();

        if let Some(existing) = updated.get(&peer_id) {
            if existing == &normalized {
                return Ok(false);
            }
            return Err(PeerError::new(
                "PEER_IDENTITY_CHANGED",
                format!("Peer {peer_id} presented a different certificate than the one trusted previously. Re-pair the device through a trusted channel before accepting the new identity."),
            ));
        }
        if updated.iter().any(|(existing_id, existing_fingerprint)| {
            *existing_id != peer_id && existing_fingerprint == &normalized
        }) {
            return Err(PeerError::new(
                "PEER_CERTIFICATE_REUSED",
                "This certificate is already bound to a different peer identity.",
            ));
        }

        updated.insert(peer_id, normalized);
        self.persist_peer_identities(&updated)?;
        *write_unpoisoned(&self.trusted_identities) = updated;
        Ok(true)
    }

    pub fn trusted_fingerprints(&self) -> Vec<String> {
        let mut fingerprints = read_unpoisoned(&self.trusted_fingerprints).clone();
        let blocked = read_unpoisoned(&self.blocked_fingerprints);
        fingerprints.extend(
            read_unpoisoned(&self.trusted_identities).values()
                .filter(|fingerprint| !blocked.contains(*fingerprint))
                .cloned(),
        );
        fingerprints.retain(|fingerprint| !blocked.contains(fingerprint));
        fingerprints.into_iter().collect()
    }

    pub fn trust_fingerprint(&self, fingerprint: &str) -> Result<(), PeerError> {
        let normalized = Self::normalize_fingerprint(fingerprint)?;
        if normalized == self.local_fingerprint {
            return Err(PeerError::new(
                "INVALID_PEER_FINGERPRINT",
                "A peer cannot trust its own identity fingerprint.",
            ));
        }

        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut updated = self.trusted_fingerprints();
        if !updated.contains(&normalized) {
            updated.push(normalized.clone());
        }
        updated.sort();
        let mut blocked = read_unpoisoned(&self.blocked_fingerprints).clone();
        blocked.remove(&normalized);
        self.persist_fingerprints(&updated)?;
        self.persist_blocked_fingerprints(&blocked)?;
        *write_unpoisoned(&self.trusted_fingerprints) = updated.into_iter().collect();
        *write_unpoisoned(&self.blocked_fingerprints) = blocked;
        Ok(())
    }

    pub fn remove_trusted_fingerprint(&self, fingerprint: &str) -> Result<(), PeerError> {
        let normalized = Self::normalize_fingerprint(fingerprint)?;
        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut updated = read_unpoisoned(&self.trusted_fingerprints).clone();
        updated.remove(&normalized);
        let mut blocked = read_unpoisoned(&self.blocked_fingerprints).clone();
        blocked.insert(normalized.clone());
        self.persist_fingerprints(&updated.iter().cloned().collect::<Vec<_>>())?;
        self.persist_blocked_fingerprints(&blocked)?;
        *write_unpoisoned(&self.trusted_fingerprints) = updated;
        *write_unpoisoned(&self.blocked_fingerprints) = blocked;
        Ok(())
    }

    pub fn tls_acceptor(&self) -> Result<TlsAcceptor, PeerError> {
        Ok(TlsAcceptor::from(Arc::new(self.build_server_config()?)))
    }

    pub fn tls_connector(&self) -> Result<TlsConnector, PeerError> {
        Ok(TlsConnector::from(Arc::new(self.build_client_config()?)))
    }

    pub fn normalize_fingerprint(value: &str) -> Result<String, PeerError> {
        let normalized: String = value
            .chars()
            .filter(|character| *character != ':' && *character != '-' && !character.is_ascii_whitespace())
            .flat_map(char::to_uppercase)
            .collect();
        if normalized.len() != 64
            || !normalized
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(PeerError::new(
                "INVALID_PEER_FINGERPRINT",
                "Fingerprint must contain exactly 64 hexadecimal characters.",
            ));
        }

        let mut formatted = String::with_capacity(95);
        for index in (0..normalized.len()).step_by(2) {
            if !formatted.is_empty() {
                formatted.push(':');
            }
            formatted.push_str(&normalized[index..index + 2]);
        }
        Ok(formatted)
    }

    fn persist_fingerprints(&self, fingerprints: &[String]) -> Result<(), PeerError> {
        let content = if fingerprints.is_empty() {
            String::new()
        } else {
            format!("{}\n", fingerprints.join("\n"))
        };
        write_identity_file(
            &self.directory.join(TRUSTED_PEERS_FILE),
            content.as_bytes(),
        )
        .map_err(|error| {
            PeerError::with_cause(
                "INVALID_PEER_FINGERPRINT",
                "Could not persist trusted peer fingerprints.",
                error,
            )
        })
    }

    fn persist_blocked_fingerprints(&self, fingerprints: &BTreeSet<String>) -> Result<(), PeerError> {
        let content = if fingerprints.is_empty() {
            String::new()
        } else {
            format!("{}\n", fingerprints.iter().cloned().collect::<Vec<_>>().join("\n"))
        };
        write_identity_file(&self.directory.join(BLOCKED_FINGERPRINTS_FILE), content.as_bytes())
            .map_err(|error| PeerError::with_cause(
                "TLS_INITIALIZATION_FAILED",
                "Could not persist blocked peer fingerprints.",
                error,
            ))
    }

    fn persist_peer_identities(&self, identities: &BTreeMap<Uuid, String>) -> Result<(), PeerError> {
        let content = identities.iter()
            .map(|(peer_id, fingerprint)| format!("{peer_id} {fingerprint}"))
            .collect::<Vec<_>>()
            .join("\n");
        let content = if content.is_empty() { content } else { format!("{content}\n") };
        write_identity_file(&self.directory.join(TRUSTED_IDENTITIES_FILE), content.as_bytes())
            .map_err(|error| PeerError::with_cause(
                "TLS_INITIALIZATION_FAILED",
                "Could not persist trusted peer identities.",
                error,
            ))
    }

    fn certificate(&self) -> CertificateDer<'static> {
        CertificateDer::from(self.certificate_der.clone())
    }

    fn private_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.private_key_der.clone()))
    }

    fn build_client_config(&self) -> Result<rustls::ClientConfig, PeerError> {
        let verifier = Arc::new(TofuServerVerifier {
            provider: Arc::clone(&self.crypto_provider),
        });
        let config = rustls::ClientConfig::builder_with_provider(Arc::clone(&self.crypto_provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(tls_config_error)?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_auth_cert(vec![self.certificate()], self.private_key())
            .map_err(tls_config_error)?;
        Ok(config)
    }

    fn build_server_config(&self) -> Result<rustls::ServerConfig, PeerError> {
        let verifier = Arc::new(TofuClientVerifier {
            provider: Arc::clone(&self.crypto_provider),
        });
        let config = rustls::ServerConfig::builder_with_provider(Arc::clone(&self.crypto_provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(tls_config_error)?
            .with_client_cert_verifier(verifier)
            .with_single_cert(vec![self.certificate()], self.private_key())
            .map_err(tls_config_error)?;
        Ok(config)
    }
}

fn generate_identity() -> Result<(Vec<u8>, Vec<u8>), PeerError> {
    let key = KeyPair::generate_rsa_for(&PKCS_RSA_SHA256, RsaKeySize::_3072).map_err(|error| {
        PeerError::with_cause(
            "TLS_INITIALIZATION_FAILED",
            "Could not generate an RSA-3072 local peer key.",
            error,
        )
    })?;
    let mut parameters = CertificateParams::default();
    let now = OffsetDateTime::now_utc();
    parameters.not_before = now - TimeDuration::minutes(5);
    parameters.not_after = now + TimeDuration::days(3650);
    parameters.distinguished_name.push(DnType::CommonName, "P2P File Sharing Peer");
    parameters.is_ca = IsCa::NoCa;
    parameters.key_usages = vec![KeyUsagePurpose::DigitalSignature, KeyUsagePurpose::KeyEncipherment];
    parameters.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ClientAuth,
        ExtendedKeyUsagePurpose::ServerAuth,
    ];
    let certificate = parameters.self_signed(&key).map_err(|error| {
        PeerError::with_cause(
            "TLS_INITIALIZATION_FAILED",
            "Could not create the local peer X.509 certificate.",
            error,
        )
    })?;
    Ok((key.serialize_der(), certificate.der().to_vec()))
}

fn stable_peer_id(der: &[u8]) -> Uuid {
    let digest = Sha256::digest(der);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // RFC 4122 UUID variant with a deterministic version-5-style identifier.
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn certificate_fingerprint(der: &[u8]) -> Result<String, PeerError> {
    let (remaining, _) = X509Certificate::from_der(der).map_err(|error| {
        PeerError::with_cause(
            "TLS_INITIALIZATION_FAILED",
            "The saved peer certificate is not valid X.509 DER.",
            error,
        )
    })?;
    if !remaining.is_empty() {
        return Err(PeerError::new(
            "TLS_INITIALIZATION_FAILED",
            "The saved peer certificate contains trailing data.",
        ));
    }
    let digest = Sha256::digest(der);
    let mut formatted = String::with_capacity(95);
    for byte in digest {
        use std::fmt::Write as _;
        if !formatted.is_empty() {
            formatted.push(':');
        }
        let _ = write!(&mut formatted, "{byte:02X}");
    }
    Ok(formatted)
}

fn validate_peer_certificate(
    der: &[u8],
    now: UnixTime,
) -> Result<(), rustls::Error> {
    let (remaining, certificate) = X509Certificate::from_der(der)
        .map_err(|_| rustls::Error::General("Peer certificate is not valid X.509 DER.".into()))?;
    if !remaining.is_empty() {
        return Err(rustls::Error::General(
            "Peer certificate contains trailing data.".into(),
        ));
    }

    let now_seconds = now.as_secs() as i64;
    if now_seconds < certificate.validity().not_before.timestamp() {
        return Err(rustls::Error::InvalidCertificate(CertificateError::NotValidYet));
    }
    if now_seconds > certificate.validity().not_after.timestamp() {
        return Err(rustls::Error::InvalidCertificate(CertificateError::Expired));
    }

    Ok(())
}

struct TofuServerVerifier {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl fmt::Debug for TofuServerVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("TofuServerVerifier").finish_non_exhaustive()
    }
}

impl ServerCertVerifier for TofuServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if !intermediates.is_empty() {
            return Err(rustls::Error::General(
                "Expected exactly one pinned peer certificate.".into(),
            ));
        }
        validate_peer_certificate(end_entity.as_ref(), now)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

struct TofuClientVerifier {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl fmt::Debug for TofuClientVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("TofuClientVerifier").finish_non_exhaustive()
    }
}

impl ClientCertVerifier for TofuClientVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        if !intermediates.is_empty() {
            return Err(rustls::Error::General(
                "Expected exactly one pinned peer certificate.".into(),
            ));
        }
        validate_peer_certificate(end_entity.as_ref(), now)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

fn tls_config_error(error: rustls::Error) -> PeerError {
    PeerError::with_cause(
        "TLS_INITIALIZATION_FAILED",
        "Could not initialize TLS 1.3 mutual authentication.",
        error,
    )
}

fn ensure_not_symlink(path: &Path) -> Result<(), PeerError> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        PeerError::with_cause(
            "TLS_INITIALIZATION_FAILED",
            "Could not inspect a peer security file.",
            error,
        )
    })?;
    if metadata.file_type().is_symlink() {
        return Err(PeerError::new(
            "TLS_INITIALIZATION_FAILED",
            "Peer identity and fingerprint files must not be symbolic links.",
        ));
    }
    Ok(())
}

fn write_identity_file(path: &Path, contents: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "Security file has no parent directory.")
    })?;
    let temporary = parent.join(format!(
        ".p2p-security-{}.tmp",
        uuid::Uuid::new_v4()
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary)?;
    let result = (|| {
        file.write_all(contents)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        restrict_file_permissions(path);
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn restrict_directory_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn restrict_file_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn read_unpoisoned<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_unpoisoned<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn lock_unpoisoned<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::PeerSecurityContext;
    use uuid::Uuid;

    #[test]
    fn normalizes_fingerprints_to_uppercase_colon_separated_hex() {
        let fingerprint = "aa-bb".to_owned() + &"cc".repeat(29) + "dd";
        let normalized = PeerSecurityContext::normalize_fingerprint(&fingerprint).unwrap();
        assert_eq!(normalized.len(), 95);
        assert!(normalized.starts_with("AA:BB:CC:CC"));
    }

    #[test]
    fn rejects_malformed_fingerprints() {
        assert!(PeerSecurityContext::normalize_fingerprint("xyz").is_err());
        assert!(PeerSecurityContext::normalize_fingerprint("AA:BB").is_err());
    }

    #[test]
    fn persists_identity_and_tofo_peer_pins_across_restarts() {
        let directory = std::env::temp_dir().join(format!("p2p-security-test-{}", Uuid::new_v4()));
        let context = PeerSecurityContext::new(&directory).unwrap();
        let fingerprint = context.local_fingerprint().to_owned();
        let local_peer_id = context.local_peer_id();
        assert_eq!(context.trusted_fingerprints(), Vec::<String>::new());
        assert!(context.trust_fingerprint(&fingerprint).is_err());

        let arbitrary = "AB".repeat(32);
        context.trust_fingerprint(&arbitrary).unwrap();

        let remote_peer_id = Uuid::new_v4();
        let remote_fingerprint = "CD".repeat(32);
        assert!(context.trust_peer_identity(remote_peer_id, &remote_fingerprint).unwrap());
        assert!(!context.trust_peer_identity(remote_peer_id, &remote_fingerprint).unwrap());
        assert!(context.trust_peer_identity(remote_peer_id, &"EF".repeat(32)).is_err());
        assert!(context.trusted_fingerprints().contains(
            &PeerSecurityContext::normalize_fingerprint(&remote_fingerprint).unwrap()
        ));
        drop(context);

        let reopened = PeerSecurityContext::new(&directory).unwrap();
        assert_eq!(reopened.local_fingerprint(), fingerprint);
        assert_eq!(reopened.local_peer_id(), local_peer_id);
        assert!(reopened.trusted_fingerprints().contains(
            &PeerSecurityContext::normalize_fingerprint(&arbitrary).unwrap()
        ));
        assert!(reopened.trusted_fingerprints().contains(
            &PeerSecurityContext::normalize_fingerprint(&remote_fingerprint).unwrap()
        ));
        assert!(reopened.trust_peer_identity(remote_peer_id, &"EF".repeat(32)).is_err());
        reopened.remove_trusted_fingerprint(&remote_fingerprint).unwrap();
        assert!(!reopened.trusted_fingerprints().contains(
            &PeerSecurityContext::normalize_fingerprint(&remote_fingerprint).unwrap()
        ));
        assert!(reopened.trust_peer_identity(remote_peer_id, &remote_fingerprint).is_err());
        reopened.trust_fingerprint(&remote_fingerprint).unwrap();
        assert!(!reopened.trust_peer_identity(remote_peer_id, &remote_fingerprint).unwrap());
        std::fs::remove_dir_all(directory).unwrap();
    }
}
