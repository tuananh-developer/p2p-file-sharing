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
const TRUSTED_PUBLIC_KEYS_FILE: &str = "trusted-peer-public-keys.txt";
const BLOCKED_PEER_IDS_FILE: &str = "blocked-peer-ids.txt";

/// Owns a persistent local TLS identity and public-key pins for trusted peers.
///
/// Peer IDs are derived from the DER-encoded SubjectPublicKeyInfo, not from the
/// complete certificate. Reissuing a certificate with the same public key therefore
/// keeps the same device identity.
pub struct PeerSecurityContext {
    directory: PathBuf,
    private_key_der: Vec<u8>,
    certificate_der: Vec<u8>,
    local_peer_id: Uuid,
    trusted_public_keys: Arc<RwLock<BTreeMap<Uuid, Vec<u8>>>>,
    blocked_peer_ids: Arc<RwLock<BTreeSet<Uuid>>>,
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

        let local_public_key = certificate_public_key(&certificate_der)?;
        let local_peer_id = stable_peer_id(&local_public_key);

        let trusted_path = directory.join(TRUSTED_PUBLIC_KEYS_FILE);
        let mut trusted_public_keys = BTreeMap::new();
        if trusted_path.exists() {
            ensure_not_symlink(&trusted_path)?;
            let content = fs::read_to_string(&trusted_path).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not read the trusted peer public-key store.",
                    error,
                )
            })?;
            for line in content.lines() {
                let mut fields = line.split_whitespace();
                let peer_id = fields.next()
                    .and_then(|value| Uuid::parse_str(value).ok())
                    .ok_or_else(|| PeerError::new(
                        "TLS_INITIALIZATION_FAILED",
                        "The trusted peer public-key store contains an invalid peer ID.",
                    ))?;
                let encoded_key = fields.next().ok_or_else(|| PeerError::new(
                    "TLS_INITIALIZATION_FAILED",
                    "The trusted peer public-key store contains a missing public key.",
                ))?;
                if fields.next().is_some() {
                    return Err(PeerError::new(
                        "TLS_INITIALIZATION_FAILED",
                        "The trusted peer public-key store contains malformed data.",
                    ));
                }
                let public_key = hex::decode(encoded_key).map_err(|error| {
                    PeerError::with_cause(
                        "TLS_INITIALIZATION_FAILED",
                        "The trusted peer public-key store contains an invalid public key.",
                        error,
                    )
                })?;
                if public_key.is_empty() || stable_peer_id(&public_key) != peer_id {
                    return Err(PeerError::new(
                        "TLS_INITIALIZATION_FAILED",
                        "A stored public key does not match its peer ID.",
                    ));
                }
                if trusted_public_keys.insert(peer_id, public_key).is_some() {
                    return Err(PeerError::new(
                        "TLS_INITIALIZATION_FAILED",
                        "The trusted peer public-key store contains a duplicate peer ID.",
                    ));
                }
            }
            restrict_file_permissions(&trusted_path);
        }

        let blocked_path = directory.join(BLOCKED_PEER_IDS_FILE);
        let mut blocked_peer_ids = BTreeSet::new();
        if blocked_path.exists() {
            ensure_not_symlink(&blocked_path)?;
            let content = fs::read_to_string(&blocked_path).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not read the revoked peer ID store.",
                    error,
                )
            })?;
            for line in content.lines() {
                let value = line.trim();
                if value.is_empty() {
                    continue;
                }
                let peer_id = Uuid::parse_str(value).map_err(|error| {
                    PeerError::with_cause(
                        "TLS_INITIALIZATION_FAILED",
                        "The revoked peer ID store contains an invalid peer ID.",
                        error,
                    )
                })?;
                blocked_peer_ids.insert(peer_id);
            }
            restrict_file_permissions(&blocked_path);
        }

        // Certificate fingerprints are not peer identities. Remove the obsolete
        // fingerprint deny-list; revocation is now persisted only by stable Peer ID.
        let legacy_blocked_path = directory.join("blocked-peer-fingerprints.txt");
        if legacy_blocked_path.exists() {
            ensure_not_symlink(&legacy_blocked_path)?;
            fs::remove_file(&legacy_blocked_path).map_err(|error| {
                PeerError::with_cause(
                    "TLS_INITIALIZATION_FAILED",
                    "Could not remove the obsolete certificate-fingerprint deny-list.",
                    error,
                )
            })?;
        }

        // Building both configurations validates the saved PKCS#8 key and
        // confirms that it matches the saved certificate.
        let crypto_provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let context = Self {
            directory,
            private_key_der,
            certificate_der,
            local_peer_id,
            trusted_public_keys: Arc::new(RwLock::new(trusted_public_keys)),
            blocked_peer_ids: Arc::new(RwLock::new(blocked_peer_ids)),
            persistence_lock: Mutex::new(()),
            crypto_provider,
        };
        context.build_client_config()?;
        context.build_server_config()?;
        Ok(context)
    }

    /// Stable local device identity derived from its persistent public key.
    pub fn local_peer_id(&self) -> Uuid {
        self.local_peer_id
    }

    /// Derives the stable peer ID from the public key in a TLS certificate.
    pub fn peer_id_for_peer_certificate(&self, der: &[u8]) -> Result<Uuid, PeerError> {
        let public_key = certificate_public_key(der)?;
        Ok(stable_peer_id(&public_key))
    }

    /// Pins the certificate's public key to the peer ID on first use (TOFU).
    ///
    /// The peer ID is independently derived from the public key, so a handshake
    /// cannot bind an arbitrary key to another device's ID. Existing pins reject
    /// key changes, and revoked IDs cannot be trusted again without an explicit
    /// restore action.
    pub fn trust_peer_certificate(
        &self,
        peer_id: Uuid,
        certificate_der: &[u8],
    ) -> Result<bool, PeerError> {
        let public_key = certificate_public_key(certificate_der)?;
        if stable_peer_id(&public_key) != peer_id {
            return Err(PeerError::new(
                "PEER_IDENTITY_MISMATCH",
                "The presented public key does not match the peer ID.",
            ));
        }

        if read_unpoisoned(&self.blocked_peer_ids).contains(&peer_id) {
            return Err(PeerError::new(
                "PEER_IDENTITY_REVOKED",
                "This peer identity was revoked on this device.",
            ));
        }

        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut updated = read_unpoisoned(&self.trusted_public_keys).clone();
        if let Some(existing_key) = updated.get(&peer_id) {
            if existing_key == &public_key {
                return Ok(false);
            }
            return Err(PeerError::new(
                "PEER_IDENTITY_CHANGED",
                format!("Peer {peer_id} presented a different public key than the one trusted previously."),
            ));
        }

        if updated.iter().any(|(existing_id, existing_key)| {
            *existing_id != peer_id && existing_key == &public_key
        }) {
            return Err(PeerError::new(
                "PEER_PUBLIC_KEY_REUSED",
                "This public key is already bound to a different peer identity.",
            ));
        }

        updated.insert(peer_id, public_key);
        self.persist_trusted_public_keys(&updated)?;
        *write_unpoisoned(&self.trusted_public_keys) = updated;
        Ok(true)
    }

    /// Removes a trusted public-key pin without blocking the peer identity.
    /// A later connection is treated as first use and follows the normal TOFU flow.
    pub fn forget_peer_identity(&self, peer_id: Uuid) -> Result<(), PeerError> {
        if peer_id == self.local_peer_id {
            return Err(PeerError::new(
                "INVALID_PEER_IDENTITY",
                "A device cannot forget its own peer identity.",
            ));
        }

        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut trusted = read_unpoisoned(&self.trusted_public_keys).clone();
        if trusted.remove(&peer_id).is_none() {
            return Err(PeerError::new(
                "PEER_NOT_TRUSTED",
                "The requested peer is not in the trusted-device list.",
            ));
        }

        self.persist_trusted_public_keys(&trusted)?;
        *write_unpoisoned(&self.trusted_public_keys) = trusted;
        Ok(())
    }

    pub fn trusted_peer_ids(&self) -> Vec<Uuid> {
        read_unpoisoned(&self.trusted_public_keys).keys().copied().collect()
    }

    pub fn revoked_peer_ids(&self) -> Vec<Uuid> {
        read_unpoisoned(&self.blocked_peer_ids).iter().copied().collect()
    }

    /// Revokes a peer identity and persists the deny decision by stable Peer ID.
    pub fn revoke_peer_identity(&self, peer_id: Uuid) -> Result<(), PeerError> {
        if peer_id == self.local_peer_id {
            return Err(PeerError::new(
                "INVALID_PEER_IDENTITY",
                "A device cannot revoke its own peer identity.",
            ));
        }

        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut trusted = read_unpoisoned(&self.trusted_public_keys).clone();
        let mut blocked = read_unpoisoned(&self.blocked_peer_ids).clone();
        if trusted.remove(&peer_id).is_none() {
            if blocked.contains(&peer_id) {
                return Ok(());
            }
            return Err(PeerError::new(
                "PEER_NOT_TRUSTED",
                "The requested peer is not in the trusted-device list.",
            ));
        }
        blocked.insert(peer_id);

        self.persist_trusted_public_keys(&trusted)?;
        self.persist_blocked_peer_ids(&blocked)?;
        *write_unpoisoned(&self.trusted_public_keys) = trusted;
        *write_unpoisoned(&self.blocked_peer_ids) = blocked;
        Ok(())
    }

    /// Removes a revocation. The peer will be pinned again only after a new
    /// successful handshake with the same public-key-derived Peer ID.
    pub fn restore_peer_identity(&self, peer_id: Uuid) -> Result<(), PeerError> {
        if peer_id == self.local_peer_id {
            return Err(PeerError::new(
                "INVALID_PEER_IDENTITY",
                "A device cannot restore its own peer identity.",
            ));
        }

        let _guard = lock_unpoisoned(&self.persistence_lock);
        let mut blocked = read_unpoisoned(&self.blocked_peer_ids).clone();
        if !blocked.remove(&peer_id) {
            return Err(PeerError::new(
                "PEER_NOT_REVOKED",
                "The requested peer identity is not revoked.",
            ));
        }
        self.persist_blocked_peer_ids(&blocked)?;
        *write_unpoisoned(&self.blocked_peer_ids) = blocked;
        Ok(())
    }

    fn persist_trusted_public_keys(
        &self,
        peers: &BTreeMap<Uuid, Vec<u8>>,
    ) -> Result<(), PeerError> {
        let content = peers
            .iter()
            .map(|(peer_id, public_key)| format!("{peer_id} {}", hex::encode(public_key)))
            .collect::<Vec<_>>()
            .join("\n");
        let content = if content.is_empty() {
            content
        } else {
            format!("{content}\n")
        };
        write_identity_file(
            &self.directory.join(TRUSTED_PUBLIC_KEYS_FILE),
            content.as_bytes(),
        )
        .map_err(|error| {
            PeerError::with_cause(
                "TLS_INITIALIZATION_FAILED",
                "Could not persist trusted peer public keys.",
                error,
            )
        })
    }

    fn persist_blocked_peer_ids(&self, peer_ids: &BTreeSet<Uuid>) -> Result<(), PeerError> {
        let content = peer_ids
            .iter()
            .map(Uuid::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        let content = if content.is_empty() {
            content
        } else {
            format!("{content}\n")
        };
        write_identity_file(
            &self.directory.join(BLOCKED_PEER_IDS_FILE),
            content.as_bytes(),
        )
        .map_err(|error| {
            PeerError::with_cause(
                "TLS_INITIALIZATION_FAILED",
                "Could not persist revoked peer IDs.",
                error,
            )
        })
    }

    pub fn tls_acceptor(&self) -> Result<TlsAcceptor, PeerError> {
        Ok(TlsAcceptor::from(Arc::new(self.build_server_config()?)))
    }

    pub fn tls_connector(&self) -> Result<TlsConnector, PeerError> {
        Ok(TlsConnector::from(Arc::new(self.build_client_config()?)))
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

fn certificate_public_key(der: &[u8]) -> Result<Vec<u8>, PeerError> {
    let (remaining, certificate) = X509Certificate::from_der(der).map_err(|error| {
        PeerError::with_cause(
            "TLS_INITIALIZATION_FAILED",
            "The peer certificate is not valid X.509 DER.",
            error,
        )
    })?;
    if !remaining.is_empty() {
        return Err(PeerError::new(
            "TLS_INITIALIZATION_FAILED",
            "The peer certificate contains trailing data.",
        ));
    }
    let public_key = certificate.public_key().raw;
    if public_key.is_empty() {
        return Err(PeerError::new(
            "TLS_INITIALIZATION_FAILED",
            "The peer certificate does not contain a public key.",
        ));
    }
    Ok(public_key.to_vec())
}

/// Stable 128-bit Peer ID derived from the SHA-256 digest of DER SubjectPublicKeyInfo.
fn stable_peer_id(public_key_der: &[u8]) -> Uuid {
    let digest = Sha256::digest(public_key_der);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // RFC 4122 UUID variant with a deterministic version-5-style identifier.
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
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
                "Expected exactly one peer certificate.".into(),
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
                "Expected exactly one peer certificate.".into(),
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
            "Peer identity and trust-store files must not be symbolic links.",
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
    fn peer_id_is_derived_from_the_public_key_and_survives_restart() {
        let directory = std::env::temp_dir().join(format!("p2p-security-test-{}", Uuid::new_v4()));
        let context = PeerSecurityContext::new(&directory).unwrap();
        let local_peer_id = context.local_peer_id();

        assert_eq!(
            context.peer_id_for_peer_certificate(&context.certificate_der).unwrap(),
            local_peer_id
        );
        assert!(context.trusted_peer_ids().is_empty());
        assert!(context.revoked_peer_ids().is_empty());
        drop(context);

        let reopened = PeerSecurityContext::new(&directory).unwrap();
        assert_eq!(reopened.local_peer_id(), local_peer_id);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn persists_public_key_pins_and_revocations_across_restarts() {
        let directory = std::env::temp_dir().join(format!("p2p-security-test-{}", Uuid::new_v4()));
        let context = PeerSecurityContext::new(&directory).unwrap();
        let remote_directory = directory.join("remote");
        let remote = PeerSecurityContext::new(&remote_directory).unwrap();
        let remote_peer_id = remote.local_peer_id();

        assert!(context.trust_peer_certificate(remote_peer_id, &remote.certificate_der).unwrap());
        assert!(!context.trust_peer_certificate(remote_peer_id, &remote.certificate_der).unwrap());
        assert_eq!(context.trusted_peer_ids(), vec![remote_peer_id]);
        drop(context);

        let reopened = PeerSecurityContext::new(&directory).unwrap();
        assert!(!reopened.trust_peer_certificate(remote_peer_id, &remote.certificate_der).unwrap());
        reopened.revoke_peer_identity(remote_peer_id).unwrap();
        assert!(reopened.trusted_peer_ids().is_empty());
        assert_eq!(reopened.revoked_peer_ids(), vec![remote_peer_id]);
        assert_eq!(
            reopened.trust_peer_certificate(remote_peer_id, &remote.certificate_der).unwrap_err().code(),
            "PEER_IDENTITY_REVOKED"
        );
        drop(reopened);

        let reopened = PeerSecurityContext::new(&directory).unwrap();
        assert_eq!(reopened.revoked_peer_ids(), vec![remote_peer_id]);
        reopened.restore_peer_identity(remote_peer_id).unwrap();
        assert!(reopened.revoked_peer_ids().is_empty());
        assert!(reopened.trust_peer_certificate(remote_peer_id, &remote.certificate_der).unwrap());

        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn removes_obsolete_certificate_fingerprint_deny_list_and_uses_peer_id_revocation() {
        let directory = std::env::temp_dir().join(format!("p2p-security-test-{}", Uuid::new_v4()));
        let remote = PeerSecurityContext::new(directory.join("remote")).unwrap();
        let legacy_path = directory.join("blocked-peer-fingerprints.txt");
        std::fs::create_dir_all(&directory).unwrap();
        let old_fingerprint = hex::encode_upper(Sha256::digest(&remote.certificate_der));
        std::fs::write(&legacy_path, format!("{old_fingerprint}\n")).unwrap();

        let context = PeerSecurityContext::new(&directory).unwrap();
        assert!(!legacy_path.exists());
        assert!(context
            .trust_peer_certificate(remote.local_peer_id(), &remote.certificate_der)
            .unwrap());

        context.revoke_peer_identity(remote.local_peer_id()).unwrap();
        assert_eq!(
            context
                .trust_peer_certificate(remote.local_peer_id(), &remote.certificate_der)
                .unwrap_err()
                .code(),
            "PEER_IDENTITY_REVOKED"
        );
        context.restore_peer_identity(remote.local_peer_id()).unwrap();
        assert!(context
            .trust_peer_certificate(remote.local_peer_id(), &remote.certificate_der)
            .unwrap());

        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn forgetting_peer_removes_pin_without_revoking_identity() {
        let directory = std::env::temp_dir().join(format!("p2p-security-test-{}", Uuid::new_v4()));
        let context = PeerSecurityContext::new(&directory).unwrap();
        let remote = PeerSecurityContext::new(directory.join("remote")).unwrap();
        let remote_peer_id = remote.local_peer_id();

        assert!(context
            .trust_peer_certificate(remote_peer_id, &remote.certificate_der)
            .unwrap());
        context.forget_peer_identity(remote_peer_id).unwrap();

        assert!(context.trusted_peer_ids().is_empty());
        assert!(context.revoked_peer_ids().is_empty());
        assert!(context
            .trust_peer_certificate(remote_peer_id, &remote.certificate_der)
            .unwrap());

        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rejects_a_peer_id_that_does_not_match_the_presented_public_key() {
        let directory = std::env::temp_dir().join(format!("p2p-security-test-{}", Uuid::new_v4()));
        let context = PeerSecurityContext::new(&directory).unwrap();
        let remote = PeerSecurityContext::new(directory.join("remote")).unwrap();
        let incorrect_peer_id = Uuid::new_v4();

        assert_eq!(
            context.trust_peer_certificate(incorrect_peer_id, &remote.certificate_der).unwrap_err().code(),
            "PEER_IDENTITY_MISMATCH"
        );

        std::fs::remove_dir_all(directory).unwrap();
    }
}
