use std::{
    collections::BTreeSet,
    fs,
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
};

use std::sync::{Arc, RwLock};

use rcgen::{
    CertificateParams, DistinguishedName as RcgenDistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, PKCS_RSA_SHA256, PublicKeyData,
    RsaKeySize,
};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, DistinguishedName, Error as TlsError,
    ServerConfig, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use x509_parser::{certificate::X509Certificate, prelude::FromDer};
use zeroize::Zeroize;

const IDENTITY_KEY_FILE: &str = "identity-rsa3072.pk8";
const IDENTITY_CERT_FILE: &str = "identity-rsa3072.cer";
const TRUSTED_PEERS_FILE: &str = "trusted-peer-fingerprints.txt";
const MAX_PRIVATE_KEY_BYTES: u64 = 32 * 1024;
const MAX_CERTIFICATE_BYTES: u64 = 64 * 1024;
const MAX_TRUST_STORE_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SecuritySnapshot {
    pub protocol: &'static str,
    pub local_fingerprint: String,
    pub trusted_fingerprints: Vec<String>,
}

/// Persistent local peer identity and explicit SHA-256 peer pins.
///
/// The on-disk formats intentionally match the Java implementation so a
/// Tauri migration can reuse an existing identity without changing its peer
/// fingerprint or forcing every device to trust a new certificate.
pub struct SecurityContext {
    directory: PathBuf,
    private_key_path: PathBuf,
    certificate_path: PathBuf,
    trusted_peers_path: PathBuf,
    private_key_der: Vec<u8>,
    certificate_der: Vec<u8>,
    local_fingerprint: String,
    trusted_fingerprints: Arc<RwLock<BTreeSet<String>>>,
}

impl SecurityContext {
    pub fn open(directory: impl AsRef<Path>) -> io::Result<Self> {
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;
        restrict_directory_permissions(&directory)?;

        let private_key_path = directory.join(IDENTITY_KEY_FILE);
        let certificate_path = directory.join(IDENTITY_CERT_FILE);
        let trusted_peers_path = directory.join(TRUSTED_PEERS_FILE);

        let key_exists = path_exists_without_following(&private_key_path)?;
        let certificate_exists = path_exists_without_following(&certificate_path)?;
        if key_exists != certificate_exists {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "Peer identity files are incomplete. Refusing to silently replace the identity.",
            ));
        }

        let (private_key_der, certificate_der) = if key_exists {
            reject_symlink(&private_key_path)?;
            reject_symlink(&certificate_path)?;

            let mut private_key_der = read_bounded(&private_key_path, MAX_PRIVATE_KEY_BYTES)?;
            let certificate_der = read_bounded(&certificate_path, MAX_CERTIFICATE_BYTES)?;

            if let Err(error) = validate_identity(&private_key_der, &certificate_der) {
                private_key_der.zeroize();
                return Err(error);
            }

            restrict_file_permissions(&private_key_path)?;
            restrict_file_permissions(&certificate_path)?;
            (private_key_der, certificate_der)
        } else {
            let key_pair = KeyPair::generate_rsa_for(&PKCS_RSA_SHA256, RsaKeySize::_3072).map_err(
                |error| {
                    io_error(
                        "Could not generate a persistent RSA-3072 peer identity",
                        error,
                    )
                },
            )?;
            let certificate_der = generate_certificate(&key_pair)?;
            let private_key_der = key_pair.serialize_der();

            // Validate the generated material before committing either file.
            validate_identity(&private_key_der, &certificate_der)?;
            persist_private_file_initial(&private_key_path, &private_key_der)?;
            if let Err(error) = persist_private_file_initial(&certificate_path, &certificate_der) {
                let _ = fs::remove_file(&private_key_path);
                return Err(error);
            }
            (private_key_der, certificate_der)
        };

        let local_fingerprint = fingerprint(&certificate_der);
        let trusted_fingerprints = load_trusted_fingerprints(&trusted_peers_path)?;
        if trusted_fingerprints.contains(&local_fingerprint) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "The local identity fingerprint must not appear in the trusted-peer store.",
            ));
        }

        Ok(Self {
            directory,
            private_key_path,
            certificate_path,
            trusted_peers_path,
            private_key_der,
            certificate_der,
            local_fingerprint,
            trusted_fingerprints: Arc::new(RwLock::new(trusted_fingerprints)),
        })
    }

    pub fn snapshot(&self) -> SecuritySnapshot {
        SecuritySnapshot {
            protocol: "TLSv1.3",
            local_fingerprint: self.local_fingerprint.clone(),
            trusted_fingerprints: self.trusted_fingerprints(),
        }
    }

    pub fn local_fingerprint(&self) -> &str {
        &self.local_fingerprint
    }

    pub fn certificate_der(&self) -> &[u8] {
        &self.certificate_der
    }

    /// Returns the in-memory PKCS#8 key for native TLS configuration.
    /// Callers must not log or serialize this value.
    pub fn private_key_der(&self) -> &[u8] {
        &self.private_key_der
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn private_key_path(&self) -> &Path {
        &self.private_key_path
    }

    pub fn certificate_path(&self) -> &Path {
        &self.certificate_path
    }

    /// Builds a TLS 1.3-only client config that presents this device's
    /// certificate and accepts only explicitly trusted pinned peers.
    pub fn client_tls_config(&self) -> Result<Arc<ClientConfig>, TlsError> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = Arc::new(PinnedPeerVerifier {
            trusted_fingerprints: Arc::clone(&self.trusted_fingerprints),
            provider: Arc::clone(&provider),
        });
        let builder = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?;

        let config = builder
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_auth_cert(
                vec![CertificateDer::from(self.certificate_der.clone())],
                self.tls_private_key(),
            )?;
        Ok(Arc::new(config))
    }

    /// Builds a TLS 1.3-only server config and requires a certificate from a
    /// peer whose SHA-256 fingerprint is explicitly trusted on this device.
    pub fn server_tls_config(&self) -> Result<Arc<ServerConfig>, TlsError> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = Arc::new(PinnedPeerVerifier {
            trusted_fingerprints: Arc::clone(&self.trusted_fingerprints),
            provider: Arc::clone(&provider),
        });
        let builder = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?;

        let config = builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![CertificateDer::from(self.certificate_der.clone())],
                self.tls_private_key(),
            )?;
        Ok(Arc::new(config))
    }

    fn tls_private_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.private_key_der.clone()))
    }

    pub fn trusted_fingerprints(&self) -> Vec<String> {
        self.trusted_fingerprints
            .read()
            .map(|fingerprints| fingerprints.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn is_trusted_fingerprint(&self, value: &str) -> bool {
        let Ok(fingerprint) = normalize_fingerprint(value) else {
            return false;
        };
        self.trusted_fingerprints
            .read()
            .map(|trusted| trusted.contains(&fingerprint))
            .unwrap_or(false)
    }

    pub fn trust_fingerprint(&mut self, value: &str) -> io::Result<SecuritySnapshot> {
        let fingerprint = normalize_fingerprint(value)
            .map_err(|message| io::Error::new(ErrorKind::InvalidInput, message))?;
        if fingerprint == self.local_fingerprint {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "A peer cannot trust its own identity fingerprint.",
            ));
        }

        let mut current = self
            .trusted_fingerprints
            .write()
            .map_err(|_| io::Error::other("Trusted fingerprint store lock is poisoned."))?;
        let mut updated = current.clone();
        if updated.insert(fingerprint) {
            persist_trusted_fingerprints(&self.trusted_peers_path, &updated)?;
            *current = updated;
        }
        drop(current);
        Ok(self.snapshot())
    }

    pub fn remove_trusted_fingerprint(&mut self, value: &str) -> io::Result<SecuritySnapshot> {
        let fingerprint = normalize_fingerprint(value)
            .map_err(|message| io::Error::new(ErrorKind::InvalidInput, message))?;

        let mut current = self
            .trusted_fingerprints
            .write()
            .map_err(|_| io::Error::other("Trusted fingerprint store lock is poisoned."))?;
        let mut updated = current.clone();
        if updated.remove(&fingerprint) {
            persist_trusted_fingerprints(&self.trusted_peers_path, &updated)?;
            *current = updated;
        }
        drop(current);
        Ok(self.snapshot())
    }
}

#[derive(Debug)]
struct PinnedPeerVerifier {
    trusted_fingerprints: Arc<RwLock<BTreeSet<String>>>,
    provider: Arc<CryptoProvider>,
}

impl PinnedPeerVerifier {
    fn verify_peer_chain(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
    ) -> Result<(), TlsError> {
        // Java's PinnedPeerTrustManager requires exactly one certificate and
        // does not build a public CA chain. Preserve that exact trust model.
        if !intermediates.is_empty() {
            return Err(TlsError::InvalidCertificate(CertificateError::BadEncoding));
        }

        let presented = fingerprint(end_entity.as_ref());
        let trusted = self
            .trusted_fingerprints
            .read()
            .map_err(|_| TlsError::General("Trusted fingerprint store lock is poisoned.".to_owned()))?;
        if !trusted.contains(&presented) {
            return Err(TlsError::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ));
        }

        validate_peer_certificate(end_entity.as_ref())
            .map_err(|_| TlsError::InvalidCertificate(CertificateError::BadEncoding))
    }

    fn verify_tls12(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl ServerCertVerifier for PinnedPeerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        self.verify_peer_chain(end_entity, intermediates)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.verify_tls12(message, certificate, signature)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.verify_tls13(message, certificate, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported_schemes()
    }
}

impl ClientCertVerifier for PinnedPeerVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        // An empty hint list tells the remote peer to send its configured
        // certificate; the pin check is performed after it is received.
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, TlsError> {
        self.verify_peer_chain(end_entity, intermediates)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.verify_tls12(message, certificate, signature)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.verify_tls13(message, certificate, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported_schemes()
    }
}

fn parse_and_validate_peer_certificate(certificate_der: &[u8]) -> io::Result<X509Certificate<'_>> {
    let (remaining, certificate) = X509Certificate::from_der(certificate_der).map_err(|error| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("The peer certificate is invalid: {error}"),
        )
    })?;
    if !remaining.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The peer certificate contains trailing data.",
        ));
    }
    if certificate.subject() != certificate.issuer() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The peer certificate is not self-issued.",
        ));
    }
    if !certificate.validity().is_valid() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The peer certificate is not currently valid.",
        ));
    }
    if certificate.verify_signature(None).is_err() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The peer certificate has an invalid self-signature.",
        ));
    }

    let basic_constraints = certificate
        .tbs_certificate
        .basic_constraints()
        .map_err(|error| {
            io::Error::new(
                ErrorKind::InvalidData,
                format!("The peer certificate basic constraints are invalid: {error}"),
            )
        })?;
    if basic_constraints.is_some_and(|extension| extension.value.ca) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "A peer identity certificate must not be a certificate authority.",
        ));
    }

    let key_usage = certificate.tbs_certificate.key_usage().map_err(|error| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("The peer certificate key usage is invalid: {error}"),
        )
    })?;
    if !key_usage.is_some_and(|extension| extension.value.digital_signature()) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The peer identity certificate must allow digital signatures.",
        ));
    }

    let extended_key_usage = certificate
        .tbs_certificate
        .extended_key_usage()
        .map_err(|error| {
            io::Error::new(
                ErrorKind::InvalidData,
                format!("The peer certificate extended key usage is invalid: {error}"),
            )
        })?;
    if !extended_key_usage
        .is_some_and(|extension| extension.value.client_auth && extension.value.server_auth)
    {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The peer identity certificate must support both TLS client and server authentication.",
        ));
    }

    match certificate.public_key().parsed().map_err(|error| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("The peer public key is invalid: {error}"),
        )
    })? {
        x509_parser::public_key::PublicKey::RSA(rsa) if rsa.key_size() == 3072 => {}
        _ => {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "The peer certificate must contain an RSA-3072 public key.",
            ));
        }
    }

    Ok(certificate)
}

fn validate_peer_certificate(certificate_der: &[u8]) -> io::Result<()> {
    parse_and_validate_peer_certificate(certificate_der).map(|_| ())
}

impl Drop for SecurityContext {
    fn drop(&mut self) {
        self.private_key_der.zeroize();
    }
}

fn generate_certificate(key_pair: &KeyPair) -> io::Result<Vec<u8>> {
    let now = OffsetDateTime::now_utc();
    let mut params = CertificateParams::default();
    params.not_before = now - Duration::minutes(5);
    params.not_after = now + Duration::days(3650);
    params.distinguished_name = RcgenDistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, "P2P File Sharing Peer");
    params.is_ca = IsCa::ExplicitNoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ClientAuth,
        ExtendedKeyUsagePurpose::ServerAuth,
    ];

    let certificate = params
        .self_signed(key_pair)
        .map_err(|error| io_error("Could not create a self-signed peer certificate", error))?;
    Ok(certificate.der().as_ref().to_vec())
}

fn validate_identity(private_key_der: &[u8], certificate_der: &[u8]) -> io::Result<()> {
    let key_pair = KeyPair::try_from(private_key_der)
        .map_err(|error| io_error("The saved peer private key is invalid", error))?;
    let certificate = parse_and_validate_peer_certificate(certificate_der)?;

    let private_public_key = key_pair.subject_public_key_info();
    if private_public_key.as_slice() != certificate.tbs_certificate.subject_pki.raw {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "The saved peer private key does not match its certificate.",
        ));
    }

    Ok(())
}

fn fingerprint(certificate_der: &[u8]) -> String {
    let digest = Sha256::digest(certificate_der);
    let mut formatted = String::with_capacity(95);
    for (index, byte) in digest.iter().enumerate() {
        if index > 0 {
            formatted.push(':');
        }
        use std::fmt::Write as _;
        let _ = write!(formatted, "{byte:02X}");
    }
    formatted
}

pub fn normalize_fingerprint(value: &str) -> Result<String, String> {
    let normalized = value
        .chars()
        .filter(|character| *character != ':' && *character != '-' && !character.is_whitespace())
        .collect::<String>()
        .to_ascii_uppercase();

    if normalized.len() != 64 || !normalized.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("Fingerprint must contain exactly 64 hexadecimal characters.".to_owned());
    }

    let mut formatted = String::with_capacity(95);
    for (index, pair) in normalized.as_bytes().chunks_exact(2).enumerate() {
        if index > 0 {
            formatted.push(':');
        }
        formatted.push(pair[0] as char);
        formatted.push(pair[1] as char);
    }
    Ok(formatted)
}

fn load_trusted_fingerprints(path: &Path) -> io::Result<BTreeSet<String>> {
    if !path_exists_without_following(path)? {
        return Ok(BTreeSet::new());
    }
    reject_symlink(path)?;

    let bytes = read_bounded(path, MAX_TRUST_STORE_BYTES)?;
    let content = String::from_utf8(bytes).map_err(|error| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("The trusted-peer store is not UTF-8: {error}"),
        )
    })?;
    let mut fingerprints = BTreeSet::new();

    for line in content.lines() {
        let value = line.trim();
        if value.is_empty() {
            continue;
        }
        let normalized = normalize_fingerprint(value)
            .map_err(|message| io::Error::new(ErrorKind::InvalidData, message))?;
        fingerprints.insert(normalized);
    }

    restrict_file_permissions(path)?;
    Ok(fingerprints)
}

fn persist_trusted_fingerprints(path: &Path, fingerprints: &BTreeSet<String>) -> io::Result<()> {
    let content = if fingerprints.is_empty() {
        String::new()
    } else {
        format!(
            "{}\n",
            fingerprints.iter().cloned().collect::<Vec<_>>().join("\n")
        )
    };
    persist_private_file(path, content.as_bytes())
}

fn path_exists_without_following(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn reject_symlink(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "Peer security file must not be a symbolic link: {}",
                path.display()
            ),
        ));
    }
    if !metadata.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "Peer security path is not a regular file: {}",
                path.display()
            ),
        ));
    }
    Ok(())
}

fn read_bounded(path: &Path, maximum: u64) -> io::Result<Vec<u8>> {
    reject_symlink(path)?;
    let metadata = fs::metadata(path)?;
    if metadata.len() > maximum {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "Peer security file exceeds its {} byte limit: {}",
                maximum,
                path.display()
            ),
        ));
    }
    fs::read(path)
}

fn persist_private_file(path: &Path, contents: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            ErrorKind::InvalidInput,
            "Peer security file has no parent directory.",
        )
    })?;
    fs::create_dir_all(parent)?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    restrict_open_file_permissions(temporary.as_file())?;
    temporary.write_all(contents)?;
    temporary.as_file().sync_all()?;
    temporary.persist(path).map_err(|error| error.error)?;
    restrict_file_permissions(path)
}

fn persist_private_file_initial(path: &Path, contents: &[u8]) -> io::Result<()> {
    if path_exists_without_following(path)? {
        return Err(io::Error::new(
            ErrorKind::AlreadyExists,
            format!("Peer security file already exists: {}", path.display()),
        ));
    }

    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            ErrorKind::InvalidInput,
            "Peer security file has no parent directory.",
        )
    })?;
    fs::create_dir_all(parent)?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    restrict_open_file_permissions(temporary.as_file())?;
    temporary.write_all(contents)?;
    temporary.as_file().sync_all()?;
    temporary
        .persist_noclobber(path)
        .map_err(|error| error.error)?;
    restrict_file_permissions(path)
}

fn io_error(context: &str, error: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("{context}: {error}"))
}

#[cfg(unix)]
fn restrict_directory_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn restrict_directory_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn restrict_file_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn restrict_file_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn restrict_open_file_permissions(file: &fs::File) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    file.set_permissions(fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn restrict_open_file_permissions(_file: &fs::File) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_security_context() -> (tempfile::TempDir, SecurityContext) {
        let directory = tempfile::tempdir().expect("temporary directory");
        let security = SecurityContext::open(directory.path()).expect("create peer identity");
        (directory, security)
    }

    #[test]
    fn creates_and_reloads_the_same_persistent_rsa_3072_identity() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let security = SecurityContext::open(directory.path()).expect("create peer identity");
        let fingerprint = security.local_fingerprint().to_owned();

        assert!(!security.certificate_der().is_empty());
        assert!(!security.private_key_der().is_empty());
        assert_eq!(security.snapshot().protocol, "TLSv1.3");
        assert_eq!(fingerprint.len(), 95);
        assert!(security.private_key_path().ends_with(IDENTITY_KEY_FILE));
        assert!(security.certificate_path().ends_with(IDENTITY_CERT_FILE));

        drop(security);
        let reloaded = SecurityContext::open(directory.path()).expect("reload peer identity");
        assert_eq!(reloaded.local_fingerprint(), fingerprint);
    }

    #[test]
    fn normalizes_persists_and_removes_trusted_fingerprints() {
        let (_directory, mut security) = temp_security_context();
        let other = "01-23-45-67-89-ab-cd-ef-01-23-45-67-89-ab-cd-ef-01-23-45-67-89-ab-cd-ef-01-23-45-67-89-ab-cd-ef";

        let snapshot = security.trust_fingerprint(other).expect("trust peer");
        assert_eq!(
            snapshot.trusted_fingerprints,
            vec![
                "01:23:45:67:89:AB:CD:EF:01:23:45:67:89:AB:CD:EF:01:23:45:67:89:AB:CD:EF:01:23:45:67:89:AB:CD:EF"
            ]
        );
        assert!(security.is_trusted_fingerprint(other));

        let duplicate = security.trust_fingerprint(other).expect("trust duplicate");
        assert_eq!(duplicate.trusted_fingerprints.len(), 1);

        let removed = security
            .remove_trusted_fingerprint(other)
            .expect("remove peer");
        assert!(removed.trusted_fingerprints.is_empty());
        assert!(!security.is_trusted_fingerprint(other));
    }

    #[test]
    fn rejects_trusting_the_local_identity_and_invalid_fingerprints() {
        let (_directory, mut security) = temp_security_context();
        let local = security.local_fingerprint().to_owned();
        assert!(security.trust_fingerprint(&local).is_err());
        assert!(security.trust_fingerprint("not-a-fingerprint").is_err());
        assert!(normalize_fingerprint("AA:BB").is_err());
    }

    #[test]
    fn refuses_to_replace_an_incomplete_identity() {
        let directory = tempfile::tempdir().expect("temporary directory");
        fs::write(directory.path().join(IDENTITY_KEY_FILE), b"partial")
            .expect("write incomplete identity");

        let error = match SecurityContext::open(directory.path()) {
            Ok(_) => panic!("incomplete identity must not be regenerated"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn refuses_identity_symlinks() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let external = directory.path().join("external.key");
        fs::write(&external, b"not a key").expect("write external key");
        let identity = directory.path().join(IDENTITY_KEY_FILE);
        #[cfg(unix)]
        std::os::unix::fs::symlink(&external, &identity).expect("create identity symlink");

        #[cfg(unix)]
        {
            let certificate = directory.path().join(IDENTITY_CERT_FILE);
            fs::write(certificate, b"dummy").expect("write cert placeholder");
            assert!(SecurityContext::open(directory.path()).is_err());
        }
    }
    #[test]
    fn pinned_verifier_accepts_only_the_exact_trusted_certificate() {
        let (_local_directory, local) = temp_security_context();
        let (_trusted_directory, trusted_peer) = temp_security_context();
        let (_untrusted_directory, untrusted_peer) = temp_security_context();

        let pins = [trusted_peer.local_fingerprint().to_owned()]
            .into_iter()
            .collect::<BTreeSet<_>>();
        let verifier = PinnedPeerVerifier {
            trusted_fingerprints: Arc::new(RwLock::new(pins)),
            provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        };

        let trusted_certificate = CertificateDer::from(trusted_peer.certificate_der().to_vec());
        let untrusted_certificate = CertificateDer::from(untrusted_peer.certificate_der().to_vec());

        assert!(
            verifier
                .verify_peer_chain(&trusted_certificate, &[])
                .is_ok()
        );
        assert!(
            verifier
                .verify_peer_chain(&untrusted_certificate, &[])
                .is_err()
        );
        assert!(
            verifier
                .verify_peer_chain(
                    &trusted_certificate,
                    std::slice::from_ref(&trusted_certificate),
                )
                .is_err()
        );

        // The local identity is never implicitly added to its own peer pin set.
        assert!(!local.is_trusted_fingerprint(local.local_fingerprint()));
    }

    #[test]
    fn builds_tls13_client_and_server_configs_after_bilateral_trust() {
        let (_local_directory, mut local) = temp_security_context();
        let (_remote_directory, mut remote) = temp_security_context();

        local
            .trust_fingerprint(remote.local_fingerprint())
            .expect("trust remote identity");
        remote
            .trust_fingerprint(local.local_fingerprint())
            .expect("trust local identity");

        assert!(local.client_tls_config().is_ok());
        assert!(local.server_tls_config().is_ok());
        assert!(remote.client_tls_config().is_ok());
        assert!(remote.server_tls_config().is_ok());
    }

    #[tokio::test]
    async fn tls13_mutual_authentication_succeeds_with_bilateral_fingerprint_pins() {
        use tokio::io::duplex;
        use tokio_rustls::{TlsAcceptor, TlsConnector};

        let (_client_directory, mut client_identity) = temp_security_context();
        let (_server_directory, mut server_identity) = temp_security_context();

        client_identity
            .trust_fingerprint(server_identity.local_fingerprint())
            .expect("client trusts server identity");
        server_identity
            .trust_fingerprint(client_identity.local_fingerprint())
            .expect("server trusts client identity");

        let client_config = client_identity
            .client_tls_config()
            .expect("client TLS config");
        let server_config = server_identity
            .server_tls_config()
            .expect("server TLS config");
        let (client_io, server_io) = duplex(128 * 1024);

        let server_task =
            tokio::spawn(async move { TlsAcceptor::from(server_config).accept(server_io).await });
        let server_name = ServerName::try_from("p2p-peer".to_owned()).expect("valid server name");
        let client_stream = TlsConnector::from(client_config)
            .connect(server_name, client_io)
            .await
            .expect("TLS client handshake");

        let server_stream = server_task
            .await
            .expect("server task")
            .expect("TLS server handshake");
        assert_eq!(
            client_stream.get_ref().1.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );
        assert_eq!(
            server_stream.get_ref().1.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );
    }

    #[tokio::test]
    async fn tls13_mutual_authentication_fails_without_remote_pin() {
        use tokio::io::duplex;
        use tokio_rustls::{TlsAcceptor, TlsConnector};

        let (_client_directory, mut client_identity) = temp_security_context();
        let (_server_directory, server_identity) = temp_security_context();

        // The client trusts the server, but the server has not trusted the client.
        client_identity
            .trust_fingerprint(server_identity.local_fingerprint())
            .expect("client trusts server identity");

        let client_config = client_identity
            .client_tls_config()
            .expect("client TLS config");
        let server_config = server_identity
            .server_tls_config()
            .expect("server TLS config");
        let (client_io, server_io) = duplex(128 * 1024);

        let server_task =
            tokio::spawn(async move { TlsAcceptor::from(server_config).accept(server_io).await });
        let server_name = ServerName::try_from("p2p-peer".to_owned()).expect("valid server name");
        let client_result = TlsConnector::from(client_config)
            .connect(server_name, client_io)
            .await;
        let server_result = server_task.await.expect("server task");

        assert!(
            client_result.is_err() || server_result.is_err(),
            "mutual TLS must fail if the server does not trust the client's fingerprint"
        );
    }
}
