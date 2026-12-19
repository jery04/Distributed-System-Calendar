"""Project CA, per-replica certificates and mutual TLS SSL contexts."""

import ipaddress
import os
import ssl
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Dict, Mapping, Optional, Tuple

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from .config import ClusterConfig, ReplicaSpec


@dataclass(frozen=True)
class CertificateBundle:
    """Paths written by the certificate generator."""

    ca_cert_file: Path
    ca_key_file: Path
    replica_certificates: Mapping[str, Tuple[Path, Path]]
    api_certificates: Mapping[str, Tuple[Path, Path]]


def ca_key_path(ca_cert_file: Path) -> Path:
    """Return the CA private key path derived beside ``ca.crt``."""
    path = Path(ca_cert_file)
    return path.with_suffix(".key")


def generate_certificates(
    cluster: ClusterConfig,
    *,
    overwrite: bool = False,
    ca_validity_days: int = 3650,
    replica_validity_days: int = 365,
    now: Optional[datetime] = None,
) -> CertificateBundle:
    """Create the project CA and one certificate per replica and API."""
    if ca_validity_days <= 0:
        raise ValueError("raft: CA validity must be positive")
    moment = _utc_now(now)
    ca_key_file = ca_key_path(cluster.tls_ca_file)
    api_entries = [
        (api.id, api.advertise_url, api.tls_cert_file, api.tls_key_file)
        for api in cluster.apis.values()
        if api.tls_cert_file is not None and api.tls_key_file is not None
    ]
    outputs = [cluster.tls_ca_file, ca_key_file]
    for replica in cluster.replicas.values():
        outputs.extend([replica.tls_cert_file, replica.tls_key_file])
    for _, _, cert_file, key_file in api_entries:
        outputs.extend([cert_file, key_file])
    _preflight(outputs, overwrite)

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_subject = x509.Name(
        [
            x509.NameAttribute(
                NameOID.ORGANIZATION_NAME, "SD Calendario"
            ),
            x509.NameAttribute(
                NameOID.COMMON_NAME, "SD Calendario Project CA"
            ),
        ]
    )
    ca_certificate = (
        x509.CertificateBuilder()
        .subject_name(ca_subject)
        .issuer_name(ca_subject)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(moment - timedelta(minutes=5))
        .not_valid_after(moment + timedelta(days=ca_validity_days))
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=0), critical=True
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    _write_private_key(ca_key_file, ca_key, overwrite)
    _write_certificate(cluster.tls_ca_file, ca_certificate, overwrite)

    replica_certificates: Dict[str, Tuple[Path, Path]] = {}
    for replica_id, replica in cluster.replicas.items():
        cert_path, key_path = _issue_leaf(
            node_id=replica_id,
            advertise_url=replica.advertise_url,
            cert_file=replica.tls_cert_file,
            key_file=replica.tls_key_file,
            ca_key=ca_key,
            ca_certificate=ca_certificate,
            now=moment,
            validity_days=replica_validity_days,
            overwrite=overwrite,
        )
        replica_certificates[replica_id] = (cert_path, key_path)

    api_certificates: Dict[str, Tuple[Path, Path]] = {}
    for api_id, advertise_url, cert_file, key_file in api_entries:
        cert_path, key_path = _issue_leaf(
            node_id=api_id,
            advertise_url=advertise_url,
            cert_file=cert_file,
            key_file=key_file,
            ca_key=ca_key,
            ca_certificate=ca_certificate,
            now=moment,
            validity_days=replica_validity_days,
            overwrite=overwrite,
        )
        api_certificates[api_id] = (cert_path, key_path)

    return CertificateBundle(
        ca_cert_file=cluster.tls_ca_file,
        ca_key_file=ca_key_file,
        replica_certificates=MappingProxyType(replica_certificates),
        api_certificates=MappingProxyType(api_certificates),
    )


def generate_replica_certificate(
    cluster: ClusterConfig,
    replica_id: str,
    *,
    overwrite: bool = False,
    validity_days: int = 365,
    now: Optional[datetime] = None,
) -> Tuple[Path, Path]:
    """Reissue one replica certificate signed by the existing project CA."""
    try:
        replica: ReplicaSpec = cluster.replicas[replica_id]
    except KeyError as exc:
        raise ValueError(
            f"raft: unknown replica {replica_id!r} in cluster config"
        ) from exc
    key_path = ca_key_path(cluster.tls_ca_file)
    try:
        ca_certificate = x509.load_pem_x509_certificate(
            cluster.tls_ca_file.read_bytes()
        )
        ca_key = serialization.load_pem_private_key(
            key_path.read_bytes(), password=None
        )
    except OSError as exc:
        raise ValueError(
            f"raft: project CA is missing or unreadable: {exc}"
        ) from exc
    return _issue_leaf(
        node_id=replica_id,
        advertise_url=replica.advertise_url,
        cert_file=replica.tls_cert_file,
        key_file=replica.tls_key_file,
        ca_key=ca_key,
        ca_certificate=ca_certificate,
        now=_utc_now(now),
        validity_days=validity_days,
        overwrite=overwrite,
    )


def create_server_ssl_context(
    ca_file: Any, cert_file: Any, key_file: Any
) -> ssl.SSLContext:
    """Create a server context that requires a project-signed client cert."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.verify_mode = ssl.CERT_REQUIRED
    context.check_hostname = False
    context.load_verify_locations(cafile=str(ca_file))
    context.load_cert_chain(
        certfile=str(cert_file), keyfile=str(key_file)
    )
    return context


def create_client_ssl_context(
    ca_file: Any,
    cert_file: Any = None,
    key_file: Any = None,
) -> ssl.SSLContext:
    """Create a client context verifying the peer and presenting a client cert."""
    if (cert_file is None) != (key_file is None):
        raise ValueError(
            "raft: TLS client certificate and key must be configured together"
        )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.verify_mode = ssl.CERT_REQUIRED
    context.check_hostname = True
    context.load_verify_locations(cafile=str(ca_file))
    if cert_file is not None:
        context.load_cert_chain(
            certfile=str(cert_file), keyfile=str(key_file)
        )
    return context


def _issue_leaf(
    *,
    node_id: str,
    advertise_url: str,
    cert_file: Path,
    key_file: Path,
    ca_key: Any,
    ca_certificate: x509.Certificate,
    now: datetime,
    validity_days: int,
    overwrite: bool,
) -> Tuple[Path, Path]:
    """Issue and write one server+client leaf certificate."""
    _preflight([cert_file, key_file], overwrite)
    key = ec.generate_private_key(ec.SECP256R1())
    parsed = urllib.parse.urlsplit(advertise_url)
    host = parsed.hostname
    if not host:
        raise ValueError(
            f"raft: replica {node_id} advertise_url has no hostname"
        )
    try:
        san_name: Any = x509.IPAddress(ipaddress.ip_address(host))
    except ValueError:
        san_name = x509.DNSName(host)
    if validity_days <= 0:
        not_before = now - timedelta(days=2)
        not_after = now + timedelta(days=validity_days)
    else:
        not_before = now - timedelta(minutes=5)
        not_after = now + timedelta(days=validity_days)
    subject = x509.Name(
        [
            x509.NameAttribute(
                NameOID.ORGANIZATION_NAME, "SD Calendario"
            ),
            x509.NameAttribute(
                NameOID.COMMON_NAME, f"sdcal-{node_id}"
            ),
        ]
    )
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_certificate.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before)
        .not_valid_after(not_after)
        .add_extension(
            x509.BasicConstraints(ca=False, path_length=None), critical=True
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage(
                [
                    ExtendedKeyUsageOID.SERVER_AUTH,
                    ExtendedKeyUsageOID.CLIENT_AUTH,
                ]
            ),
            critical=False,
        )
        .add_extension(
            x509.SubjectAlternativeName([san_name]), critical=False
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(key.public_key()),
            critical=False,
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(
                ca_certificate.public_key()
            ),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    _write_private_key(key_file, key, overwrite)
    _write_certificate(cert_file, certificate, overwrite)
    return cert_file, key_file


def _utc_now(value: Optional[datetime]) -> datetime:
    """Return an aware UTC timestamp for certificate validity windows."""
    moment = datetime.now(timezone.utc) if value is None else value
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _preflight(paths: list, overwrite: bool) -> None:
    """Refuse to overwrite existing certificate material by default."""
    if overwrite:
        return
    for path in paths:
        if Path(path).exists():
            raise FileExistsError(
                f"certificate file already exists: {path}"
            )


def _write_private_key(
    path: Path, key: Any, overwrite: bool
) -> None:
    """Write a PKCS#8 private key with owner-only permissions."""
    _preflight([path], overwrite)
    encoded = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    _write_bytes(path, encoded, 0o600)


def _write_certificate(
    path: Path, certificate: x509.Certificate, overwrite: bool
) -> None:
    """Write a PEM certificate readable by the service owner."""
    _preflight([path], overwrite)
    encoded = certificate.public_bytes(serialization.Encoding.PEM)
    _write_bytes(path, encoded, 0o644)


def _write_bytes(path: Path, data: bytes, mode: int) -> None:
    """Create or replace a file, enforcing permissions even when replacing."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(
        str(path), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, mode
    )
    try:
        fchmod = getattr(os, "fchmod", None)
        if fchmod is not None:
            fchmod(descriptor, mode)
        else:  # pragma: no cover - exercised by unit tests and Windows
            os.chmod(str(path), mode)
        view = memoryview(data)
        while view:
            written = os.write(descriptor, view)
            view = view[written:]
    finally:
        os.close(descriptor)
