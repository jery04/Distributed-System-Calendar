"""Tests for project CA certificates and mutual TLS between replicas."""

import http.client
import json
import os
import re
import socket
import ssl
import stat
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import yaml
from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ec

from server.native.auth import INTERNAL_TOKEN_HEADER
from server.native.config import load_cluster_config
from server.native.tls import (
    ca_key_path,
    create_client_ssl_context,
    create_server_ssl_context,
    generate_certificates,
    generate_replica_certificate,
)
from server.native.transport import NativeTransport
from server.ray_app.consensus.codec import decode, encode
from server.ray_app.consensus.messages import PreVote, PreVoteResponse
from server.ray_app.consensus.transport import TransportError

REPO_ROOT = Path(__file__).resolve().parents[2]
INTERNAL_TOKEN = "mtls-test-internal-token-at-least-32-chars"


def free_port() -> int:
    """Return an available localhost TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def cluster_payload(
    tmp_path: Path,
    *,
    profile: str = "local",
    n0_advertise: str = "https://127.0.0.1:8090",
    n0_bind_port: int = 8090,
) -> dict:
    """Build a valid cluster config with TLS paths rooted at tmp_path."""
    replicas = []
    for index in range(5):
        port = n0_bind_port if index == 0 else 8090 + index
        advertise = (
            n0_advertise
            if index == 0
            else f"https://127.0.0.1:{8090 + index}"
        )
        replicas.append(
            {
                "id": f"n{index}",
                "host": "localhost",
                "bind": f"127.0.0.1:{port}",
                "advertise_url": advertise,
                "data_dir": str(tmp_path / "data" / f"n{index}"),
                "tls_cert_file": str(tmp_path / "certs" / f"n{index}.crt"),
                "tls_key_file": str(tmp_path / "certs" / f"n{index}.key"),
            }
        )
    return {
        "profile": profile,
        "internal_token_file": str(tmp_path / "secrets" / "internal-token"),
        "api_tokens_file": str(tmp_path / "secrets" / "api-tokens.json"),
        "auth_secret_file": str(tmp_path / "secrets" / "auth-secret"),
        "tls_ca_file": str(tmp_path / "certs" / "ca.crt"),
        "replicas": replicas,
        "apis": [
            {
                "id": f"api-{index}",
                "host": "localhost",
                "bind": f"127.0.0.1:{8080 + index}",
                "advertise_url": f"http://127.0.0.1:{8080 + index}",
            }
            for index in range(1, 4)
        ],
    }


def write_cluster(tmp_path: Path, payload: dict) -> Path:
    """Write cluster.yaml and return its path."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    path = tmp_path / "cluster.yaml"
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return path


def test_sdcalctl_gen_certs_writes_files_without_logging_keys(tmp_path):
    """Verify the CLI generates certificate material without key contents."""
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    cluster = load_cluster_config(path)
    command = [
        sys.executable,
        "-m",
        "server.cmd.sdcalctl",
        "gen-certs",
        "--config",
        str(path),
    ]

    result = subprocess.run(
        command,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "PRIVATE KEY" not in result.stdout + result.stderr
    assert not re.search(r"BEGIN .*PRIVATE", result.stdout + result.stderr)
    assert cluster.tls_ca_file.exists()
    assert ca_key_path(cluster.tls_ca_file).exists()
    for replica in cluster.replicas.values():
        assert replica.tls_cert_file.exists()
        assert replica.tls_key_file.exists()
        assert stat.S_IMODE(replica.tls_key_file.stat().st_mode) & 0o077 == 0
    assert str(cluster.tls_ca_file) in result.stdout

    again = subprocess.run(
        command, cwd=REPO_ROOT, capture_output=True, text=True, check=False
    )
    assert again.returncode != 0
    forced = subprocess.run(
        [*command, "--force"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert forced.returncode == 0, forced.stderr


def test_generate_certificates_creates_ca_and_replicas_with_san_and_modes(
    tmp_path,
):
    """Verify one project CA and a restricted-key cert per replica."""
    payload = cluster_payload(tmp_path)
    payload["replicas"][0]["advertise_url"] = "https://calendar.example:8443"
    cluster = load_cluster_config(write_cluster(tmp_path, payload))

    bundle = generate_certificates(cluster)

    assert bundle.ca_cert_file == cluster.tls_ca_file
    assert bundle.ca_key_file == ca_key_path(cluster.tls_ca_file)
    assert bundle.ca_cert_file.exists()
    assert bundle.ca_key_file.exists()
    ca_cert = x509.load_pem_x509_certificate(bundle.ca_cert_file.read_bytes())
    constraints = ca_cert.extensions.get_extension_for_class(
        x509.BasicConstraints
    ).value
    assert constraints.ca is True
    for replica_id, replica in cluster.replicas.items():
        cert_path, key_path = bundle.replica_certificates[replica_id]
        assert cert_path == replica.tls_cert_file
        assert key_path == replica.tls_key_file
        cert = x509.load_pem_x509_certificate(cert_path.read_bytes())
        san = cert.extensions.get_extension_for_class(
            x509.SubjectAlternativeName
        ).value
        if replica_id == "n0":
            assert san.get_values_for_type(x509.DNSName) == [
                "calendar.example"
            ]
        else:
            assert san.get_values_for_type(x509.IPAddress) == [
                __import__("ipaddress").ip_address("127.0.0.1")
            ]
        usages = cert.extensions.get_extension_for_class(
            x509.ExtendedKeyUsage
        ).value
        assert x509.oid.ExtendedKeyUsageOID.SERVER_AUTH in usages
        assert x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH in usages
        assert cert.issuer == ca_cert.subject
        mode = stat.S_IMODE(key_path.stat().st_mode)
        assert mode & 0o077 == 0, oct(mode)
        assert b"PRIVATE KEY" in key_path.read_bytes()
    assert stat.S_IMODE(bundle.ca_key_file.stat().st_mode) & 0o077 == 0

    with pytest.raises(FileExistsError):
        generate_certificates(cluster)


class MTLSHTTPServer(ThreadingHTTPServer):
    """Threaded HTTPS test server that tolerates rejected handshakes."""

    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        """Keep expected failed TLS handshakes out of test output."""
        del request, client_address


class MTLSPeer:
    """Minimal mTLS peer returning encoded Raft replies on /message."""

    def __init__(self, server_context: ssl.SSLContext):
        """Start a local HTTPS server requiring a client certificate."""
        owner = self
        self.headers = []
        self.requests = 0
        self.lock = threading.Lock()

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                """Silence request logging."""

            def do_POST(self):
                """Decode the request, record token, and answer PreVote."""
                length = int(self.headers.get("content-length", "0"))
                body = self.rfile.read(length)
                with owner.lock:
                    owner.requests += 1
                    owner.headers.append(dict(self.headers.items()))
                decode(body)
                payload = encode(PreVoteResponse(0, True))
                self.send_response(200)
                self.send_header("content-type", "application/octet-stream")
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.server = MTLSHTTPServer(("127.0.0.1", 0), Handler)
        self.server.socket = server_context.wrap_socket(
            self.server.socket, server_side=True
        )
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self.thread.start()
        _, self.port = self.server.server_address[:2]
        self.url = f"https://127.0.0.1:{self.port}"

    def close(self):
        """Stop the HTTPS server."""
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


def certificate_paths(cluster, replica_id):
    """Return CA, cert and key paths for one replica."""
    spec = cluster.replicas[replica_id]
    return cluster.tls_ca_file, spec.tls_cert_file, spec.tls_key_file


def test_mtls_transport_accepts_valid_ca_and_keeps_token_header(tmp_path):
    """Verify a valid CA and client cert complete a Raft RPC with token."""
    cluster = load_cluster_config(write_cluster(tmp_path, cluster_payload(tmp_path)))
    generate_certificates(cluster)
    ca, cert, key = certificate_paths(cluster, "n0")
    server_ctx = create_server_ssl_context(ca, cert, key)
    peer = MTLSPeer(server_ctx)
    try:
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=2.0,
            internal_token=INTERNAL_TOKEN,
            ca_file=ca,
            cert_file=cert,
            key_file=key,
        )
        reply = transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert reply == PreVoteResponse(0, True)
        assert peer.requests == 1
        headers = {key.lower(): value for key, value in peer.headers[0].items()}
        assert headers[INTERNAL_TOKEN_HEADER.lower()] == INTERNAL_TOKEN
    finally:
        peer.close()


def test_mtls_rejects_missing_client_certificate(tmp_path):
    """Verify the replica-side TLS policy requires a client certificate."""
    cluster = load_cluster_config(write_cluster(tmp_path, cluster_payload(tmp_path)))
    generate_certificates(cluster)
    ca, cert, key = certificate_paths(cluster, "n0")
    peer = MTLSPeer(create_server_ssl_context(ca, cert, key))
    try:
        client_ctx = create_client_ssl_context(ca)
        transport = NativeTransport(
            {"n1": peer.url}, timeout=2.0, ssl_context=client_ctx
        )
        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert peer.requests == 0
    finally:
        peer.close()


def test_mtls_rejects_unknown_ca(tmp_path):
    """Verify a replica certificate from another project CA is rejected."""
    cluster_a = load_cluster_config(
        write_cluster(tmp_path / "a", cluster_payload(tmp_path / "a"))
    )
    cluster_b = load_cluster_config(
        write_cluster(tmp_path / "b", cluster_payload(tmp_path / "b"))
    )
    generate_certificates(cluster_a)
    generate_certificates(cluster_b)
    ca_b, cert_b, key_b = certificate_paths(cluster_b, "n0")
    ca_a, cert_a, key_a = certificate_paths(cluster_a, "n0")
    peer = MTLSPeer(create_server_ssl_context(ca_b, cert_b, key_b))
    try:
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=2.0,
            ca_file=ca_a,
            cert_file=cert_a,
            key_file=key_a,
        )
        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
    finally:
        peer.close()


def test_mtls_rejects_expired_client_certificate(tmp_path):
    """Verify the server rejects an expired client certificate."""
    cluster = load_cluster_config(write_cluster(tmp_path, cluster_payload(tmp_path)))
    generate_certificates(cluster)
    ca, cert_n1, key_n1 = certificate_paths(cluster, "n1")
    _, cert_n0, key_n0 = certificate_paths(cluster, "n0")
    generate_replica_certificate(
        cluster, "n0", overwrite=True, validity_days=-1
    )
    peer = MTLSPeer(create_server_ssl_context(ca, cert_n1, key_n1))
    try:
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=2.0,
            ca_file=ca,
            cert_file=cert_n0,
            key_file=key_n0,
        )
        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert peer.requests == 0
    finally:
        peer.close()


def test_mtls_rejects_certificate_san_mismatch(tmp_path):
    """Verify the transport rejects a server cert for another hostname."""
    payload = cluster_payload(
        tmp_path,
        n0_advertise="https://calendar.example:8443",
    )
    cluster = load_cluster_config(write_cluster(tmp_path, payload))
    generate_certificates(cluster)
    ca, cert, key = certificate_paths(cluster, "n0")
    peer = MTLSPeer(create_server_ssl_context(ca, cert, key))
    try:
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=2.0,
            ca_file=ca,
            cert_file=cert,
            key_file=key,
        )
        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert peer.requests == 0
    finally:
        peer.close()


def _wait_health_mtls(process, port, client_ctx, timeout=20.0):
    """Wait for a replica's HTTPS health endpoint using a client cert."""
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            output = process.stdout.read() if process.stdout else ""
            pytest.fail(
                f"replica exited early with {process.returncode}: {output}"
            )
        try:
            connection = http.client.HTTPSConnection(
                "127.0.0.1", port, timeout=0.5, context=client_ctx
            )
            connection.request("GET", "/health")
            response = connection.getresponse()
            body = response.read()
            connection.close()
            if response.status == 200:
                return json.loads(body.decode("utf-8"))
        except (OSError, ssl.SSLError, http.client.HTTPException) as exc:
            last_error = exc
        time.sleep(0.05)
    pytest.fail(f"replica HTTPS health did not answer: {last_error}")


@pytest.mark.integration
def test_replica_process_requires_mtls_when_started_from_cluster_config(
    tmp_path,
):
    """Verify the real replica server enforces client certificates."""
    port = free_port()
    payload = cluster_payload(
        tmp_path,
        n0_advertise=f"https://127.0.0.1:{port}",
        n0_bind_port=port,
    )
    path = write_cluster(tmp_path, payload)
    cluster = load_cluster_config(path)
    generate_certificates(cluster)
    token_file = cluster.internal_token_file
    token_file.parent.mkdir(parents=True, exist_ok=True)
    token_file.write_text(INTERNAL_TOKEN + "\n", encoding="utf-8")
    ca, cert, key = certificate_paths(cluster, "n0")
    client_ctx = create_client_ssl_context(ca, cert, key)
    environment = os.environ.copy()
    environment.pop("SDCAL_INTERNAL_TOKEN", None)
    environment["PYTHONUNBUFFERED"] = "1"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "server.cmd.sdcal_replica",
            "--config",
            str(path),
            "--id",
            "n0",
        ],
        cwd=REPO_ROOT,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        health = _wait_health_mtls(process, port, client_ctx)
        assert health == {"status": "ok", "replica_id": "n0"}

        no_cert_ctx = create_client_ssl_context(ca)
        with pytest.raises((OSError, ssl.SSLError)):
            connection = http.client.HTTPSConnection(
                "127.0.0.1", port, timeout=1.0, context=no_cert_ctx
            )
            connection.request("GET", "/health")
            connection.getresponse()
            connection.close()
    finally:
        process.terminate()
        try:
            output, _ = process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            output, _ = process.communicate(timeout=5)

    assert "PRIVATE KEY" not in output
    assert "Traceback" not in output
