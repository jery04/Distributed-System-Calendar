"""Tests for project CA certificates and mutual TLS between replicas."""

import http.client  # Imports http.client for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import re  # Imports re for implementation support
import socket  # Imports socket for implementation support
import ssl  # Imports ssl for implementation support
import stat  # Imports stat for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # Imports BaseHTTPRequestHandler, ThreadingHTTPServer from http.server for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support

import pytest  # Imports pytest for implementation support
import yaml  # Imports yaml for implementation support
from cryptography import x509  # Imports x509 from cryptography for implementation support
from cryptography.hazmat.primitives.asymmetric import ec  # Imports ec from cryptography.hazmat.primitives.asymmetric for implementation support

from server.native.auth import INTERNAL_TOKEN_HEADER  # Imports INTERNAL_TOKEN_HEADER from server.native.auth for implementation support
from server.native.config import load_cluster_config  # Imports load_cluster_config from server.native.config for implementation support
from server.native.tls import (  # Imports ca_key_path, create_client_ssl_context, create_server_ssl_context, generate_certificates, generate_replica_certificate from server.native.tls for implementation support
    ca_key_path,
    create_client_ssl_context,
    create_server_ssl_context,
    generate_certificates,
    generate_replica_certificate,
)
from server.native.transport import NativeTransport  # Imports NativeTransport from server.native.transport for implementation support
from server.ray_app.consensus.codec import decode, encode  # Imports decode, encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import PreVote, PreVoteResponse  # Imports PreVote, PreVoteResponse from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]
INTERNAL_TOKEN = "mtls-test-internal-token-at-least-32-chars"


def free_port() -> int:
    """Return an available localhost TCP port."""
    # 0. Use resources within a scoped context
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
    # 0. Update or initialize state
    replicas = []
    # 1. Iterate through the items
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
    # 2. Return the prepared result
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
    # 0. Execute the operation
    tmp_path.mkdir(parents=True, exist_ok=True)
    # 1. Update or initialize state
    path = tmp_path / "cluster.yaml"
    # 2. Execute the operation
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    # 3. Return the prepared result
    return path


def test_sdcalctl_gen_certs_writes_files_without_logging_keys(tmp_path):
    """Verify the CLI generates certificate material without key contents."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 1. Update or initialize state
    cluster = load_cluster_config(path)
    # 2. Update or initialize state
    command = [
        sys.executable,
        "-m",
        "server.cmd.sdcalctl",
        "gen-certs",
        "--config",
        str(path),
    ]

    # 3. Update or initialize state
    result = subprocess.run(
        command,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    # 4. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 5. Validate the expected condition
    assert "PRIVATE KEY" not in result.stdout + result.stderr
    # 6. Validate the expected condition
    assert not re.search(r"BEGIN .*PRIVATE", result.stdout + result.stderr)
    # 7. Validate the expected condition
    assert cluster.tls_ca_file.exists()
    # 8. Validate the expected condition
    assert ca_key_path(cluster.tls_ca_file).exists()
    # 9. Iterate through the items
    for replica in cluster.replicas.values():
        assert replica.tls_cert_file.exists()
        assert replica.tls_key_file.exists()
        assert stat.S_IMODE(replica.tls_key_file.stat().st_mode) & 0o077 == 0
    # 10. Validate the expected condition
    assert str(cluster.tls_ca_file) in result.stdout

    # 11. Update or initialize state
    again = subprocess.run(
        command, cwd=REPO_ROOT, capture_output=True, text=True, check=False
    )
    # 12. Validate the expected condition
    assert again.returncode != 0
    # 13. Update or initialize state
    forced = subprocess.run(
        [*command, "--force"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    # 14. Validate the expected condition
    assert forced.returncode == 0, forced.stderr


def test_generate_certificates_creates_ca_and_replicas_with_san_and_modes(
    tmp_path,
):
    """Verify one project CA and a restricted-key cert per replica."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Update or initialize state
    payload["replicas"][0]["advertise_url"] = "https://calendar.example:8443"
    # 2. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path, payload))

    # 3. Update or initialize state
    bundle = generate_certificates(cluster)

    # 4. Validate the expected condition
    assert bundle.ca_cert_file == cluster.tls_ca_file
    # 5. Validate the expected condition
    assert bundle.ca_key_file == ca_key_path(cluster.tls_ca_file)
    # 6. Validate the expected condition
    assert bundle.ca_cert_file.exists()
    # 7. Validate the expected condition
    assert bundle.ca_key_file.exists()
    # 8. Update or initialize state
    ca_cert = x509.load_pem_x509_certificate(bundle.ca_cert_file.read_bytes())
    # 9. Update or initialize state
    constraints = ca_cert.extensions.get_extension_for_class(
        x509.BasicConstraints
    ).value
    # 10. Validate the expected condition
    assert constraints.ca is True
    # 11. Iterate through the items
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
    # 12. Validate the expected condition
    assert stat.S_IMODE(bundle.ca_key_file.stat().st_mode) & 0o077 == 0

    # 13. Use resources within a scoped context
    with pytest.raises(FileExistsError):
        generate_certificates(cluster)


class MTLSHTTPServer(ThreadingHTTPServer):
    """Threaded HTTPS test server that tolerates rejected handshakes."""

    # 0. Update or initialize state
    daemon_threads = True
    # 1. Update or initialize state
    allow_reuse_address = True

    # 2. Define a supporting implementation
    def handle_error(self, request, client_address):
        """Keep expected failed TLS handshakes out of test output."""
        # 0. Remove state that is no longer needed
        del request, client_address


class MTLSPeer:
    """Minimal mTLS peer returning encoded Raft replies on /message."""

    # 0. Define a supporting implementation
    def __init__(self, server_context: ssl.SSLContext):
        """Start a local HTTPS server requiring a client certificate."""
        # 0. Update or initialize state
        owner = self
        # 1. Update or initialize state
        self.headers = []
        # 2. Update or initialize state
        self.requests = 0
        # 3. Update or initialize state
        self.lock = threading.Lock()

        # 4. Define a supporting data or behavior type
        class Handler(BaseHTTPRequestHandler):
            """Describe what Handler class does.
            """
            # 0. Update or initialize state
            protocol_version = "HTTP/1.1"

            # 1. Define a supporting implementation
            def log_message(self, *args):
                """Silence request logging."""

            # 2. Define a supporting implementation
            def do_POST(self):
                """Decode the request, record token, and answer PreVote."""
                # 0. Update or initialize state
                length = int(self.headers.get("content-length", "0"))
                # 1. Update or initialize state
                body = self.rfile.read(length)
                # 2. Use resources within a scoped context
                with owner.lock:
                    owner.requests += 1
                    owner.headers.append(dict(self.headers.items()))
                # 3. Execute the operation
                decode(body)
                # 4. Update or initialize state
                payload = encode(PreVoteResponse(0, True))
                # 5. Execute the operation
                self.send_response(200)
                # 6. Execute the operation
                self.send_header("content-type", "application/octet-stream")
                # 7. Execute the operation
                self.send_header("content-length", str(len(payload)))
                # 8. Execute the operation
                self.end_headers()
                # 9. Execute the operation
                self.wfile.write(payload)

        # 5. Update or initialize state
        self.server = MTLSHTTPServer(("127.0.0.1", 0), Handler)
        # 6. Update or initialize state
        self.server.socket = server_context.wrap_socket(
            self.server.socket, server_side=True
        )
        # 7. Update or initialize state
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        # 8. Execute the operation
        self.thread.start()
        # 9. Update or initialize state
        _, self.port = self.server.server_address[:2]
        # 10. Update or initialize state
        self.url = f"https://127.0.0.1:{self.port}"

    # 1. Define a supporting implementation
    def close(self):
        """Stop the HTTPS server."""
        # 0. Execute the operation
        self.server.shutdown()
        # 1. Execute the operation
        self.server.server_close()
        # 2. Execute the operation
        self.thread.join(timeout=3)


def certificate_paths(cluster, replica_id):
    """Return CA, cert and key paths for one replica."""
    # 0. Update or initialize state
    spec = cluster.replicas[replica_id]
    # 1. Return the prepared result
    return cluster.tls_ca_file, spec.tls_cert_file, spec.tls_key_file


def test_mtls_transport_accepts_valid_ca_and_keeps_token_header(tmp_path):
    """Verify a valid CA and client cert complete a Raft RPC with token."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path, cluster_payload(tmp_path)))
    # 1. Execute the operation
    generate_certificates(cluster)
    # 2. Update or initialize state
    ca, cert, key = certificate_paths(cluster, "n0")
    # 3. Update or initialize state
    server_ctx = create_server_ssl_context(ca, cert, key)
    # 4. Update or initialize state
    peer = MTLSPeer(server_ctx)
    # 5. Handle guarded operations and failures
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
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path, cluster_payload(tmp_path)))
    # 1. Execute the operation
    generate_certificates(cluster)
    # 2. Update or initialize state
    ca, cert, key = certificate_paths(cluster, "n0")
    # 3. Update or initialize state
    peer = MTLSPeer(create_server_ssl_context(ca, cert, key))
    # 4. Handle guarded operations and failures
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
    # 0. Update or initialize state
    cluster_a = load_cluster_config(
        write_cluster(tmp_path / "a", cluster_payload(tmp_path / "a"))
    )
    # 1. Update or initialize state
    cluster_b = load_cluster_config(
        write_cluster(tmp_path / "b", cluster_payload(tmp_path / "b"))
    )
    # 2. Execute the operation
    generate_certificates(cluster_a)
    # 3. Execute the operation
    generate_certificates(cluster_b)
    # 4. Update or initialize state
    ca_b, cert_b, key_b = certificate_paths(cluster_b, "n0")
    # 5. Update or initialize state
    ca_a, cert_a, key_a = certificate_paths(cluster_a, "n0")
    # 6. Update or initialize state
    peer = MTLSPeer(create_server_ssl_context(ca_b, cert_b, key_b))
    # 7. Handle guarded operations and failures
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
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path, cluster_payload(tmp_path)))
    # 1. Execute the operation
    generate_certificates(cluster)
    # 2. Update or initialize state
    ca, cert_n1, key_n1 = certificate_paths(cluster, "n1")
    # 3. Update or initialize state
    _, cert_n0, key_n0 = certificate_paths(cluster, "n0")
    # 4. Execute the operation
    generate_replica_certificate(
        cluster, "n0", overwrite=True, validity_days=-1
    )
    # 5. Update or initialize state
    peer = MTLSPeer(create_server_ssl_context(ca, cert_n1, key_n1))
    # 6. Handle guarded operations and failures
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
    # 0. Update or initialize state
    payload = cluster_payload(
        tmp_path,
        n0_advertise="https://calendar.example:8443",
    )
    # 1. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path, payload))
    # 2. Execute the operation
    generate_certificates(cluster)
    # 3. Update or initialize state
    ca, cert, key = certificate_paths(cluster, "n0")
    # 4. Update or initialize state
    peer = MTLSPeer(create_server_ssl_context(ca, cert, key))
    # 5. Handle guarded operations and failures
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
    # 0. Update or initialize state
    deadline = time.monotonic() + timeout
    # 1. Update or initialize state
    last_error = None
    # 2. Repeat while the condition holds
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
    # 3. Execute the operation
    pytest.fail(f"replica HTTPS health did not answer: {last_error}")


@pytest.mark.integration
def test_replica_process_requires_mtls_when_started_from_cluster_config(
    tmp_path,
):
    """Verify the real replica server enforces client certificates."""
    # 0. Update or initialize state
    port = free_port()
    # 1. Update or initialize state
    payload = cluster_payload(
        tmp_path,
        n0_advertise=f"https://127.0.0.1:{port}",
        n0_bind_port=port,
    )
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 3. Update or initialize state
    cluster = load_cluster_config(path)
    # 4. Execute the operation
    generate_certificates(cluster)
    # 5. Update or initialize state
    token_file = cluster.internal_token_file
    # 6. Execute the operation
    token_file.parent.mkdir(parents=True, exist_ok=True)
    # 7. Execute the operation
    token_file.write_text(INTERNAL_TOKEN + "\n", encoding="utf-8")
    # 8. Update or initialize state
    ca, cert, key = certificate_paths(cluster, "n0")
    # 9. Update or initialize state
    client_ctx = create_client_ssl_context(ca, cert, key)
    # 10. Update or initialize state
    environment = os.environ.copy()
    # 11. Execute the operation
    environment.pop("SDCAL_INTERNAL_TOKEN", None)
    # 12. Update or initialize state
    environment["PYTHONUNBUFFERED"] = "1"
    # 13. Update or initialize state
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
    # 14. Handle guarded operations and failures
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

    # 15. Validate the expected condition
    assert "PRIVATE KEY" not in output
    # 16. Validate the expected condition
    assert "Traceback" not in output
