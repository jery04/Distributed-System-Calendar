"""Tests for timeout profiles shared by local, LAN and WAN deployments."""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from server.native.config import (
    build_config,
    config_from_args,
    load_cluster_config,
)
from server.native.profiles import (
    TimeoutProfile,
    get_timeout_profile,
    validate_timeout_profile,
)
from server.native.replica import build_replica
from server.native.tls import generate_certificates
from server.native.transport import NativeTransport
from server.ray_app.consensus.codec import encode
from server.ray_app.consensus.messages import PreVote, PreVoteResponse
from server.ray_app.consensus.transport import TransportError


def cluster_payload(tmp_path: Path, profile: str = "wan") -> dict:
    """Return a valid cluster configuration for profile tests."""
    return {
        "profile": profile,
        "internal_token_file": str(tmp_path / "token"),
        "api_tokens_file": str(tmp_path / "api-tokens.json"),
        "auth_secret_file": str(tmp_path / "auth-secret"),
        "tls_ca_file": str(tmp_path / "ca.crt"),
        "replicas": [
            {
                "id": f"n{index}",
                "host": "host",
                "bind": f"127.0.0.1:{8090 + index}",
                "advertise_url": f"http://127.0.0.1:{8090 + index}",
                "data_dir": str(tmp_path / "data" / f"n{index}"),
                "tls_cert_file": str(tmp_path / f"n{index}.crt"),
                "tls_key_file": str(tmp_path / f"n{index}.key"),
            }
            for index in range(5)
        ],
        "apis": [
            {
                "id": f"api-{index}",
                "host": "host",
                "bind": f"127.0.0.1:{8080 + index}",
                "advertise_url": f"http://127.0.0.1:{8080 + index}",
            }
            for index in range(1, 4)
        ],
    }


def test_profiles_exist_with_local_compatibility_and_wan_hypotheses():
    """Verify local keeps T11 timings and WAN starts at the measured ranges."""
    local = get_timeout_profile("local")
    lan = get_timeout_profile("lan")
    wan = get_timeout_profile("wan")

    assert local.tick_interval == 0.05
    assert local.heartbeat_interval == 0.05
    assert local.transport_timeout == 0.1
    assert (local.election_timeout_low, local.election_timeout_high) == (
        0.5,
        1.5,
    )
    assert local.failure_cooldown == 0.5

    assert lan.election_timeout_low > lan.transport_timeout
    assert wan.heartbeat_interval == pytest.approx(0.25)
    assert wan.transport_timeout == 1.0
    assert (wan.election_timeout_low, wan.election_timeout_high) == (3.0, 6.0)
    for profile in (local, lan, wan):
        validate_timeout_profile(profile)


@pytest.mark.parametrize(
    "overrides,match",
    [
        ({"heartbeat_interval": 0.0}, "heartbeat"),
        ({"tick_interval": -0.1}, "tick"),
        ({"transport_timeout": 0.0}, "transport"),
        ({"election_timeout_low": 1.0, "election_timeout_high": 1.0}, "high"),
        (
            {
                "heartbeat_interval": 0.2,
                "election_timeout_low": 0.4,
                "election_timeout_high": 1.0,
            },
            "heartbeats",
        ),
        (
            {
                "transport_timeout": 0.5,
                "election_timeout_low": 0.4,
                "election_timeout_high": 1.0,
            },
            "transport timeout",
        ),
        ({"failure_cooldown": -0.1}, "cooldown"),
        ({"transport_timeout": float("nan")}, "transport"),
    ],
)
def test_timeout_profile_validation_rejects_unsafe_relationships(
    overrides, match
):
    """Verify election bounds exceed transport and several heartbeats."""
    base = {
        "name": "test",
        "tick_interval": 0.05,
        "heartbeat_interval": 0.05,
        "transport_timeout": 0.1,
        "election_timeout_low": 0.5,
        "election_timeout_high": 1.5,
        "failure_cooldown": 0.5,
    }
    base.update(overrides)

    with pytest.raises(ValueError, match=match):
        validate_timeout_profile(TimeoutProfile(**base))


def test_unknown_profile_is_rejected():
    """Verify only the three documented profile names are available."""
    with pytest.raises(ValueError, match="profile"):
        get_timeout_profile("datacenter")


def test_cluster_profile_flows_into_replica_and_transport(tmp_path):
    """Verify cluster.yaml profile supplies Raft and HTTP policy values."""
    path = tmp_path / "cluster.yaml"
    path.write_text(
        yaml.safe_dump(cluster_payload(tmp_path, "wan"), sort_keys=False),
        encoding="utf-8",
    )
    generate_certificates(load_cluster_config(path))
    args = SimpleNamespace(
        config=str(path),
        replica_id="n0",
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )

    config = config_from_args(args, environ={})
    replica = build_replica(config)
    try:
        assert config.profile == "wan"
        assert config.tick_interval == 0.05
        assert config.heartbeat_interval == 0.25
        assert config.election_timeout_low == 3.0
        assert config.election_timeout_high == 6.0
        assert config.transport_timeout == 1.0
        assert config.failure_cooldown == 2.0
        assert replica.transport.timeout == 1.0
        assert replica.transport.failure_cooldown == 2.0
        assert replica.node._election_timeout == (3.0, 6.0)
        assert replica.node._heartbeat_interval == 0.25
    finally:
        replica.close()


def test_environment_tunables_still_override_profile_defaults(
    monkeypatch, tmp_path
):
    """Verify legacy env vars keep taking precedence for compatibility."""
    config = build_config(
        replica_id="n0",
        peers={},
        data_dir=str(tmp_path),
        host="127.0.0.1",
        port=8090,
        tick_interval=0.06,
        election_timeout_low=0.7,
        election_timeout_high=1.8,
        heartbeat_interval=0.07,
        profile="local",
    )
    monkeypatch.setenv("SDCAL_RAFT_TRANSPORT_TIMEOUT", "0.33")
    replica = build_replica(config)
    try:
        assert config.profile == "local"
        assert config.heartbeat_interval == 0.07
        assert replica.transport.timeout == 0.33
    finally:
        replica.close()


class SlowPeer:
    """HTTP peer that delays every Raft RPC reply by a fixed amount."""

    def __init__(self, delay: float):
        """Start a local delayed peer."""
        owner = self
        self.delay = delay

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                """Answer after the configured WAN-like delay."""
                length = int(self.headers.get("content-length", "0"))
                self.rfile.read(length)
                time.sleep(owner.delay)
                payload = encode(PreVoteResponse(1, True))
                self.send_response(200)
                self.send_header("content-type", "application/octet-stream")
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                try:
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args):
                """Silence test request logs."""

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True
        )
        self.thread.start()
        host, port = self.server.server_address[:2]
        self.url = f"http://{host}:{port}"

    def close(self):
        """Shut down the peer."""
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


def test_local_timeout_churns_on_wan_delay_while_wan_profile_survives():
    """Verify local profile fails a WAN-delay RPC that the wan profile allows."""
    peer = SlowPeer(delay=0.15)
    try:
        local = NativeTransport(
            {"n1": peer.url},
            timeout=get_timeout_profile("local").transport_timeout,
        )
        with pytest.raises(TransportError):
            local.send("n0", "n1", PreVote(1, "n0", 0, 0))

        wan = NativeTransport(
            {"n1": peer.url},
            timeout=get_timeout_profile("wan").transport_timeout,
        )
        reply = wan.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert reply == PreVoteResponse(1, True)
    finally:
        peer.close()
