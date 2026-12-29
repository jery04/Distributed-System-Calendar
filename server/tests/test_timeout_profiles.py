"""Tests for timeout profiles shared by local, LAN and WAN deployments."""

import json  # Imports json for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # Imports BaseHTTPRequestHandler, ThreadingHTTPServer from http.server for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import pytest  # Imports pytest for implementation support
import yaml  # Imports yaml for implementation support

from server.native.config import (  # Imports build_config, config_from_args, load_cluster_config from server.native.config for implementation support
    build_config,
    config_from_args,
    load_cluster_config,
)
from server.native.profiles import (  # Imports TimeoutProfile, get_timeout_profile, validate_timeout_profile from server.native.profiles for implementation support
    TimeoutProfile,
    get_timeout_profile,
    validate_timeout_profile,
)
from server.native.replica import build_replica  # Imports build_replica from server.native.replica for implementation support
from server.native.tls import generate_certificates  # Imports generate_certificates from server.native.tls for implementation support
from server.native.transport import NativeTransport  # Imports NativeTransport from server.native.transport for implementation support
from server.ray_app.consensus.codec import encode  # Imports encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import PreVote, PreVoteResponse  # Imports PreVote, PreVoteResponse from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support


def cluster_payload(tmp_path: Path, profile: str = "wan") -> dict:
    """Return a valid cluster configuration for profile tests."""
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    local = get_timeout_profile("local")
    # 1. Update or initialize state
    lan = get_timeout_profile("lan")
    # 2. Update or initialize state
    wan = get_timeout_profile("wan")

    # 3. Validate the expected condition
    assert local.tick_interval == 0.05
    # 4. Validate the expected condition
    assert local.heartbeat_interval == 0.05
    # 5. Validate the expected condition
    assert local.transport_timeout == 0.1
    # 6. Validate the expected condition
    assert (local.election_timeout_low, local.election_timeout_high) == (
        0.5,
        1.5,
    )
    # 7. Validate the expected condition
    assert local.failure_cooldown == 0.5

    # 8. Validate the expected condition
    assert lan.election_timeout_low > lan.transport_timeout
    # 9. Validate the expected condition
    assert wan.heartbeat_interval == pytest.approx(0.25)
    # 10. Validate the expected condition
    assert wan.transport_timeout == 1.0
    # 11. Validate the expected condition
    assert (wan.election_timeout_low, wan.election_timeout_high) == (3.0, 6.0)
    # 12. Iterate through the items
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
    # 0. Update or initialize state
    base = {
        "name": "test",
        "tick_interval": 0.05,
        "heartbeat_interval": 0.05,
        "transport_timeout": 0.1,
        "election_timeout_low": 0.5,
        "election_timeout_high": 1.5,
        "failure_cooldown": 0.5,
    }
    # 1. Execute the operation
    base.update(overrides)

    # 2. Use resources within a scoped context
    with pytest.raises(ValueError, match=match):
        validate_timeout_profile(TimeoutProfile(**base))


def test_unknown_profile_is_rejected():
    """Verify only the three documented profile names are available."""
    # 0. Use resources within a scoped context
    with pytest.raises(ValueError, match="profile"):
        get_timeout_profile("datacenter")


def test_cluster_profile_flows_into_replica_and_transport(tmp_path):
    """Verify cluster.yaml profile supplies Raft and HTTP policy values."""
    # 0. Update or initialize state
    path = tmp_path / "cluster.yaml"
    # 1. Execute the operation
    path.write_text(
        yaml.safe_dump(cluster_payload(tmp_path, "wan"), sort_keys=False),
        encoding="utf-8",
    )
    # 2. Execute the operation
    generate_certificates(load_cluster_config(path))
    # 3. Update or initialize state
    args = SimpleNamespace(
        config=str(path),
        replica_id="n0",
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )

    # 4. Update or initialize state
    config = config_from_args(args, environ={})
    # 5. Update or initialize state
    replica = build_replica(config)
    # 6. Handle guarded operations and failures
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
    # 0. Update or initialize state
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
    # 1. Execute the operation
    monkeypatch.setenv("SDCAL_RAFT_TRANSPORT_TIMEOUT", "0.33")
    # 2. Update or initialize state
    replica = build_replica(config)
    # 3. Handle guarded operations and failures
    try:
        assert config.profile == "local"
        assert config.heartbeat_interval == 0.07
        assert replica.transport.timeout == 0.33
    finally:
        replica.close()


class SlowPeer:
    """HTTP peer that delays every Raft RPC reply by a fixed amount."""

    # 0. Define a supporting implementation
    def __init__(self, delay: float):
        """Start a local delayed peer."""
        # 0. Update or initialize state
        owner = self
        # 1. Update or initialize state
        self.delay = delay

        # 2. Define a supporting data or behavior type
        class Handler(BaseHTTPRequestHandler):
            """Describe what Handler class does.
            """
            # 0. Define a supporting implementation
            def do_POST(self):
                """Answer after the configured WAN-like delay."""
                # 0. Update or initialize state
                length = int(self.headers.get("content-length", "0"))
                # 1. Execute the operation
                self.rfile.read(length)
                # 2. Execute the operation
                time.sleep(owner.delay)
                # 3. Update or initialize state
                payload = encode(PreVoteResponse(1, True))
                # 4. Execute the operation
                self.send_response(200)
                # 5. Execute the operation
                self.send_header("content-type", "application/octet-stream")
                # 6. Execute the operation
                self.send_header("content-length", str(len(payload)))
                # 7. Execute the operation
                self.end_headers()
                # 8. Handle guarded operations and failures
                try:
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            # 1. Define a supporting implementation
            def log_message(self, *args):
                """Silence test request logs."""

        # 3. Update or initialize state
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # 4. Update or initialize state
        self.server.daemon_threads = True
        # 5. Update or initialize state
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True
        )
        # 6. Execute the operation
        self.thread.start()
        # 7. Update or initialize state
        host, port = self.server.server_address[:2]
        # 8. Update or initialize state
        self.url = f"http://{host}:{port}"

    # 1. Define a supporting implementation
    def close(self):
        """Shut down the peer."""
        # 0. Execute the operation
        self.server.shutdown()
        # 1. Execute the operation
        self.server.server_close()
        # 2. Execute the operation
        self.thread.join(timeout=2)


def test_local_timeout_churns_on_wan_delay_while_wan_profile_survives():
    """Verify local profile fails a WAN-delay RPC that the wan profile allows."""
    # 0. Update or initialize state
    peer = SlowPeer(delay=0.15)
    # 1. Handle guarded operations and failures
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
