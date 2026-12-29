"""Tests for the multi-host ``cluster.yaml`` configuration format."""

import copy  # Imports copy for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import pytest  # Imports pytest for implementation support
import yaml  # Imports yaml for implementation support

from server.native.config import config_from_args  # Imports config_from_args from server.native.config for implementation support
from server.native.config import load_cluster_config, replica_config_from_cluster  # Imports load_cluster_config, replica_config_from_cluster from server.native.config for implementation support


def cluster_payload(tmp_path: Path) -> dict:
    """Return a valid local cluster configuration rooted at ``tmp_path``."""
    # 0. Update or initialize state
    data = tmp_path / "data"
    # 1. Return the prepared result
    return {
        "profile": "local",
        "internal_token_file": str(tmp_path / "secrets" / "internal-token"),
        "api_tokens_file": str(tmp_path / "secrets" / "api-tokens.json"),
        "auth_secret_file": str(tmp_path / "secrets" / "auth-secret"),
        "tls_ca_file": str(tmp_path / "certs" / "ca.crt"),
        "replicas": [
            {
                "id": f"n{index}",
                "host": "localhost",
                "bind": f"127.0.0.1:{8090 + index}",
                "advertise_url": f"http://127.0.0.1:{8090 + index}",
                "data_dir": str(data / f"n{index}"),
                "tls_cert_file": str(tmp_path / "certs" / f"n{index}.crt"),
                "tls_key_file": str(tmp_path / "certs" / f"n{index}.key"),
            }
            for index in range(5)
        ],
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
    """Write a YAML configuration file and return its path."""
    # 0. Execute the operation
    tmp_path.mkdir(parents=True, exist_ok=True)
    # 1. Update or initialize state
    path = tmp_path / "cluster.yaml"
    # 2. Execute the operation
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    # 3. Return the prepared result
    return path


def test_load_cluster_config_accepts_local_lan_and_wan(tmp_path):
    """Verify one schema loads local, LAN and WAN placement files."""
    # 0. Iterate through the items
    for profile in ("local", "lan", "wan"):
        payload = cluster_payload(tmp_path / profile)
        payload["profile"] = profile
        if profile != "local":
            payload["replicas"][0]["host"] = "host-a"
            payload["replicas"][0]["bind"] = "0.0.0.0:8090"
            payload["replicas"][0]["advertise_url"] = (
                "https://node-a.example.net:9090"
            )
        path = write_cluster(tmp_path / profile, payload)

        config = load_cluster_config(path)

        assert config.profile == profile
        assert len(config.replicas) == 5
        assert len(config.apis) == 3
        first = config.replicas["n0"]
        assert first.host == payload["replicas"][0]["host"]
        assert first.advertise_url == payload["replicas"][0][
            "advertise_url"
        ]
        assert first.bind_host == (
            "127.0.0.1" if profile == "local" else "0.0.0.0"
        )
        assert first.bind_port == (8090 if profile == "local" else 8090)
        assert config.internal_token_file == (
            tmp_path / profile / "secrets" / "internal-token"
        ).resolve()
        assert config.apis["api-1"].bind_port == 8081


def test_load_cluster_config_keeps_bind_independent_from_advertise_url(
    tmp_path,
):
    """Verify listen address and advertised address are separate settings."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Update or initialize state
    payload["replicas"][2]["bind"] = "0.0.0.0:18090"
    # 2. Update or initialize state
    payload["replicas"][2]["advertise_url"] = (
        "https://calendar.example.org/raft"
    )
    # Replica advertise URLs are service roots; paths are not valid endpoints.
    # 3. Update or initialize state
    path = write_cluster(tmp_path, payload)

    # 4. Use resources within a scoped context
    with pytest.raises(ValueError, match="path|advertise_url"):
        load_cluster_config(path)

    # 5. Update or initialize state
    payload["replicas"][2]["advertise_url"] = (
        "https://calendar.example.org:9443"
    )
    # 6. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 7. Update or initialize state
    config = load_cluster_config(path)
    # 8. Validate the expected condition
    assert config.replicas["n2"].bind_host == "0.0.0.0"
    # 9. Validate the expected condition
    assert config.replicas["n2"].bind_port == 18090
    # 10. Validate the expected condition
    assert config.replicas["n2"].advertise_url == (
        "https://calendar.example.org:9443"
    )


@pytest.mark.parametrize(
    "missing",
    [
        "profile",
        "internal_token_file",
        "api_tokens_file",
        "auth_secret_file",
        "tls_ca_file",
        "replicas",
        "apis",
    ],
)
def test_load_cluster_config_rejects_missing_top_level_fields(
    tmp_path, missing
):
    """Verify every required top-level configuration field is enforced."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Execute the operation
    payload.pop(missing)
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError, match=missing):
        load_cluster_config(path)


@pytest.mark.parametrize(
    "missing",
    [
        "id",
        "host",
        "bind",
        "advertise_url",
        "data_dir",
        "tls_cert_file",
        "tls_key_file",
    ],
)
def test_load_cluster_config_rejects_missing_replica_fields(
    tmp_path, missing
):
    """Verify each replica entry requires its identity, network and certs."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Execute the operation
    payload["replicas"][1].pop(missing)
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError, match=missing):
        load_cluster_config(path)


@pytest.mark.parametrize(
    "mutate,match",
    [
        (lambda p: p["replicas"][1].update(id="n0"), "duplicate"),
        (
            lambda p: p["replicas"][1].update(
                advertise_url=p["replicas"][0]["advertise_url"]
            ),
            "duplicate",
        ),
        (
            lambda p: p["apis"][1].update(
                advertise_url=p["apis"][0]["advertise_url"]
            ),
            "duplicate",
        ),
        (
            lambda p: p["apis"][1].update(
                advertise_url=p["replicas"][0]["advertise_url"]
            ),
            "duplicate",
        ),
        (lambda p: p.update(replicas=p["replicas"][:4]), "5 replicas"),
        (lambda p: p.update(replicas=p["replicas"][:1] * 5), "duplicate"),
        (lambda p: p.update(apis=p["apis"][:2]), "3 APIs"),
    ],
)
def test_load_cluster_config_rejects_invalid_cluster_shape(
    tmp_path, mutate, match
):
    """Verify duplicates and wrong replica/API counts are rejected."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Execute the operation
    mutate(payload)
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError, match=match):
        load_cluster_config(path)


@pytest.mark.parametrize(
    "field,value",
    [
        ("profile", "planet"),
        ("bind", "127.0.0.1"),
        ("bind", "127.0.0.1:70000"),
        ("advertise_url", "ftp://127.0.0.1:8090"),
        ("advertise_url", "http://127.0.0.1:8090/path"),
        ("host", ""),
        ("id", "replica0"),
    ],
)
def test_load_cluster_config_rejects_invalid_values(tmp_path, field, value):
    """Verify profile, bind, URL, host and replica id formats are strict."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Update or initialize state
    payload["replicas"][0][field] = value
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError):
        load_cluster_config(path)


def test_cluster_config_warns_when_one_host_holds_too_many_replicas(
    tmp_path,
):
    """Verify placement warnings identify a host whose loss breaks quorum."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Iterate through the items
    for replica in payload["replicas"][:3]:
        replica["host"] = "host-a"
    # 2. Iterate through the items
    for replica in payload["replicas"][3:]:
        replica["host"] = "host-b"
    # 3. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 4. Update or initialize state
    config = load_cluster_config(path)

    # 5. Update or initialize state
    warnings = config.placement_warnings()

    # 6. Validate the expected condition
    assert len(warnings) == 1
    # 7. Validate the expected condition
    assert "host-a" in warnings[0]
    # 8. Validate the expected condition
    assert "3" in warnings[0]


def test_cluster_config_reports_strict_production_placement_violations(
    tmp_path,
):
    """Verify production nodes must be unique one per replica and three APIs."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Update or initialize state
    payload["profile"] = "lan"
    # 2. Iterate through the items
    for index, replica in enumerate(payload["replicas"]):
        replica["host"] = f"node-{index}"
    # 3. Iterate through the items
    for index, api in enumerate(payload["apis"], start=1):
        api["host"] = f"api-node-{index}"
    # 4. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 5. Update or initialize state
    config = load_cluster_config(path)

    # 6. Validate the expected condition
    assert config.placement_violations() == ()

    # 7. Update or initialize state
    payload["replicas"][1]["host"] = "node-0"
    # 8. Update or initialize state
    payload["apis"][1]["host"] = "api-node-1"
    # 9. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 10. Update or initialize state
    violations = load_cluster_config(path).placement_violations()

    # 11. Validate the expected condition
    assert any(
        "node-0" in item and "one replica per node" in item
        for item in violations
    )
    # 12. Validate the expected condition
    assert any(
        "API" in item and "3 distinct nodes" in item
        for item in violations
    )


def test_config_from_args_loads_one_replica_from_cluster_config(
    tmp_path,
):
    """Verify --config cluster.yaml --id nX selects the matching replica."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Update or initialize state
    payload["replicas"][2]["bind"] = "0.0.0.0:19092"
    # 2. Update or initialize state
    payload["replicas"][2]["advertise_url"] = "https://host-c:9443"
    # 3. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 4. Update or initialize state
    args = SimpleNamespace(
        config=str(path),
        replica_id="n2",
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )

    # 5. Update or initialize state
    config = config_from_args(args, environ={})

    # 6. Validate the expected condition
    assert config.replica_id == "n2"
    # 7. Validate the expected condition
    assert config.host == "0.0.0.0"
    # 8. Validate the expected condition
    assert config.port == 19092
    # 9. Validate the expected condition
    assert config.data_dir == (tmp_path / "data" / "n2").resolve()
    # 10. Validate the expected condition
    assert config.peers == {
        "n0": "http://127.0.0.1:8090",
        "n1": "http://127.0.0.1:8091",
        "n3": "http://127.0.0.1:8093",
        "n4": "http://127.0.0.1:8094",
    }
    # 11. Validate the expected condition
    assert config.internal_token_file == (
        tmp_path / "secrets" / "internal-token"
    ).resolve()
    # 12. Validate the expected condition
    assert config.tls_ca_file == (tmp_path / "certs" / "ca.crt").resolve()
    # 13. Validate the expected condition
    assert config.tls_cert_file == (
        tmp_path / "certs" / "n2.crt"
    ).resolve()
    # 14. Validate the expected condition
    assert config.tls_key_file == (tmp_path / "certs" / "n2.key").resolve()


def test_replica_parser_accepts_config_and_id_aliases(tmp_path):
    """Verify the replica CLI accepts --config and --id as documented."""
    # 0. Load required implementation dependencies
    from server.cmd.sdcal_replica import build_parser  # Imports build_parser from server.cmd.sdcal_replica for implementation support

    # 1. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 3. Update or initialize state
    args = build_parser().parse_args(
        ["--config", str(path), "--id", "n4"]
    )

    # 4. Update or initialize state
    config = config_from_args(args, environ={})

    # 5. Validate the expected condition
    assert args.config == str(path)
    # 6. Validate the expected condition
    assert config.replica_id == "n4"
    # 7. Validate the expected condition
    assert config.port == 8094
    # 8. Validate the expected condition
    assert config.host == "127.0.0.1"


def test_config_from_cluster_rejects_unknown_replica_id(tmp_path):
    """Verify selecting a replica absent from the placement file fails."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 1. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 2. Update or initialize state
    cluster = load_cluster_config(path)

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError, match="unknown replica"):
        replica_config_from_cluster(cluster, "n9")

    # 4. Update or initialize state
    args = SimpleNamespace(
        config=str(path),
        replica_id="n9",
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )
    # 5. Use resources within a scoped context
    with pytest.raises(ValueError, match="unknown replica"):
        config_from_args(args, environ={})


def test_cluster_config_is_immutable_and_does_not_read_secret_files(tmp_path):
    """Verify loading parses paths without needing secrets or certs on disk."""
    # 0. Update or initialize state
    payload = copy.deepcopy(cluster_payload(tmp_path))
    # 1. Update or initialize state
    path = write_cluster(tmp_path, payload)

    # 2. Update or initialize state
    config = load_cluster_config(path)

    # 3. Validate the expected condition
    assert not config.internal_token_file.exists()
    # 4. Use resources within a scoped context
    with pytest.raises(Exception):
        config.profile = "lan"  # type: ignore[misc]
