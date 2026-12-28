"""Tests for the multi-host ``cluster.yaml`` configuration format."""

import copy
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from server.native.config import config_from_args
from server.native.config import load_cluster_config, replica_config_from_cluster


def cluster_payload(tmp_path: Path) -> dict:
    """Return a valid local cluster configuration rooted at ``tmp_path``."""
    data = tmp_path / "data"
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
    tmp_path.mkdir(parents=True, exist_ok=True)
    path = tmp_path / "cluster.yaml"
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return path


def test_load_cluster_config_accepts_local_lan_and_wan(tmp_path):
    """Verify one schema loads local, LAN and WAN placement files."""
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
    payload = cluster_payload(tmp_path)
    payload["replicas"][2]["bind"] = "0.0.0.0:18090"
    payload["replicas"][2]["advertise_url"] = (
        "https://calendar.example.org/raft"
    )
    # Replica advertise URLs are service roots; paths are not valid endpoints.
    path = write_cluster(tmp_path, payload)

    with pytest.raises(ValueError, match="path|advertise_url"):
        load_cluster_config(path)

    payload["replicas"][2]["advertise_url"] = (
        "https://calendar.example.org:9443"
    )
    path = write_cluster(tmp_path, payload)
    config = load_cluster_config(path)
    assert config.replicas["n2"].bind_host == "0.0.0.0"
    assert config.replicas["n2"].bind_port == 18090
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
    payload = cluster_payload(tmp_path)
    payload.pop(missing)
    path = write_cluster(tmp_path, payload)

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
    payload = cluster_payload(tmp_path)
    payload["replicas"][1].pop(missing)
    path = write_cluster(tmp_path, payload)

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
    payload = cluster_payload(tmp_path)
    mutate(payload)
    path = write_cluster(tmp_path, payload)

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
    payload = cluster_payload(tmp_path)
    payload["replicas"][0][field] = value
    path = write_cluster(tmp_path, payload)

    with pytest.raises(ValueError):
        load_cluster_config(path)


def test_cluster_config_warns_when_one_host_holds_too_many_replicas(
    tmp_path,
):
    """Verify placement warnings identify a host whose loss breaks quorum."""
    payload = cluster_payload(tmp_path)
    for replica in payload["replicas"][:3]:
        replica["host"] = "host-a"
    for replica in payload["replicas"][3:]:
        replica["host"] = "host-b"
    path = write_cluster(tmp_path, payload)
    config = load_cluster_config(path)

    warnings = config.placement_warnings()

    assert len(warnings) == 1
    assert "host-a" in warnings[0]
    assert "3" in warnings[0]


def test_cluster_config_reports_strict_production_placement_violations(
    tmp_path,
):
    """Verify production nodes must be unique one per replica and three APIs."""
    payload = cluster_payload(tmp_path)
    payload["profile"] = "lan"
    for index, replica in enumerate(payload["replicas"]):
        replica["host"] = f"node-{index}"
    for index, api in enumerate(payload["apis"], start=1):
        api["host"] = f"api-node-{index}"
    path = write_cluster(tmp_path, payload)
    config = load_cluster_config(path)

    assert config.placement_violations() == ()

    payload["replicas"][1]["host"] = "node-0"
    payload["apis"][1]["host"] = "api-node-1"
    path = write_cluster(tmp_path, payload)
    violations = load_cluster_config(path).placement_violations()

    assert any(
        "node-0" in item and "one replica per node" in item
        for item in violations
    )
    assert any(
        "API" in item and "3 distinct nodes" in item
        for item in violations
    )


def test_config_from_args_loads_one_replica_from_cluster_config(
    tmp_path,
):
    """Verify --config cluster.yaml --id nX selects the matching replica."""
    payload = cluster_payload(tmp_path)
    payload["replicas"][2]["bind"] = "0.0.0.0:19092"
    payload["replicas"][2]["advertise_url"] = "https://host-c:9443"
    path = write_cluster(tmp_path, payload)
    args = SimpleNamespace(
        config=str(path),
        replica_id="n2",
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )

    config = config_from_args(args, environ={})

    assert config.replica_id == "n2"
    assert config.host == "0.0.0.0"
    assert config.port == 19092
    assert config.data_dir == (tmp_path / "data" / "n2").resolve()
    assert config.peers == {
        "n0": "http://127.0.0.1:8090",
        "n1": "http://127.0.0.1:8091",
        "n3": "http://127.0.0.1:8093",
        "n4": "http://127.0.0.1:8094",
    }
    assert config.internal_token_file == (
        tmp_path / "secrets" / "internal-token"
    ).resolve()
    assert config.tls_ca_file == (tmp_path / "certs" / "ca.crt").resolve()
    assert config.tls_cert_file == (
        tmp_path / "certs" / "n2.crt"
    ).resolve()
    assert config.tls_key_file == (tmp_path / "certs" / "n2.key").resolve()


def test_replica_parser_accepts_config_and_id_aliases(tmp_path):
    """Verify the replica CLI accepts --config and --id as documented."""
    from server.cmd.sdcal_replica import build_parser

    payload = cluster_payload(tmp_path)
    path = write_cluster(tmp_path, payload)
    args = build_parser().parse_args(
        ["--config", str(path), "--id", "n4"]
    )

    config = config_from_args(args, environ={})

    assert args.config == str(path)
    assert config.replica_id == "n4"
    assert config.port == 8094
    assert config.host == "127.0.0.1"


def test_config_from_cluster_rejects_unknown_replica_id(tmp_path):
    """Verify selecting a replica absent from the placement file fails."""
    payload = cluster_payload(tmp_path)
    path = write_cluster(tmp_path, payload)
    cluster = load_cluster_config(path)

    with pytest.raises(ValueError, match="unknown replica"):
        replica_config_from_cluster(cluster, "n9")

    args = SimpleNamespace(
        config=str(path),
        replica_id="n9",
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )
    with pytest.raises(ValueError, match="unknown replica"):
        config_from_args(args, environ={})


def test_cluster_config_is_immutable_and_does_not_read_secret_files(tmp_path):
    """Verify loading parses paths without needing secrets or certs on disk."""
    payload = copy.deepcopy(cluster_payload(tmp_path))
    path = write_cluster(tmp_path, payload)

    config = load_cluster_config(path)

    assert not config.internal_token_file.exists()
    with pytest.raises(Exception):
        config.profile = "lan"  # type: ignore[misc]
