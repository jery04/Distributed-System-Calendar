"""Tests for the Linux multi-host LAN/WAN validation harness."""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.x509.oid import ExtensionOID

REPO_ROOT = Path(__file__).resolve().parents[2]


def load_module():
    """Load deploy/validate_multihost.py as an importable test module."""
    path = REPO_ROOT / "deploy" / "validate_multihost.py"
    spec = importlib.util.spec_from_file_location(
        "validate_multihost_under_test", path
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def harness():
    """Return a freshly loaded harness module."""
    return load_module()


def test_topologies_match_the_five_replica_placement_rules(harness):
    """Verify 2-2-1 and 1-1-1-1-1 distribute all five replicas."""
    two_two_one = harness.build_topology("2-2-1")
    assert two_two_one.hosts == ("host-a", "host-b", "host-c")
    assert two_two_one.replicas_for_host("host-a") == ["n0", "n1"]
    assert two_two_one.replicas_for_host("host-b") == ["n2", "n3"]
    assert two_two_one.replicas_for_host("host-c") == ["n4"]
    assert [two_two_one.ip(host) for host in two_two_one.hosts] == [
        "10.200.0.11",
        "10.200.0.12",
        "10.200.0.13",
    ]

    one_each = harness.build_topology("1-1-1-1-1")
    assert len(one_each.hosts) == 5
    for index, host in enumerate(one_each.hosts):
        assert one_each.replicas_for_host(host) == [f"n{index}"]
        assert one_each.ip(host) == f"10.200.0.{11 + index}"

    with pytest.raises(ValueError, match="distribution"):
        harness.build_topology("3-1-1")


def test_network_setup_uses_namespaces_bridge_and_veth_pairs(harness):
    """Verify isolated netns/veth setup and reverse-order teardown."""
    plan = harness.build_plan(
        harness.build_topology("2-2-1"),
        "lan",
        ["host-loss", "minority-partition", "packet-loss"],
        Path("/tmp/sdcal-plan"),
    )

    setup = [" ".join(argv) for argv in plan["network_setup"]]
    assert any("ip link add sdcal17br type bridge" in line for line in setup)
    assert any("ip addr add 10.200.0.1/24 dev sdcal17br" in line for line in setup)
    assert sum("ip netns add" in line for line in setup) == 3
    assert sum("type veth peer name eth0" in line for line in setup) == 3
    assert [
        line for line in setup if "ip addr add 10.200.0." in line and "dev eth0" in line
    ] == [
        f"ip netns exec {harness.namespace_for(host)} "
        f"ip addr add {harness.build_topology('2-2-1').ip(host)}/24 dev eth0"
        for host in ("host-a", "host-b", "host-c")
    ]
    assert all("host-" in line for line in setup if "ip netns add" in line)

    teardown = [" ".join(argv) for argv in plan["network_teardown"]]
    assert teardown[-1] == "ip link del sdcal17br"
    assert sum("ip netns del" in line for line in teardown[:-1]) == 3
    assert sum(line.startswith("ip link del sdv17") for line in teardown[:-1]) == 3

    hosts = {item["host"]: item for item in plan["hosts"]}
    assert hosts["host-a"]["replicas"] == ["n0", "n1"]
    assert hosts["host-c"]["replicas"] == ["n4"]
    assert len(plan["replica_commands"]) == 5
    assert "host-a" in " ".join(plan["replica_commands"]["n1"])
    assert "host-c" in " ".join(plan["replica_commands"]["n4"])


def test_netem_and_iptables_commands_cover_lan_wan_loss_and_high_latency(
    harness,
):
    """Verify profile timings and DROP rules model T17 network faults."""
    assert harness.netem_args("lan", "base") == ["delay", "1ms", "1ms"]
    assert harness.netem_args("wan", "base") == [
        "delay", "50ms", "25ms", "loss", "1%",
    ]
    assert harness.netem_args("lan", "loss") == [
        "delay", "1ms", "1ms", "loss", "1%",
    ]
    assert harness.netem_args("wan", "loss") == [
        "delay", "50ms", "25ms", "loss", "1%",
    ]
    assert harness.netem_args("wan", "high-latency") == [
        "delay", "100ms", "50ms", "loss", "1%",
    ]
    with pytest.raises(ValueError):
        harness.netem_args("lan", "high-latency")

    topology = harness.build_topology("1-1-1-1-1")
    commands = [
        " ".join(argv)
        for argv in harness.apply_netem_commands(topology, "wan", "base")
    ]
    assert len(commands) == 5
    assert all("tc qdisc replace dev eth0 root netem" in line for line in commands)
    assert all("delay 50ms 25ms loss 1%" in line for line in commands)
    assert all(
        any(f"host-{letter}" in line for letter in "abcde")
        for line in commands
    )

    blocked = [
        " ".join(argv) for argv in harness.partition_commands("host-b", enabled=True)
    ]
    assert blocked == [
        "ip netns exec "
        f"{harness.namespace_for('host-b')} "
        "iptables -I INPUT -i eth0 -j DROP",
        "ip netns exec "
        f"{harness.namespace_for('host-b')} "
        "iptables -I OUTPUT -o eth0 -j DROP",
    ]
    healed = [argv for argv in harness.partition_commands("host-b", enabled=False)]
    assert healed[0][5] == "-D" and healed[1][5] == "-D"
    assert harness.link_state_command("host-a", up=False)[-1] == "down"
    assert harness.link_state_command("host-a", up=True)[-1] == "up"


def test_cluster_config_generates_mtls_certs_for_topology_hosts(
    harness, tmp_path
):
    """Verify generated cluster.yaml satisfies validate_cluster and SANs."""
    topology = harness.build_topology("2-2-1")
    cluster = harness.write_cluster_config(tmp_path / "cluster", topology, "wan")

    assert cluster.profile == "wan"
    assert set(cluster.replicas) == {f"n{i}" for i in range(5)}
    assert set(cluster.apis) == {"api-1", "api-2", "api-3"}
    assert harness.validate_cluster(cluster) == []
    for index in range(5):
        spec = cluster.replicas[f"n{index}"]
        assert spec.host == topology.host_for_replica(f"n{index}")
        assert spec.bind_host == "0.0.0.0"
        assert spec.advertise_url == (
            f"https://{topology.ip(spec.host)}:{8090 + index}"
        )
        assert spec.data_dir == tmp_path / "cluster" / "data" / f"n{index}"
        certificate = x509.load_pem_x509_certificate(
            spec.tls_cert_file.read_bytes()
        )
        san = certificate.extensions.get_extension_for_oid(
            ExtensionOID.SUBJECT_ALTERNATIVE_NAME
        ).value
        values = [str(name.value) for name in san]
        assert topology.ip(spec.host) in values
    assert (tmp_path / "cluster" / "secrets" / "internal-token").is_file()


def test_plan_lists_all_scenarios_and_marks_high_latency_wan_only(harness):
    """Verify dry-run plans include faults and tolerate LAN skip."""
    topology = harness.build_topology("1-1-1-1-1")
    lan_plan = harness.build_plan(
        topology, "lan", harness.ALL_SCENARIOS, Path("/tmp/sdcal-plan")
    )
    assert "high-latency" in lan_plan["scenarios"]
    assert lan_plan["scenarios"]["high-latency"]["fault_commands"] == []
    assert lan_plan["scenarios"]["packet-loss"]["fault_commands"]
    assert lan_plan["scenarios"]["minority-partition"]["fault_commands"]
    assert lan_plan["scenarios"]["host-loss"]["fault_commands"]
    assert any(
        "host-loss" in name for name in lan_plan["scenarios"]
    )

    wan_plan = harness.build_plan(
        topology, "wan", ["high-latency"], Path("/tmp/sdcal-plan")
    )
    high = " ".join(wan_plan["scenarios"]["high-latency"]["fault_commands"][0])
    assert "delay 100ms 50ms loss 1%" in high


def test_parse_scenarios_and_cli_dry_run_emit_json_without_execution(
    harness, tmp_path, capsys
):
    """Verify scenario parsing and CLI dry-run leaves no workdir."""
    assert harness.parse_scenarios("all", "lan") == list(harness.ALL_SCENARIOS)
    assert harness.parse_scenarios("host-loss,packet-loss", "wan") == [
        "host-loss",
        "packet-loss",
    ]
    with pytest.raises(ValueError, match="unknown"):
        harness.parse_scenarios("bogus", "lan")

    workdir = tmp_path / "plan-only"
    result = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "deploy" / "validate_multihost.py"),
            "--distribution",
            "2-2-1",
            "--profile",
            "wan",
            "--scenarios",
            "host-loss,isolated-leader,high-latency",
            "--workdir",
            str(workdir),
            "--dry-run",
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    plan = json.loads(result.stdout)
    assert plan["distribution"] == "2-2-1"
    assert plan["profile"] == "wan"
    assert set(plan["scenarios"]) == {
        "host-loss",
        "isolated-leader",
        "high-latency",
    }
    assert not workdir.exists()
    assert "PRIVATE KEY" not in result.stdout


def test_leader_monitor_detects_same_term_split_brain_and_allows_newer_term(
    harness, tmp_path
):
    """Verify at most one leader per term observation logic."""
    module = harness
    # Minimal object with the observe/summary/assert behavior without networking.
    monitor = object.__new__(module.LeaderMonitor)
    monitor.leaders_by_term = {}
    monitor.violations = []
    monitor.sweeps = 0
    import threading

    monitor._lock = threading.Lock()

    monitor.observe(
        {
            "n0": {"role": "leader", "term": 2},
            "n1": {"role": "follower", "term": 2},
        }
    )
    monitor.observe(
        {
            "n0": {"role": "follower", "term": 3},
            "n1": {"role": "leader", "term": 3},
        }
    )
    monitor.assert_clean()
    assert monitor.summary()["leaders_by_term"] == {
        "2": ["n0"],
        "3": ["n1"],
    }

    monitor.observe(
        {
            "n0": {"role": "leader", "term": 2},
            "n2": {"role": "leader", "term": 2},
        }
    )
    with pytest.raises(module.ValidationFailure, match="term 2"):
        monitor.assert_clean()


def test_quiet_window_tolerates_pre_vote_leader_view_but_rejects_term_churn(
    harness, monkeypatch
):
    """Verify quiet windows require zero term changes, not zero leader_id flips."""
    monkeypatch.setattr(harness.time, "sleep", lambda _: None)
    statuses = {
        f"n{index}": {
            "role": "leader" if index == 0 else "follower",
            "term": 3,
            "leader_id": "n0",
            "quorum_confirmed": True,
        }
        for index in range(5)
    }

    class FakeClient:
        def __init__(self, term_changes):
            self.term_changes = term_changes
            self.metrics_value = {
                "term_changes": term_changes,
                "leader_changes": 2,
            }

        def reset_metrics(self, node_id):
            return None

        def metrics(self, node_id):
            return dict(self.metrics_value)

        def statuses(self):
            return statuses

    class FakeMonitor:
        def assert_clean(self):
            return None

    validator = object.__new__(harness.MultihostValidator)
    validator.monitor = FakeMonitor()
    validator.client = FakeClient(term_changes=0)
    result = validator._quiet_window_check("n0", 3, seconds=0)
    assert result["n0"]["leader_changes"] == 2

    validator.client = FakeClient(term_changes=1)
    with pytest.raises(harness.ValidationFailure, match="term_changes=1"):
        validator._quiet_window_check("n0", 3, seconds=0)


def test_prerequisites_and_sanitized_replica_environment(harness, monkeypatch):
    """Verify missing privilege/tools is reported and ambient overrides drop."""
    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    monkeypatch.setattr(
        harness.shutil, "which", lambda name: None
    )
    missing = harness.check_prerequisites()
    assert any("root" in item for item in missing)
    assert any("ip" in item for item in missing)
    assert any("tc" in item for item in missing)
    assert any("iptables" in item for item in missing)

    monkeypatch.setenv("SDCAL_REPLICA_ID", "n4")
    monkeypatch.setenv("SDCAL_REPLICA_PEERS", "{}")
    monkeypatch.setenv("SDCAL_RAFT_TRANSPORT_TIMEOUT", "9")
    monkeypatch.setenv("SDCAL_INTERNAL_TOKEN", "leak")
    monkeypatch.setenv("KEEP_ME", "1")
    sanitized = harness.sanitized_replica_environment()
    assert "SDCAL_REPLICA_ID" not in sanitized
    assert "SDCAL_REPLICA_PEERS" not in sanitized
    assert "SDCAL_RAFT_TRANSPORT_TIMEOUT" not in sanitized
    assert "SDCAL_INTERNAL_TOKEN" not in sanitized
    assert sanitized["KEEP_ME"] == "1"
    assert sanitized["PYTHONUNBUFFERED"] == "1"
