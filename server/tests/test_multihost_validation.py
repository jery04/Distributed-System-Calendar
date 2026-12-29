"""Tests for the Linux multi-host LAN/WAN validation harness."""

import importlib.util  # Imports importlib.util for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support

import pytest  # Imports pytest for implementation support
from cryptography import x509  # Imports x509 from cryptography for implementation support
from cryptography.x509.oid import ExtensionOID  # Imports ExtensionOID from cryptography.x509.oid for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]


def load_module():
    """Load deploy/validate_multihost.py as an importable test module."""
    # 0. Update or initialize state
    path = REPO_ROOT / "deploy" / "validate_multihost.py"
    # 1. Update or initialize state
    spec = importlib.util.spec_from_file_location(
        "validate_multihost_under_test", path
    )
    # 2. Validate the expected condition
    assert spec is not None and spec.loader is not None
    # 3. Update or initialize state
    module = importlib.util.module_from_spec(spec)
    # 4. Update or initialize state
    sys.modules[spec.name] = module
    # 5. Execute the operation
    spec.loader.exec_module(module)
    # 6. Return the prepared result
    return module


@pytest.fixture
def harness():
    """Return a freshly loaded harness module."""
    # 0. Return the prepared result
    return load_module()


def test_topologies_match_the_five_replica_placement_rules(harness):
    """Verify one replica per logical node and reject legacy co-location."""
    # 0. Update or initialize state
    one_each = harness.build_topology("1-1-1-1-1")
    # 1. Validate the expected condition
    assert len(one_each.hosts) == 5
    # 2. Iterate through the items
    for index, host in enumerate(one_each.hosts):
        assert one_each.replicas_for_host(host) == [f"n{index}"]
        assert one_each.ip(host) == f"10.200.0.{11 + index}"

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError, match="distribution"):
        harness.build_topology("2-2-1")
    # 4. Use resources within a scoped context
    with pytest.raises(ValueError, match="distribution"):
        harness.build_topology("3-1-1")


def test_network_setup_uses_namespaces_bridge_and_veth_pairs(harness):
    """Verify isolated netns/veth setup and reverse-order teardown."""
    # 0. Update or initialize state
    topology = harness.build_topology("1-1-1-1-1")
    # 1. Update or initialize state
    plan = harness.build_plan(
        topology,
        "lan",
        ["host-loss", "minority-partition", "packet-loss"],
        Path("/tmp/sdcal-plan"),
    )

    # 2. Update or initialize state
    setup = [" ".join(argv) for argv in plan["network_setup"]]
    # 3. Validate the expected condition
    assert any("ip link add sdcal17br type bridge" in line for line in setup)
    # 4. Validate the expected condition
    assert any("ip addr add 10.200.0.1/24 dev sdcal17br" in line for line in setup)
    # 5. Validate the expected condition
    assert sum("ip netns add" in line for line in setup) == 5
    # 6. Validate the expected condition
    assert sum("type veth peer name eth0" in line for line in setup) == 5
    # 7. Validate the expected condition
    assert [
        line for line in setup if "ip addr add 10.200.0." in line and "dev eth0" in line
    ] == [
        f"ip netns exec {harness.namespace_for(host)} "
        f"ip addr add {topology.ip(host)}/24 dev eth0"
        for host in topology.hosts
    ]
    # 8. Validate the expected condition
    assert all("host-" in line for line in setup if "ip netns add" in line)

    # 9. Update or initialize state
    teardown = [" ".join(argv) for argv in plan["network_teardown"]]
    # 10. Validate the expected condition
    assert teardown[-1] == "ip link del sdcal17br"
    # 11. Validate the expected condition
    assert sum("ip netns del" in line for line in teardown[:-1]) == 5
    # 12. Validate the expected condition
    assert sum(line.startswith("ip link del sdv17") for line in teardown[:-1]) == 5

    # 13. Update or initialize state
    hosts = {item["host"]: item for item in plan["hosts"]}
    # 14. Validate the expected condition
    assert hosts["host-a"]["replicas"] == ["n0"]
    # 15. Validate the expected condition
    assert hosts["host-e"]["replicas"] == ["n4"]
    # 16. Validate the expected condition
    assert len(plan["replica_commands"]) == 5
    # 17. Validate the expected condition
    assert "host-a" in " ".join(plan["replica_commands"]["n0"])
    # 18. Validate the expected condition
    assert "host-e" in " ".join(plan["replica_commands"]["n4"])


def test_netem_and_iptables_commands_cover_lan_wan_loss_and_high_latency(
    harness,
):
    """Verify profile timings and DROP rules model T17 network faults."""
    # 0. Validate the expected condition
    assert harness.netem_args("lan", "base") == ["delay", "1ms", "1ms"]
    # 1. Validate the expected condition
    assert harness.netem_args("wan", "base") == [
        "delay", "50ms", "25ms", "loss", "1%",
    ]
    # 2. Validate the expected condition
    assert harness.netem_args("lan", "loss") == [
        "delay", "1ms", "1ms", "loss", "1%",
    ]
    # 3. Validate the expected condition
    assert harness.netem_args("wan", "loss") == [
        "delay", "50ms", "25ms", "loss", "1%",
    ]
    # 4. Validate the expected condition
    assert harness.netem_args("wan", "high-latency") == [
        "delay", "100ms", "50ms", "loss", "1%",
    ]
    # 5. Use resources within a scoped context
    with pytest.raises(ValueError):
        harness.netem_args("lan", "high-latency")

    # 6. Update or initialize state
    topology = harness.build_topology("1-1-1-1-1")
    # 7. Update or initialize state
    commands = [
        " ".join(argv)
        for argv in harness.apply_netem_commands(topology, "wan", "base")
    ]
    # 8. Validate the expected condition
    assert len(commands) == 5
    # 9. Validate the expected condition
    assert all("tc qdisc replace dev eth0 root netem" in line for line in commands)
    # 10. Validate the expected condition
    assert all("delay 50ms 25ms loss 1%" in line for line in commands)
    # 11. Validate the expected condition
    assert all(
        any(f"host-{letter}" in line for letter in "abcde")
        for line in commands
    )

    # 12. Update or initialize state
    blocked = [
        " ".join(argv) for argv in harness.partition_commands("host-b", enabled=True)
    ]
    # 13. Validate the expected condition
    assert blocked == [
        "ip netns exec "
        f"{harness.namespace_for('host-b')} "
        "iptables -I INPUT -i eth0 -j DROP",
        "ip netns exec "
        f"{harness.namespace_for('host-b')} "
        "iptables -I OUTPUT -o eth0 -j DROP",
    ]
    # 14. Update or initialize state
    healed = [argv for argv in harness.partition_commands("host-b", enabled=False)]
    # 15. Validate the expected condition
    assert healed[0][5] == "-D" and healed[1][5] == "-D"
    # 16. Validate the expected condition
    assert harness.link_state_command("host-a", up=False)[-1] == "down"
    # 17. Validate the expected condition
    assert harness.link_state_command("host-a", up=True)[-1] == "up"


def test_cluster_config_generates_mtls_certs_for_topology_hosts(
    harness, tmp_path
):
    """Verify generated cluster.yaml satisfies validate_cluster and SANs."""
    # 0. Update or initialize state
    topology = harness.build_topology("1-1-1-1-1")
    # 1. Update or initialize state
    cluster = harness.write_cluster_config(tmp_path / "cluster", topology, "wan")

    # 2. Validate the expected condition
    assert cluster.profile == "wan"
    # 3. Validate the expected condition
    assert set(cluster.replicas) == {f"n{i}" for i in range(5)}
    # 4. Validate the expected condition
    assert set(cluster.apis) == {"api-1", "api-2", "api-3"}
    # 5. Validate the expected condition
    assert len({api.host for api in cluster.apis.values()}) == 3
    # 6. Validate the expected condition
    assert harness.validate_cluster(cluster) == []
    # 7. Iterate through the items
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
    # 8. Validate the expected condition
    assert (tmp_path / "cluster" / "secrets" / "internal-token").is_file()


def test_plan_lists_all_scenarios_and_marks_high_latency_wan_only(harness):
    """Verify dry-run plans include faults and tolerate LAN skip."""
    # 0. Update or initialize state
    topology = harness.build_topology("1-1-1-1-1")
    # 1. Update or initialize state
    lan_plan = harness.build_plan(
        topology, "lan", harness.ALL_SCENARIOS, Path("/tmp/sdcal-plan")
    )
    # 2. Validate the expected condition
    assert "high-latency" in lan_plan["scenarios"]
    # 3. Validate the expected condition
    assert lan_plan["scenarios"]["high-latency"]["fault_commands"] == []
    # 4. Validate the expected condition
    assert lan_plan["scenarios"]["packet-loss"]["fault_commands"]
    # 5. Validate the expected condition
    assert lan_plan["scenarios"]["minority-partition"]["fault_commands"]
    # 6. Validate the expected condition
    assert lan_plan["scenarios"]["host-loss"]["fault_commands"]
    # 7. Validate the expected condition
    assert len(
        lan_plan["scenarios"]["two-host-loss"]["fault_commands"]
    ) == 2
    # 8. Validate the expected condition
    assert any(
        "host-loss" in name for name in lan_plan["scenarios"]
    )

    # 9. Update or initialize state
    wan_plan = harness.build_plan(
        topology, "wan", ["high-latency"], Path("/tmp/sdcal-plan")
    )
    # 10. Update or initialize state
    high = " ".join(wan_plan["scenarios"]["high-latency"]["fault_commands"][0])
    # 11. Validate the expected condition
    assert "delay 100ms 50ms loss 1%" in high


def test_parse_scenarios_and_cli_dry_run_emit_json_without_execution(
    harness, tmp_path, capsys
):
    """Verify scenario parsing and CLI dry-run leaves no workdir."""
    # 0. Validate the expected condition
    assert harness.parse_scenarios("all", "lan") == list(harness.ALL_SCENARIOS)
    # 1. Validate the expected condition
    assert harness.parse_scenarios("host-loss,packet-loss", "wan") == [
        "host-loss",
        "packet-loss",
    ]
    # 2. Use resources within a scoped context
    with pytest.raises(ValueError, match="unknown"):
        harness.parse_scenarios("bogus", "lan")

    # 3. Update or initialize state
    workdir = tmp_path / "plan-only"
    # 4. Update or initialize state
    result = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "deploy" / "validate_multihost.py"),
            "--distribution",
            "1-1-1-1-1",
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
    # 5. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 6. Update or initialize state
    plan = json.loads(result.stdout)
    # 7. Validate the expected condition
    assert plan["distribution"] == "1-1-1-1-1"
    # 8. Validate the expected condition
    assert plan["profile"] == "wan"
    # 9. Validate the expected condition
    assert set(plan["scenarios"]) == {
        "host-loss",
        "isolated-leader",
        "high-latency",
    }
    # 10. Validate the expected condition
    assert not workdir.exists()
    # 11. Validate the expected condition
    assert "PRIVATE KEY" not in result.stdout


def test_leader_monitor_detects_same_term_split_brain_and_allows_newer_term(
    harness, tmp_path
):
    """Verify at most one leader per term observation logic."""
    # 0. Update or initialize state
    module = harness
    # Minimal object with the observe/summary/assert behavior without networking.
    # 1. Update or initialize state
    monitor = object.__new__(module.LeaderMonitor)
    # 2. Update or initialize state
    monitor.leaders_by_term = {}
    # 3. Update or initialize state
    monitor.violations = []
    # 4. Update or initialize state
    monitor.sweeps = 0
    # 5. Load required implementation dependencies
    import threading  # Imports threading for implementation support

    # 6. Update or initialize state
    monitor._lock = threading.Lock()

    # 7. Execute the operation
    monitor.observe(
        {
            "n0": {"role": "leader", "term": 2},
            "n1": {"role": "follower", "term": 2},
        }
    )
    # 8. Execute the operation
    monitor.observe(
        {
            "n0": {"role": "follower", "term": 3},
            "n1": {"role": "leader", "term": 3},
        }
    )
    # 9. Execute the operation
    monitor.assert_clean()
    # 10. Validate the expected condition
    assert monitor.summary()["leaders_by_term"] == {
        "2": ["n0"],
        "3": ["n1"],
    }

    # 11. Execute the operation
    monitor.observe(
        {
            "n0": {"role": "leader", "term": 2},
            "n2": {"role": "leader", "term": 2},
        }
    )
    # 12. Use resources within a scoped context
    with pytest.raises(module.ValidationFailure, match="term 2"):
        monitor.assert_clean()


def test_quiet_window_tolerates_pre_vote_leader_view_but_rejects_term_churn(
    harness, monkeypatch
):
    """Verify quiet windows require zero term changes, not zero leader_id flips."""
    # 0. Execute the operation
    monkeypatch.setattr(harness.time, "sleep", lambda _: None)
    # 1. Update or initialize state
    statuses = {
        f"n{index}": {
            "role": "leader" if index == 0 else "follower",
            "term": 3,
            "leader_id": "n0",
            "quorum_confirmed": True,
        }
        for index in range(5)
    }

    # 2. Define a supporting data or behavior type
    class FakeClient:
        """Describe what FakeClient class does.
        """
        # 0. Define a supporting implementation
        def __init__(self, term_changes):
            """Describe what __init__ function does.
            """
            # 0. Update or initialize state
            self.term_changes = term_changes
            # 1. Update or initialize state
            self.metrics_value = {
                "term_changes": term_changes,
                "leader_changes": 2,
            }

        # 1. Define a supporting implementation
        def reset_metrics(self, node_id):
            """Describe what reset_metrics function does.
            """
            # 0. Return the prepared result
            return None

        # 2. Define a supporting implementation
        def metrics(self, node_id):
            """Describe what metrics function does.
            """
            # 0. Return the prepared result
            return dict(self.metrics_value)

        # 3. Define a supporting implementation
        def statuses(self):
            """Describe what statuses function does.
            """
            # 0. Return the prepared result
            return statuses

    # 3. Define a supporting data or behavior type
    class FakeMonitor:
        """Describe what FakeMonitor class does.
        """
        # 0. Define a supporting implementation
        def assert_clean(self):
            """Describe what assert_clean function does.
            """
            # 0. Return the prepared result
            return None

    # 4. Update or initialize state
    validator = object.__new__(harness.MultihostValidator)
    # 5. Update or initialize state
    validator.monitor = FakeMonitor()
    # 6. Update or initialize state
    validator.client = FakeClient(term_changes=0)
    # 7. Update or initialize state
    result = validator._quiet_window_check("n0", 3, seconds=0)
    # 8. Validate the expected condition
    assert result["n0"]["leader_changes"] == 2

    # 9. Update or initialize state
    validator.client = FakeClient(term_changes=1)
    # 10. Use resources within a scoped context
    with pytest.raises(harness.ValidationFailure, match="term_changes=1"):
        validator._quiet_window_check("n0", 3, seconds=0)


def test_prerequisites_and_sanitized_replica_environment(harness, monkeypatch):
    """Verify missing privilege/tools is reported and ambient overrides drop."""
    # 0. Execute the operation
    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    # 1. Execute the operation
    monkeypatch.setattr(
        harness.shutil, "which", lambda name: None
    )
    # 2. Update or initialize state
    missing = harness.check_prerequisites()
    # 3. Validate the expected condition
    assert any("root" in item for item in missing)
    # 4. Validate the expected condition
    assert any("ip" in item for item in missing)
    # 5. Validate the expected condition
    assert any("tc" in item for item in missing)
    # 6. Validate the expected condition
    assert any("iptables" in item for item in missing)

    # 7. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n4")
    # 8. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_PEERS", "{}")
    # 9. Execute the operation
    monkeypatch.setenv("SDCAL_RAFT_TRANSPORT_TIMEOUT", "9")
    # 10. Execute the operation
    monkeypatch.setenv("SDCAL_INTERNAL_TOKEN", "leak")
    # 11. Execute the operation
    monkeypatch.setenv("KEEP_ME", "1")
    # 12. Update or initialize state
    sanitized = harness.sanitized_replica_environment()
    # 13. Validate the expected condition
    assert "SDCAL_REPLICA_ID" not in sanitized
    # 14. Validate the expected condition
    assert "SDCAL_REPLICA_PEERS" not in sanitized
    # 15. Validate the expected condition
    assert "SDCAL_RAFT_TRANSPORT_TIMEOUT" not in sanitized
    # 16. Validate the expected condition
    assert "SDCAL_INTERNAL_TOKEN" not in sanitized
    # 17. Validate the expected condition
    assert sanitized["KEEP_ME"] == "1"
    # 18. Validate the expected condition
    assert sanitized["PYTHONUNBUFFERED"] == "1"
