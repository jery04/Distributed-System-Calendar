"""Documentation checks for the T19 operations runbook."""

from pathlib import Path  # Imports Path from pathlib for implementation support


ROOT = Path(__file__).resolve().parents[2]
RUNBOOK = ROOT / "deploy" / "operations-runbook.md"
MANUAL = ROOT / "deploy" / "manual-deployment.md"


def test_operations_runbook_covers_required_procedures_and_t17_results():
    """Verify the runbook documents each T19 operation and T17 outcome."""
    # 0. Update or initialize state
    text = RUNBOOK.read_text(encoding="utf-8")

    # 1. Update or initialize state
    sections = [
        "Add or replace a host",
        "Backup and restore from one replica snapshot",
        "Rolling upgrade",
        "Certificate rotation",
        "Monitoring with `/metrics`",
        "Failure model",
        "Commands not executed",
    ]
    # 2. Iterate through the items
    for section in sections:
        assert section.lower() in text.lower()

    # 3. Update or initialize state
    commands = [
        "sdcalctl gen-certs",
        "sdcalctl validate",
        "sdcalctl up",
        "sdcalctl status",
        "sdcalctl down",
        "sdcalctl rolling-restart",
        "POST /snapshot",
        "sqlite3.Connection.backup",
        "PRAGMA integrity_check",
        "X-SDCAL-Internal-Token",
        "generate_replica_certificate",
        "gen-certs --config cluster.yaml --force",
        "sdcald --config cluster.yaml --api-id",
        "--cacert",
        "curl --silent --show-error --fail",
        "InstallSnapshot",
    ]
    # 4. Iterate through the items
    for command in commands:
        assert command in text, command

    # 5. Iterate through the items
    for scenario in [
        "host-loss",
        "minority-partition",
        "isolated-leader",
        "packet-loss",
        "high-latency",
        "rolling-restart",
        "replica-restart",
        "empty-data-replacement",
        "no-duplicate-writes",
        "one-leader-per-term",
    ]:
        assert scenario in text

    # 6. Iterate through the items
    for evidence in [
        "1232 / 0",
        "1821 / 0",
        "1258 / 0",
        "1805 / 0",
        "0.551 s",
        "1.251 s",
        "leader_changes=2",
        "term_changes=0",
    ]:
        assert evidence in text

    # 7. Validate the expected condition
    assert "BEGIN PRIVATE KEY" not in text
    # 8. Validate the expected condition
    assert "BEGIN CERTIFICATE" not in text
    # 9. Validate the expected condition
    assert "not executed" in text.lower()
    # 10. Validate the expected condition
    assert "Windows" in text


def test_manual_deployment_links_the_operations_runbook():
    """Verify the deployment guide points operators at the runbook."""
    # 0. Update or initialize state
    manual = MANUAL.read_text(encoding="utf-8")
    # 1. Validate the expected condition
    assert "operations-runbook.md" in manual
