"""Tests for API entries loaded from shared multi-host ``cluster.yaml``."""

import json  # Imports json for implementation support
import os  # Imports os for implementation support
import socket  # Imports socket for implementation support
import ssl  # Imports ssl for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
import time  # Imports time for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import httpx  # Imports httpx for implementation support
import pytest  # Imports pytest for implementation support
import yaml  # Imports yaml for implementation support

from server.cmd import sdcald  # Imports sdcald from server.cmd for implementation support
from server.native.config import (  # Imports api_config_from_cluster, config_from_args, load_cluster_config from server.native.config for implementation support
    api_config_from_cluster,
    config_from_args,
    load_cluster_config,
)
from server.native.replica import build_replica  # Imports build_replica from server.native.replica for implementation support
from server.native.tls import create_client_ssl_context, generate_certificates  # Imports create_client_ssl_context, generate_certificates from server.native.tls for implementation support
from server.ray_app import api  # Imports api from server.ray_app for implementation support


@pytest.fixture(autouse=True)
def reset_api_cluster():
    """Detach and close any cluster left attached by a runtime test."""
    # 0. Execute the operation
    api.set_cluster(None)
    # 1. Handle guarded operations and failures
    try:
        yield
    finally:
        cluster = api.get_cluster()
        if cluster is not None and hasattr(cluster, "close"):
            cluster.close()
        api.set_cluster(None)


def cluster_payload(tmp_path: Path, *, api_tls: bool = True) -> dict:
    """Return a valid HTTPS cluster configuration rooted at ``tmp_path``."""
    # 0. Update or initialize state
    payload = {
        "profile": "lan",
        "internal_token_file": str(tmp_path / "secrets" / "internal-token"),
        "api_tokens_file": str(tmp_path / "secrets" / "api-tokens.json"),
        "auth_secret_file": str(tmp_path / "secrets" / "auth-secret"),
        "tls_ca_file": str(tmp_path / "certs" / "ca.crt"),
        "replicas": [
            {
                "id": f"n{index}",
                "host": "localhost",
                "bind": f"127.0.0.1:{8090 + index}",
                "advertise_url": f"https://127.0.0.1:{8090 + index}",
                "data_dir": str(tmp_path / "data" / f"n{index}"),
                "tls_cert_file": str(tmp_path / "certs" / f"n{index}.crt"),
                "tls_key_file": str(tmp_path / "certs" / f"n{index}.key"),
            }
            for index in range(5)
        ],
        "apis": [],
    }
    # 1. Iterate through the items
    for index in range(1, 4):
        entry = {
            "id": f"api-{index}",
            "host": "localhost",
            "bind": f"127.0.0.1:{8080 + index}",
            "advertise_url": f"https://127.0.0.1:{8080 + index}",
        }
        if api_tls:
            entry["tls_cert_file"] = str(
                tmp_path / "certs" / f"api-{index}.crt"
            )
            entry["tls_key_file"] = str(
                tmp_path / "certs" / f"api-{index}.key"
            )
        payload["apis"].append(entry)
    # 2. Return the prepared result
    return payload


def write_cluster(tmp_path: Path, payload: dict) -> Path:
    """Write cluster.yaml plus certificates and secret files."""
    # 0. Execute the operation
    tmp_path.mkdir(parents=True, exist_ok=True)
    # 1. Update or initialize state
    path = tmp_path / "cluster.yaml"
    # 2. Execute the operation
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    # 3. Update or initialize state
    cluster = load_cluster_config(path)
    # 4. Execute the operation
    generate_certificates(cluster)
    # 5. Update or initialize state
    secrets = tmp_path / "secrets"
    # 6. Execute the operation
    secrets.mkdir(parents=True, exist_ok=True)
    # 7. Execute the operation
    (secrets / "internal-token").write_text(
        "api-internal-token-at-least-32-characters\n", encoding="utf-8"
    )
    # 8. Execute the operation
    (secrets / "api-tokens.json").write_text(
        json.dumps({"alice": "a" * 40}), encoding="utf-8"
    )
    # 9. Execute the operation
    (secrets / "auth-secret").write_text("s" * 48, encoding="utf-8")
    # 10. Return the prepared result
    return path


def test_api_config_from_cluster_selects_api_entry_and_all_replicas(tmp_path):
    """Verify one API entry inherits bind, peers, auth and TLS paths."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 1. Update or initialize state
    cluster = load_cluster_config(path)

    # 2. Update or initialize state
    config = api_config_from_cluster(cluster, "api-2")

    # 3. Validate the expected condition
    assert config.api_id == "api-2"
    # 4. Validate the expected condition
    assert config.profile == "lan"
    # 5. Validate the expected condition
    assert config.host == "127.0.0.1"
    # 6. Validate the expected condition
    assert config.port == 8082
    # 7. Validate the expected condition
    assert config.advertise_url == "https://127.0.0.1:8082"
    # 8. Validate the expected condition
    assert config.peers == {
        f"n{index}": f"https://127.0.0.1:{8090 + index}"
        for index in range(5)
    }
    # 9. Validate the expected condition
    assert config.internal_token_file == cluster.internal_token_file
    # 10. Validate the expected condition
    assert config.api_tokens_file == cluster.api_tokens_file
    # 11. Validate the expected condition
    assert config.auth_secret_file == cluster.auth_secret_file
    # 12. Validate the expected condition
    assert config.tls_ca_file == cluster.tls_ca_file
    # 13. Validate the expected condition
    assert config.tls_cert_file == cluster.apis["api-2"].tls_cert_file
    # 14. Validate the expected condition
    assert config.tls_key_file == cluster.apis["api-2"].tls_key_file


def test_api_config_from_cluster_rejects_unknown_api_id(tmp_path):
    """Verify selecting an API absent from cluster.yaml fails clearly."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 1. Update or initialize state
    cluster = load_cluster_config(path)

    # 2. Use resources within a scoped context
    with pytest.raises(ValueError, match="unknown API"):
        api_config_from_cluster(cluster, "api-9")


def test_sdcald_parser_accepts_config_and_api_id_aliases(tmp_path):
    """Verify the API CLI accepts --config with --api-id or --id."""
    # 0. Update or initialize state
    parser = sdcald.build_parser()

    # 1. Update or initialize state
    long_form = parser.parse_args(
        ["--config", "cluster.yaml", "--api-id", "api-1"]
    )
    # 2. Update or initialize state
    short_form = parser.parse_args(
        ["--config", "cluster.yaml", "--id", "api-3"]
    )

    # 3. Validate the expected condition
    assert long_form.config == "cluster.yaml"
    # 4. Validate the expected condition
    assert long_form.api_id == "api-1"
    # 5. Validate the expected condition
    assert short_form.api_id == "api-3"


def test_sdcald_from_cluster_config_serves_selected_api_and_restores_env(
    monkeypatch, tmp_path
):
    """Verify API startup uses cluster entry metadata and secret files."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 1. Update or initialize state
    cluster = load_cluster_config(path)
    # 2. Update or initialize state
    captured = {}
    # 3. Iterate through the items
    for name in (
        "SDCAL_AUTH_SECRET",
        "SDCAL_API_TOKENS",
        "SDCAL_INTERNAL_TOKEN",
    ):
        monkeypatch.setenv(name, "sentinel-" + name)

    # 4. Define a supporting implementation
    def fake_run(app, **kwargs):
        """Capture runtime options and configuration instead of serving."""
        # 0. Update or initialize state
        attached = api.get_cluster()
        # 1. Execute the operation
        captured.update(kwargs)
        # 2. Update or initialize state
        captured["app"] = app
        # 3. Update or initialize state
        captured["cluster"] = attached
        # 4. Update or initialize state
        captured["env"] = {
            name: os.environ.get(name)
            for name in (
                "SDCAL_AUTH_SECRET",
                "SDCAL_API_TOKENS",
                "SDCAL_INTERNAL_TOKEN",
            )
        }

    # 5. Execute the operation
    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    # 6. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "sdcald",
            "--config",
            str(path),
            "--api-id",
            "api-2",
        ],
    )

    # 7. Execute the operation
    sdcald.main()

    # 8. Validate the expected condition
    assert captured["host"] == "127.0.0.1"
    # 9. Validate the expected condition
    assert captured["port"] == 8082
    # 10. Validate the expected condition
    assert captured["ssl_certfile"] == str(
        cluster.apis["api-2"].tls_cert_file
    )
    # 11. Validate the expected condition
    assert captured["ssl_keyfile"] == str(
        cluster.apis["api-2"].tls_key_file
    )
    # 12. Validate the expected condition
    assert captured["ssl_ca_certs"] == str(cluster.tls_ca_file)
    # 13. Validate the expected condition
    assert captured["ssl_cert_reqs"] == ssl.CERT_NONE
    # 14. Update or initialize state
    attached = captured["cluster"]
    # 15. Validate the expected condition
    assert attached.urls == {
        replica.id: replica.advertise_url
        for replica in cluster.replicas.values()
    }
    # 16. Validate the expected condition
    assert attached.internal_token == (
        "api-internal-token-at-least-32-characters"
    )
    # 17. Validate the expected condition
    assert attached.ssl_context is not None
    # 18. Update or initialize state
    env = captured["env"]
    # 19. Validate the expected condition
    assert env["SDCAL_AUTH_SECRET"] == "sentinel-SDCAL_AUTH_SECRET"
    # 20. Validate the expected condition
    assert env["SDCAL_API_TOKENS"] == "sentinel-SDCAL_API_TOKENS"
    # 21. Validate the expected condition
    assert env["SDCAL_INTERNAL_TOKEN"] == (
        "sentinel-SDCAL_INTERNAL_TOKEN"
    )
    # 22. Validate the expected condition
    assert os.environ["SDCAL_AUTH_SECRET"] == "sentinel-SDCAL_AUTH_SECRET"
    # 23. Validate the expected condition
    assert os.environ["SDCAL_API_TOKENS"] == "sentinel-SDCAL_API_TOKENS"
    # 24. Validate the expected condition
    assert os.environ["SDCAL_INTERNAL_TOKEN"] == (
        "sentinel-SDCAL_INTERNAL_TOKEN"
    )


def test_sdcald_config_requires_known_api_id(monkeypatch, tmp_path, capsys):
    """Verify --config without a valid API id is a CLI error."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 1. Execute the operation
    monkeypatch.setattr(
        sys, "argv", ["sdcald", "--config", str(path)]
    )

    # 2. Use resources within a scoped context
    with pytest.raises(SystemExit) as missing:
        sdcald.main()
    # 3. Validate the expected condition
    assert missing.value.code == 2
    # 4. Validate the expected condition
    assert "api id" in capsys.readouterr().err

    # 5. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--config", str(path), "--api-id", "api-9"],
    )
    # 6. Use resources within a scoped context
    with pytest.raises(SystemExit) as unknown:
        sdcald.main()
    # 7. Validate the expected condition
    assert unknown.value.code == 2
    # 8. Validate the expected condition
    assert "unknown API" in capsys.readouterr().err


def test_sdcald_from_config_without_api_tls_uses_http_replicas(
    monkeypatch, tmp_path
):
    """Verify optional API TLS paths leave an HTTP API entry on plain HTTP."""
    # 0. Update or initialize state
    payload = cluster_payload(tmp_path, api_tls=False)
    # 1. Iterate through the items
    for replica in payload["replicas"]:
        replica["advertise_url"] = replica["advertise_url"].replace(
            "https://", "http://"
        )
    # 2. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 3. Update or initialize state
    captured = {}

    # 4. Define a supporting implementation
    def fake_run(app, **kwargs):
        """Record runtime options without serving."""
        # 0. Execute the operation
        captured.update(kwargs)

    # 5. Execute the operation
    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    # 6. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--config", str(path), "--id", "api-1"],
    )

    # 7. Execute the operation
    sdcald.main()

    # 8. Validate the expected condition
    assert captured["host"] == "127.0.0.1"
    # 9. Validate the expected condition
    assert captured["port"] == 8081
    # 10. Validate the expected condition
    assert "ssl_certfile" not in captured
    # 11. Validate the expected condition
    assert api.get_cluster().ssl_context is None


def test_haproxy_and_caddy_outputs_list_only_api_urls(tmp_path):
    """Verify optional load-balancer rendering is plain plumbing, no secrets."""
    # 0. Load required implementation dependencies
    from server.native.ctl import caddy_config, haproxy_config  # Imports caddy_config, haproxy_config from server.native.ctl for implementation support

    # 1. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 2. Update or initialize state
    cluster = load_cluster_config(path)

    # 3. Update or initialize state
    haproxy = haproxy_config(cluster)
    # 4. Update or initialize state
    caddy = caddy_config(cluster)

    # 5. Iterate through the items
    for text in (haproxy, caddy):
        for port in (8081, 8082, 8083):
            assert f"127.0.0.1:{port}" in text
        assert "api-internal-token" not in text
        assert "PRIVATE KEY" not in text
        assert "ssssssss" not in text
    # 6. Validate the expected condition
    assert "backend sdcal_apis" in haproxy
    # 7. Validate the expected condition
    assert "reverse_proxy" in caddy


def test_cli_load_balancer_prints_plain_plumbing(tmp_path):
    """Verify sdcalctl can print optional HAProxy or Caddy plumbing."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 1. Iterate through the items
    for fmt, needle in (
        ("haproxy", "backend sdcal_apis"),
        ("caddy", "reverse_proxy"),
    ):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "server.cmd.sdcalctl",
                "load-balancer",
                "--config",
                str(path),
                "--format",
                fmt,
            ],
            cwd=Path(__file__).resolve().parents[2],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        assert needle in result.stdout
        assert "127.0.0.1:8083" in result.stdout
        assert "PRIVATE KEY" not in result.stdout


def test_build_replica_reads_internal_token_from_cluster_config(
    monkeypatch, tmp_path
):
    """Verify replica RPC transport uses the shared secret file from YAML."""
    # 0. Execute the operation
    monkeypatch.delenv("SDCAL_INTERNAL_TOKEN", raising=False)
    # 1. Update or initialize state
    path = write_cluster(tmp_path, cluster_payload(tmp_path))
    # 2. Update or initialize state
    args = SimpleNamespace(
        config=str(path), replica_id="n0", peers=None, data_dir=None,
        host=None, port=None, tick_interval=None,
    )
    # 3. Update or initialize state
    config = config_from_args(args, environ={})

    # 4. Update or initialize state
    replica = build_replica(config)
    # 5. Handle guarded operations and failures
    try:
        assert replica.transport.internal_token == (
            "api-internal-token-at-least-32-characters"
        )
    finally:
        replica.close()


def _free_port(used=None):
    """Return an unused localhost port."""
    # 0. Repeat while the condition holds
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        if used is None or port not in used:
            if used is not None:
                used.add(port)
            return port


def _request_command(index):
    """Build a valid calendar command for the integration test."""
    # 0. Update or initialize state
    token = f"01J000000000000000000000{index:02d}"
    # 1. Return the prepared result
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": token,
        "type": "REQUEST",
        "uid": f"alice:{token}",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"title": "Evento"},
    }


def _wait_ready(url, verify, process, log_path, timeout=30.0):
    """Wait for an HTTPS API process to report /ready."""
    # 0. Update or initialize state
    deadline = time.monotonic() + timeout
    # 1. Update or initialize state
    last_error = None
    # 2. Use resources within a scoped context
    with httpx.Client(verify=verify, timeout=2.0) as client:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                pytest.fail(
                    f"API exited early ({process.returncode}): "
                    f"{Path(log_path).read_text(encoding='utf-8')[-2000:]}"
                )
            try:
                response = client.get(f"{url}/ready")
                if response.status_code == 200:
                    return response.json()
                last_error = (response.status_code, response.text)
            except httpx.HTTPError as exc:
                last_error = exc
            time.sleep(0.1)
    # 3. Execute the operation
    pytest.fail(f"API {url} never became ready: {last_error}")


@pytest.mark.integration
def test_three_apis_from_one_config_serve_same_data_and_survive_one_kill(
    tmp_path,
):
    """Verify 5 replicas + 3 APIs from cluster.yaml work independently."""
    # 0. Update or initialize state
    repo_root = Path(__file__).resolve().parents[2]
    # 1. Update or initialize state
    used = set()
    # 2. Update or initialize state
    replica_ports = [_free_port(used) for _ in range(5)]
    # 3. Update or initialize state
    api_ports = [_free_port(used) for _ in range(3)]
    # 4. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 5. Update or initialize state
    payload["profile"] = "local"
    # 6. Iterate through the items
    for index, entry in enumerate(payload["replicas"]):
        port = replica_ports[index]
        entry["bind"] = f"127.0.0.1:{port}"
        entry["advertise_url"] = f"https://127.0.0.1:{port}"
    # 7. Iterate through the items
    for index, entry in enumerate(payload["apis"]):
        port = api_ports[index]
        entry["bind"] = f"127.0.0.1:{port}"
        entry["advertise_url"] = f"https://127.0.0.1:{port}"
    # 8. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 9. Update or initialize state
    cluster = load_cluster_config(path)
    # 10. Update or initialize state
    token = json.loads(cluster.api_tokens_file.read_text(encoding="utf-8"))[
        "alice"
    ]
    # 11. Update or initialize state
    headers = {"Authorization": f"Bearer {token}"}
    # 12. Update or initialize state
    log_dir = tmp_path / "logs"
    # 13. Execute the operation
    log_dir.mkdir()
    # 14. Update or initialize state
    environment = os.environ.copy()
    # 15. Iterate through the items
    for name in (
        "SDCAL_INTERNAL_TOKEN",
        "SDCAL_API_TOKENS",
        "SDCAL_AUTH_SECRET",
        "SDCAL_RAFT_PEERS",
        "SDCAL_REPLICA_ID",
        "SDCAL_REPLICA_PEERS",
    ):
        environment.pop(name, None)
    # 16. Update or initialize state
    environment["PYTHONUNBUFFERED"] = "1"
    # 17. Update or initialize state
    processes = []
    # 18. Update or initialize state
    handles = []
    # 19. Handle guarded operations and failures
    try:
        for index in range(5):
            log_path = log_dir / f"replica-n{index}.log"
            handle = log_path.open("wb")
            handles.append(handle)
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "server.cmd.sdcal_replica",
                    "--config",
                    str(path),
                    "--id",
                    f"n{index}",
                ],
                cwd=repo_root,
                env=environment,
                stdout=handle,
                stderr=subprocess.STDOUT,
            )
            processes.append(process)

        replica_client = httpx.Client(
            verify=create_client_ssl_context(
                cluster.tls_ca_file,
                cluster.replicas["n0"].tls_cert_file,
                cluster.replicas["n0"].tls_key_file,
            ),
            timeout=1.0,
        )
        try:
            deadline = time.monotonic() + 30.0
            pending = set(range(5))
            while pending and time.monotonic() < deadline:
                for index in list(pending):
                    if processes[index].poll() is not None:
                        pytest.fail(
                            f"replica n{index} exited: "
                            f"{(log_dir / f'replica-n{index}.log').read_text()[-2000:]}"
                        )
                    try:
                        response = replica_client.get(
                            f"https://127.0.0.1:{replica_ports[index]}/health"
                        )
                        if response.status_code == 200:
                            pending.remove(index)
                    except httpx.HTTPError:
                        pass
                if pending:
                    time.sleep(0.1)
            assert not pending, f"replicas not healthy: {pending}"
        finally:
            replica_client.close()

        api_processes = []
        api_logs = []
        for index in range(3):
            log_path = log_dir / f"api-{index + 1}.log"
            handle = log_path.open("wb")
            handles.append(handle)
            api_logs.append(log_path)
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "server.cmd.sdcald",
                    "--config",
                    str(path),
                    "--api-id",
                    f"api-{index + 1}",
                ],
                cwd=repo_root,
                env=environment,
                stdout=handle,
                stderr=subprocess.STDOUT,
            )
            api_processes.append(process)
            processes.append(process)
        api_urls = [
            f"https://127.0.0.1:{port}" for port in api_ports
        ]
        for index, url in enumerate(api_urls):
            ready = _wait_ready(
                url,
                ssl.create_default_context(cafile=str(cluster.tls_ca_file)),
                api_processes[index],
                api_logs[index],
            )
            assert ready["status"] == "ready"
            assert ready["leader_id"]
            assert ready["quorum_available"] is True

        with httpx.Client(
            verify=ssl.create_default_context(
                cafile=str(cluster.tls_ca_file)
            ),
            timeout=3.0,
        ) as client:
            command = _request_command(1)
            response = client.post(
                f"{api_urls[0]}/v1/commands",
                json=command,
                headers=headers,
            )
            assert response.status_code == 200, response.text
            uid = command["uid"]
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                snapshots = []
                for url in api_urls[1:]:
                    reply = client.get(
                        f"{url}/v1/kv/*", headers=headers
                    )
                    assert reply.status_code == 200, reply.text
                    snapshots.append(reply.json())
                if all(uid in snap["events"] for snap in snapshots):
                    break
                time.sleep(0.1)
            else:
                pytest.fail("written event never appeared on all APIs")

        api_processes[0].terminate()
        try:
            api_processes[0].wait(timeout=10)
        except subprocess.TimeoutExpired:
            api_processes[0].kill()
            api_processes[0].wait(timeout=5)
        with httpx.Client(
            verify=ssl.create_default_context(
                cafile=str(cluster.tls_ca_file)
            ),
            timeout=3.0,
        ) as client:
            for url in api_urls[1:]:
                ready = client.get(f"{url}/ready")
                assert ready.status_code == 200, ready.text
                kv = client.get(f"{url}/v1/kv/*", headers=headers)
                assert kv.status_code == 200, kv.text
                assert uid in kv.json()["events"]
        for log_path in api_logs:
            text = log_path.read_text(encoding="utf-8")
            assert "PRIVATE KEY" not in text
            assert "Traceback" not in text
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            if process.poll() is None:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        for handle in handles:
            handle.close()
