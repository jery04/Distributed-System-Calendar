"""Tests that the Ray runtime and its dependencies are fully removed."""

import importlib  # Imports importlib for implementation support
import re  # Imports re for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support

import pytest  # Imports pytest for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]

REMOVED_SERVER_MODULES = [
    "server.ray_app.raft_transport",
    "server.ray_app.raft_supervisor",
    "server.ray_app.raft_ticker",
    "server.ray_app.raft_placement",
    "server.ray_app.raft_startup",
    "server.ray_app.ray_monitor",
]

REMOVED_TEST_FILES = [
    "server/tests/test_ray_cluster.py",
    "server/tests/test_ray_monitor.py",
    "server/tests/test_ray_placement.py",
    "server/tests/test_ray_raft.py",
    "server/tests/test_ray_supervisor.py",
    "server/tests/test_ray_ticker.py",
    "server/tests/test_raft_placement.py",
    "server/tests/test_raft_startup.py",
]


@pytest.mark.parametrize("module_name", REMOVED_SERVER_MODULES)
def test_removed_server_modules_cannot_be_imported(module_name):
    """Verify deleted Ray modules are no longer importable."""
    # 0. Use resources within a scoped context
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module(module_name)


def test_removed_server_module_files_are_gone():
    """Verify deleted Ray module files are absent from the tree."""
    # 0. Iterate through the items
    for module_name in REMOVED_SERVER_MODULES:
        relative = Path(*module_name.split(".")).with_suffix(".py")
        assert not (REPO_ROOT / relative).exists(), relative


def test_removed_ray_test_files_are_gone():
    """Verify Ray-only test modules were removed with the runtime."""
    # 0. Iterate through the items
    for relative in REMOVED_TEST_FILES:
        assert not (REPO_ROOT / relative).exists(), relative


def test_server_package_exports_no_removed_ray_symbols():
    """Verify the package facade only exposes runtime-neutral symbols."""
    # 0. Update or initialize state
    package = importlib.import_module("server.ray_app")

    # 1. Iterate through the items
    for updated_name in (
        "RayTransport",
        "RaftActor",
        "CoordinatorActor",
        "start_raft_cluster",
        "stop_raft_cluster",
    ):
        assert not hasattr(package, updated_name)


def test_runtime_and_deploy_sources_have_no_ray_runtime_references():
    """Verify server, deploy and project metadata contain no runtime coupling."""
    # 0. Update or initialize state
    token = "r" + "ay"
    # 1. Update or initialize state
    forbidden = re.compile(
        rf"\b(?:import|from)\s+{token}\b|{token}\.",
        re.IGNORECASE,
    )
    # 2. Update or initialize state
    paths = [REPO_ROOT / "pyproject.toml"]
    # 3. Execute the operation
    paths.extend(sorted((REPO_ROOT / "server").rglob("*.py")))
    # 4. Execute the operation
    paths.extend(
        path
        for path in sorted((REPO_ROOT / "deploy").rglob("*"))
        if path.is_file()
        and "wheelhouse" not in path.parts
        and "__pycache__" not in path.parts
    )
    # 5. Update or initialize state
    matches = []
    # 6. Iterate through the items
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for number, line in enumerate(text.splitlines(), start=1):
            if forbidden.search(line):
                relative = path.relative_to(REPO_ROOT)
                matches.append(f"{relative}:{number}: {line.strip()}")
    # 7. Validate the expected condition
    assert matches == []
