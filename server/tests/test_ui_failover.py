"""Static regression checks for the UI multi-API failover wiring."""

from pathlib import Path  # Imports Path from pathlib for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]
UI = REPO_ROOT / "ui"


def test_vite_proxy_exposes_all_three_apis_for_dev_and_preview():
    """Verify the UI proxies /api/1..3 to the three reference APIs."""
    # 0. Update or initialize state
    config = (UI / "vite.config.ts").read_text(encoding="utf-8")

    # 1. Iterate through the items
    for index, port in ((1, 8081), (2, 8082), (3, 8083)):
        assert f'"/api/{index}"' in config
        assert f"http://localhost:{port}" in config
    # 2. Validate the expected condition
    assert "server:" in config and "preview:" in config
    # 3. Validate the expected condition
    assert config.count("proxy: apiProxy") >= 2


def test_api_client_fails_over_across_three_bases_and_guards_session():
    """Verify every UI request uses the failover fetch and preserves sessions."""
    # 0. Update or initialize state
    source = (UI / "src" / "lib" / "api.ts").read_text(encoding="utf-8")

    # 1. Validate the expected condition
    assert '["/api/1", "/api/2", "/api/3"]' in source
    # 2. Validate the expected condition
    assert "VITE_API_BASES" in source
    # 3. Validate the expected condition
    assert "response.status >= 500" in source
    # 4. Validate the expected condition
    assert "activeApiIndex = index" in source
    # Only the shared helper may call the raw fetch API.
    # 5. Validate the expected condition
    assert source.count("fetch(") == 1
    # 6. Iterate through the items
    for path in (
        "/v1/auth/${path}",
        "/v1/auth/me",
        "/v1/users/validate",
        "/v1/users/search?",
        "/v1/keys",
        "/v1/commands",
        "/v1/sync?",
        "/v1/availability?",
        "/v1/status",
        "/health",
    ):
        assert f"apiFetch(`{path}" in source or f"apiFetch(`/{path.lstrip('/')}" in source, path
    # 7. Validate the expected condition
    assert "class ApiError" in source
    # 8. Update or initialize state
    app = (UI / "src" / "App.tsx").read_text(encoding="utf-8")
    # 9. Validate the expected condition
    assert "error instanceof ApiError" in app
    # 10. Validate the expected condition
    assert "error.status === 401" in app
    # Any 5xx on a command must stay retryable instead of parking the outbox.
    # 11. Validate the expected condition
    assert "response.code >= 500" in app
    # 12. Validate the expected condition
    assert 'state: "503 Retry"' in app


def test_built_ui_bundle_contains_all_three_api_bases():
    """Verify the tracked production build uses the failover bases."""
    # 0. Update or initialize state
    assets = UI / "dist" / "assets"
    # 1. Update or initialize state
    bundle_path = next(assets.glob("index-*.js"))
    # 2. Update or initialize state
    bundle = bundle_path.read_text(encoding="utf-8")
    # 3. Validate the expected condition
    assert '"/api/1"' in bundle and '"/api/2"' in bundle and '"/api/3"' in bundle
    # 4. Update or initialize state
    html = (UI / "dist" / "index.html").read_text(encoding="utf-8")
    # 5. Validate the expected condition
    assert bundle_path.name in html
