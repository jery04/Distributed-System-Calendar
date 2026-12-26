"""Static regression checks for the UI multi-API failover wiring."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
UI = REPO_ROOT / "ui"


def test_vite_proxy_exposes_all_three_apis_for_dev_and_preview():
    """Verify the UI proxies /api/1..3 to the three reference APIs."""
    config = (UI / "vite.config.ts").read_text(encoding="utf-8")

    for index, port in ((1, 8081), (2, 8082), (3, 8083)):
        assert f'"/api/{index}"' in config
        assert f"http://localhost:{port}" in config
    assert "server:" in config and "preview:" in config
    assert config.count("proxy: apiProxy") >= 2


def test_api_client_fails_over_across_three_bases_and_guards_session():
    """Verify every UI request uses the failover fetch and preserves sessions."""
    source = (UI / "src" / "lib" / "api.ts").read_text(encoding="utf-8")

    assert '["/api/1", "/api/2", "/api/3"]' in source
    assert "VITE_API_BASES" in source
    assert "response.status >= 500" in source
    assert "activeApiIndex = index" in source
    # Only the shared helper may call the raw fetch API.
    assert source.count("fetch(") == 1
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
    assert "class ApiError" in source
    app = (UI / "src" / "App.tsx").read_text(encoding="utf-8")
    assert "error instanceof ApiError" in app
    assert "error.status === 401" in app
    # Any 5xx on a command must stay retryable instead of parking the outbox.
    assert "response.code >= 500" in app
    assert 'state: "503 Retry"' in app


def test_built_ui_bundle_contains_all_three_api_bases():
    """Verify the tracked production build uses the failover bases."""
    assets = UI / "dist" / "assets"
    bundle_path = next(assets.glob("index-*.js"))
    bundle = bundle_path.read_text(encoding="utf-8")
    assert '"/api/1"' in bundle and '"/api/2"' in bundle and '"/api/3"' in bundle
    html = (UI / "dist" / "index.html").read_text(encoding="utf-8")
    assert bundle_path.name in html
