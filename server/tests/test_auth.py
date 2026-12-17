"""Tests auth behavior and its edge cases."""
import hashlib

from server.ray_app import auth


def test_verify_password_hashes_missing_accounts_to_avoid_user_enumeration(
    monkeypatch,
):
    """Verify that verify password hashes missing accounts to avoid user enumeration."""
    calls = []
    real_pbkdf2 = hashlib.pbkdf2_hmac

    def spy(name, password, salt, iterations):
        """Record calls to the password-hashing function."""
        calls.append((name, iterations))
        return real_pbkdf2(name, password, salt, iterations)

    monkeypatch.setattr(auth.hashlib, "pbkdf2_hmac", spy)

    assert auth.verify_password("secure password", None) is False
    assert calls == [("sha256", auth.PASSWORD_ITERATIONS)]


def test_verify_password_rejects_a_missing_password_without_hashing():
    """Verify that verify password rejects a missing password without hashing."""
    assert auth.verify_password(None, None) is False


def test_verify_password_rejects_lone_surrogate_password():
    """Verify invalid Unicode passwords are rejected instead of raising."""
    assert auth.verify_password("\ud800", None) is False
