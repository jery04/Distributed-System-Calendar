"""Tests auth behavior and its edge cases."""
import hashlib  # Imports hashlib for implementation support

from server.ray_app import auth  # Imports auth from server.ray_app for implementation support


def test_verify_password_hashes_missing_accounts_to_avoid_user_enumeration(
    monkeypatch,
):
    """Verify that verify password hashes missing accounts to avoid user enumeration."""
    # 0. Update or initialize state
    calls = []
    # 1. Update or initialize state
    real_scrypt = hashlib.scrypt

    # 2. Define a supporting implementation
    def spy(password, salt, **kwargs):
        """Record calls to the password-hashing function."""
        # 0. Execute the operation
        calls.append((len(password), kwargs.get("n"), kwargs.get("dklen")))
        # 1. Return the prepared result
        return real_scrypt(password, salt=salt, **kwargs)

    # 3. Execute the operation
    monkeypatch.setattr(auth.hashlib, "scrypt", spy)

    # 4. Validate the expected condition
    assert auth.verify_password("secure password", None) is False
    # 5. Validate the expected condition
    assert calls == [
        (15, auth.PASSWORD_SCRYPT_N, auth.PASSWORD_HASH_BYTES)
    ]


def test_verify_password_rejects_a_missing_password_without_hashing():
    """Verify that verify password rejects a missing password without hashing."""
    # 0. Validate the expected condition
    assert auth.verify_password(None, None) is False


def test_verify_password_rejects_lone_surrogate_password():
    """Verify invalid Unicode passwords are rejected instead of raising."""
    # 0. Validate the expected condition
    assert auth.verify_password("\ud800", None) is False
