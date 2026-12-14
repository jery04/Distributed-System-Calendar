"""Exclusive file lock that prevents two writers on one replica database."""

import os
from pathlib import Path
from typing import Optional

try:
    import fcntl
except ImportError:  # pragma: no cover - native deployment runs on Linux
    fcntl = None


class DatabaseLockError(RuntimeError):
    """Raised when a replica database is already owned by another process."""


class DatabaseLock:
    """Hold an exclusive advisory lock on a sidecar ``n*.db.lock`` file."""

    def __init__(self, path: Path) -> None:
        """Initialize the lock for the supplied sidecar path."""
        self.path = Path(path)
        self._fd: Optional[int] = None

    @property
    def locked(self) -> bool:
        """Return whether this instance currently holds the lock."""
        return self._fd is not None

    def acquire(self) -> None:
        """Acquire the lock without waiting, or raise ``DatabaseLockError``."""
        if self._fd is not None:
            return
        if fcntl is None:
            raise DatabaseLockError(
                "raft: exclusive database locking requires fcntl"
            )
        self.path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(descriptor)
            raise DatabaseLockError(
                f"raft: database is already locked: {self.path}"
            ) from exc
        except OSError as exc:
            os.close(descriptor)
            raise DatabaseLockError(
                f"raft: could not lock database {self.path}: {exc}"
            ) from exc
        self._fd = descriptor

    def release(self) -> None:
        """Release the lock and close its file descriptor."""
        descriptor = self._fd
        if descriptor is None:
            return
        self._fd = None
        try:
            if fcntl is not None:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    def __enter__(self) -> "DatabaseLock":
        """Acquire the lock when entering a context."""
        self.acquire()
        return self

    def __exit__(self, *exc_info: object) -> None:
        """Release the lock when leaving a context."""
        self.release()
