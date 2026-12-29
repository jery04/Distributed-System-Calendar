"""Exclusive file lock that prevents two writers on one replica database."""

import errno  # Imports errno for implementation support
import os  # Imports os for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Optional  # Imports Optional from typing for implementation support

try:
    import fcntl  # Imports fcntl for implementation support
except ImportError:  # pragma: no cover - Windows uses msvcrt instead
    fcntl = None

try:
    import msvcrt  # Imports msvcrt for implementation support
except ImportError:  # pragma: no cover - POSIX uses fcntl instead
    msvcrt = None


class DatabaseLockError(RuntimeError):
    """Raised when a replica database is already owned by another process."""


class DatabaseLock:
    """Hold an exclusive advisory lock on a sidecar ``n*.db.lock`` file."""

    # 0. Define a supporting implementation
    def __init__(self, path: Path) -> None:
        """Initialize the lock for the supplied sidecar path."""
        # 0. Update or initialize state
        self.path = Path(path)
        # 1. Update or initialize typed state
        self._fd: Optional[int] = None

    @property
    # 1. Define a supporting implementation
    def locked(self) -> bool:
        """Return whether this instance currently holds the lock."""
        # 0. Return the prepared result
        return self._fd is not None

    # 2. Define a supporting implementation
    def acquire(self) -> None:
        """Acquire the lock without waiting, or raise ``DatabaseLockError``."""
        # 0. Apply conditional handling
        if self._fd is not None:
            return
        # 1. Apply conditional handling
        if fcntl is None and msvcrt is None:
            raise DatabaseLockError(
                "raft: exclusive database locking requires fcntl or msvcrt"
            )
        # 2. Execute the operation
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # 3. Update or initialize state
        descriptor = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o600)
        # 4. Handle guarded operations and failures
        try:
            if fcntl is not None:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                self._lock_windows(descriptor)
        except BlockingIOError as exc:
            os.close(descriptor)
            raise DatabaseLockError(
                f"raft: database is already locked: {self.path}"
            ) from exc
        except OSError as exc:
            os.close(descriptor)
            if exc.errno in (errno.EACCES, errno.EDEADLK):
                raise DatabaseLockError(
                    f"raft: database is already locked: {self.path}"
                ) from exc
            raise DatabaseLockError(
                f"raft: could not lock database {self.path}: {exc}"
            ) from exc
        except DatabaseLockError:
            os.close(descriptor)
            raise
        # 5. Update or initialize state
        self._fd = descriptor

    # 3. Define a supporting implementation
    def _lock_windows(self, descriptor: int) -> None:
        """Lock the first byte with msvcrt on Windows."""
        # 0. Validate the expected condition
        assert msvcrt is not None
        # 1. Apply conditional handling
        if os.fstat(descriptor).st_size == 0:
            os.write(descriptor, b"\0")
        # 2. Execute the operation
        os.lseek(descriptor, 0, os.SEEK_SET)
        # 3. Execute the operation
        msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)

    # 4. Define a supporting implementation
    def release(self) -> None:
        """Release the lock and close its file descriptor."""
        # 0. Update or initialize state
        descriptor = self._fd
        # 1. Apply conditional handling
        if descriptor is None:
            return
        # 2. Update or initialize state
        self._fd = None
        # 3. Handle guarded operations and failures
        try:
            if fcntl is not None:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            elif msvcrt is not None:
                os.lseek(descriptor, 0, os.SEEK_SET)
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
        finally:
            os.close(descriptor)

    # 5. Define a supporting implementation
    def __enter__(self) -> "DatabaseLock":
        """Acquire the lock when entering a context."""
        # 0. Execute the operation
        self.acquire()
        # 1. Return the prepared result
        return self

    # 6. Define a supporting implementation
    def __exit__(self, *exc_info: object) -> None:
        """Release the lock when leaving a context."""
        # 0. Execute the operation
        self.release()
