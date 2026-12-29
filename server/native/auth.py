"""Shared-secret authentication for internal replica and cluster endpoints."""

import hmac  # Imports hmac for implementation support
import os  # Imports os for implementation support
from dataclasses import dataclass  # Imports dataclass from dataclasses for implementation support
from typing import Mapping, Optional  # Imports Mapping, Optional from typing for implementation support

INTERNAL_TOKEN_HEADER = "X-SDCAL-Internal-Token"
ENV_INTERNAL_TOKEN = "SDCAL_INTERNAL_TOKEN"
ENV_INTERNAL_DEV_MODE = "SDCAL_INTERNAL_DEV_MODE"


@dataclass(frozen=True)
class InternalAuth:
    """Policy deciding whether an internal request carries the shared secret."""

    # 0. Update or initialize typed state
    token: Optional[str]
    # 1. Update or initialize typed state
    dev_mode: bool = False

    @classmethod
    # 2. Define a supporting implementation
    def dev(cls) -> "InternalAuth":
        """Build the explicit unauthenticated development policy."""
        # 0. Return the prepared result
        return cls(token=None, dev_mode=True)

    # 3. Define a supporting implementation
    def accepts(self, presented: Optional[str]) -> Optional[int]:
        """Return ``None`` when accepted, otherwise the HTTP rejection status."""
        # 0. Apply conditional handling
        if self.dev_mode and self.token is None:
            return None
        # 1. Apply conditional handling
        if presented is None or presented == "":
            return 401
        # 2. Apply conditional handling
        if self.token is None:
            return 403
        # 3. Update or initialize state
        presented_bytes = presented.encode("utf-8", "surrogatepass")
        # 4. Update or initialize state
        expected_bytes = self.token.encode("utf-8", "surrogatepass")
        # 5. Apply conditional handling
        if not hmac.compare_digest(presented_bytes, expected_bytes):
            return 403
        # 6. Return the prepared result
        return None


def normalize_internal_token(token: Optional[str]) -> Optional[str]:
    """Trim a configured shared secret and treat blank values as absent."""
    # 0. Apply conditional handling
    if token is None:
        return None
    # 1. Update or initialize state
    stripped = token.strip()
    # 2. Return the prepared result
    return stripped or None


def resolve_internal_auth(
    environ: Optional[Mapping[str, str]] = None,
) -> InternalAuth:
    """Resolve the internal auth policy, refusing an implicit open surface."""
    # 0. Update or initialize state
    env = os.environ if environ is None else environ
    # 1. Update or initialize state
    token = normalize_internal_token(env.get(ENV_INTERNAL_TOKEN))
    # 2. Apply conditional handling
    if token is not None:
        return InternalAuth(token=token)
    # 3. Update or initialize state
    dev_mode = str(env.get(ENV_INTERNAL_DEV_MODE, "")).strip().lower()
    # 4. Apply conditional handling
    if dev_mode in ("1", "true", "yes", "on"):
        return InternalAuth.dev()
    # 5. Report the error condition
    raise ValueError(
        "raft: SDCAL_INTERNAL_TOKEN is required unless "
        "SDCAL_INTERNAL_DEV_MODE=1 is explicitly enabled"
    )
