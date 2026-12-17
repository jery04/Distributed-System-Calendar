"""Shared-secret authentication for internal replica and cluster endpoints."""

import hmac
import os
from dataclasses import dataclass
from typing import Mapping, Optional

INTERNAL_TOKEN_HEADER = "X-SDCAL-Internal-Token"
ENV_INTERNAL_TOKEN = "SDCAL_INTERNAL_TOKEN"
ENV_INTERNAL_DEV_MODE = "SDCAL_INTERNAL_DEV_MODE"


@dataclass(frozen=True)
class InternalAuth:
    """Policy deciding whether an internal request carries the shared secret."""

    token: Optional[str]
    dev_mode: bool = False

    @classmethod
    def dev(cls) -> "InternalAuth":
        """Build the explicit unauthenticated development policy."""
        return cls(token=None, dev_mode=True)

    def accepts(self, presented: Optional[str]) -> Optional[int]:
        """Return ``None`` when accepted, otherwise the HTTP rejection status."""
        if self.dev_mode and self.token is None:
            return None
        if presented is None or presented == "":
            return 401
        if self.token is None:
            return 403
        presented_bytes = presented.encode("utf-8", "surrogatepass")
        expected_bytes = self.token.encode("utf-8", "surrogatepass")
        if not hmac.compare_digest(presented_bytes, expected_bytes):
            return 403
        return None


def normalize_internal_token(token: Optional[str]) -> Optional[str]:
    """Trim a configured shared secret and treat blank values as absent."""
    if token is None:
        return None
    stripped = token.strip()
    return stripped or None


def resolve_internal_auth(
    environ: Optional[Mapping[str, str]] = None,
) -> InternalAuth:
    """Resolve the internal auth policy, refusing an implicit open surface."""
    env = os.environ if environ is None else environ
    token = normalize_internal_token(env.get(ENV_INTERNAL_TOKEN))
    if token is not None:
        return InternalAuth(token=token)
    dev_mode = str(env.get(ENV_INTERNAL_DEV_MODE, "")).strip().lower()
    if dev_mode in ("1", "true", "yes", "on"):
        return InternalAuth.dev()
    raise ValueError(
        "raft: SDCAL_INTERNAL_TOKEN is required unless "
        "SDCAL_INTERNAL_DEV_MODE=1 is explicitly enabled"
    )
