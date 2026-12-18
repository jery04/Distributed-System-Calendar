"""Named timeout profiles for local, LAN and WAN Raft deployments."""

import math
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping


@dataclass(frozen=True)
class TimeoutProfile:
    """Validated timings shared by one replica's tick, timer and transport."""

    name: str
    tick_interval: float
    heartbeat_interval: float
    transport_timeout: float
    election_timeout_low: float
    election_timeout_high: float
    failure_cooldown: float


def _positive(value: Any, field: str) -> float:
    """Validate one finite positive timing."""
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f"raft: {field} must be positive")
    return float(value)


def _non_negative(value: Any, field: str) -> float:
    """Validate one finite non-negative timing."""
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not math.isfinite(value)
        or value < 0
    ):
        raise ValueError(f"raft: {field} must not be negative")
    return float(value)


def validate_timeout_profile(profile: TimeoutProfile) -> TimeoutProfile:
    """Validate a profile's timing relationships before it is applied."""
    if not isinstance(profile.name, str) or not profile.name.strip():
        raise ValueError("raft: timeout profile name is required")
    tick = _positive(profile.tick_interval, "tick interval")
    heartbeat = _positive(
        profile.heartbeat_interval, "heartbeat interval"
    )
    transport = _positive(
        profile.transport_timeout, "transport timeout"
    )
    low = _positive(profile.election_timeout_low, "election timeout low")
    high = _positive(profile.election_timeout_high, "election timeout high")
    cooldown = _non_negative(
        profile.failure_cooldown, "transport failure cooldown"
    )
    if high <= low:
        raise ValueError(
            "raft: election timeout high must be greater than low"
        )
    if low <= 3.0 * heartbeat:
        raise ValueError(
            "raft: election timeout low must exceed at least 3 "
            "heartbeat intervals (heartbeats)"
        )
    if low <= transport:
        raise ValueError(
            "raft: election timeout low must exceed the transport timeout"
        )
    return TimeoutProfile(
        name=profile.name,
        tick_interval=tick,
        heartbeat_interval=heartbeat,
        transport_timeout=transport,
        election_timeout_low=low,
        election_timeout_high=high,
        failure_cooldown=cooldown,
    )


TIMEOUT_PROFILES: Mapping[str, TimeoutProfile] = MappingProxyType(
    {
        "local": validate_timeout_profile(
            TimeoutProfile(
                name="local",
                tick_interval=0.05,
                heartbeat_interval=0.05,
                transport_timeout=0.1,
                election_timeout_low=0.5,
                election_timeout_high=1.5,
                failure_cooldown=0.5,
            )
        ),
        "lan": validate_timeout_profile(
            TimeoutProfile(
                name="lan",
                tick_interval=0.05,
                heartbeat_interval=0.10,
                transport_timeout=0.3,
                election_timeout_low=1.5,
                election_timeout_high=3.0,
                failure_cooldown=1.0,
            )
        ),
        "wan": validate_timeout_profile(
            TimeoutProfile(
                name="wan",
                tick_interval=0.05,
                heartbeat_interval=0.25,
                transport_timeout=1.0,
                election_timeout_low=3.0,
                election_timeout_high=6.0,
                failure_cooldown=2.0,
            )
        ),
    }
)


def get_timeout_profile(name: Any) -> TimeoutProfile:
    """Return a named profile or raise for an unknown profile."""
    if not isinstance(name, str) or name not in TIMEOUT_PROFILES:
        raise ValueError(
            "raft: profile must be one of "
            + ", ".join(TIMEOUT_PROFILES)
        )
    return TIMEOUT_PROFILES[name]
