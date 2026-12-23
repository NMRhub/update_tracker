from typing import NamedTuple

class PluginConfig(NamedTuple):
    config: dict
    state: list[str] # list of servers needing update


class PluginStatus(NamedTuple):
    hold: list[str] # list of servers should not be updated now
    reasons: dict[str, str] = {}  # server -> why it is held (optional, but please provide)


def one_at_a_time(servers: list[str], state: list[str]) -> tuple[list[str], dict[str, str]]:
    """Hold every server except the first one needing update (if any).
    Returns (hold, reasons)."""
    allowed = next((s for s in servers if s in state), None)
    hold = [s for s in servers if s != allowed]
    reason = (f"only one node may be updated at a time; {allowed} goes first" if allowed
              else "no node in this group needs update")
    return hold, {s: reason for s in hold}

#
# Plugins must have signature
# def status(config:PluginConfig) -> PluginStatus
#
# PluginStatus.hold lists servers that must not be updated/rebooted now;
# PluginStatus.reasons maps each held server to a human readable reason.
