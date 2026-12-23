import pretty_subprocess
from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus


def dns_answering(server: str, settings: dict) -> bool:
    """True if server answers a DNS query for settings['query name']."""
    h = settings['query name']
    try:
        pretty_subprocess.run(('/usr/bin/dig','+short',f"@{server}",h),capture_output=True,check=True)
    except Exception:
        update_tracker_logger.exception(f"{h} query on {server}")
        return False
    return True


def status(config: PluginConfig) -> PluginStatus:
    servers = config.config['servers']
    needing_update = [s for s in servers if s in config.state]
    if not needing_update:
        return PluginStatus([])
    # Allow one server at a time, and only if every other server is answering.
    allowed = needing_update[0]
    others = [s for s in servers if s != allowed]
    # Check every other server (no short circuit) so each problem is logged.
    failed = [s for s in others if not dns_answering(s, config.config)]
    if not failed:
        return PluginStatus(others, {s: f"only one server at a time; {allowed} goes first"
                                     for s in others})
    reason = f"DNS query for {config.config['query name']} not answered by {', '.join(failed)}"
    return PluginStatus(list(servers), {s: reason for s in servers})
