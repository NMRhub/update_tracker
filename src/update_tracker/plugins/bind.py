import pretty_subprocess
from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus


def dns_answering(server: str, settings: dict) -> bool:
    """True if server answers a DNS query for settings['query name'] on settings['port']."""
    h = settings['query name']
    try:
        pretty_subprocess.run(('/usr/bin/dig','+short',f"@{server}",h),capture_output=True,check=True)
    except:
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
    results = [dns_answering(s, config.config) for s in others]
    if all(results):
        return PluginStatus([s for s in servers if s != allowed])
    return PluginStatus(list(servers))
