import re

import requests
import urllib3

from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus, one_at_a_time

CLUSTER_SIZE = re.compile(r'^vendor_cluster_size\{[^}]*cache_manager="keycloak"[^}]*\}\s+([0-9.eE+-]+)\s*$',
                          re.MULTILINE)


def get(server: str, path: str, settings: dict) -> requests.Response:
    url = f"https://{server}:{settings['port']}/{path}"
    response = requests.get(url, timeout=settings['timeout seconds'], verify=False)
    response.raise_for_status()
    return response


def server_problem(server: str, settings: dict) -> str | None:
    """None if /health reports UP and /metrics reports the expected keycloak cluster size,
    otherwise a description of the problem."""
    try:
        health = get(server, 'health', settings).json()
        metrics = get(server, 'metrics', settings).text
    except (requests.RequestException, ValueError) as e:
        update_tracker_logger.error(f"keycloak: {server}: {e}")
        return f"{server}: cannot query health/metrics: {e}"
    if health.get('status') != 'UP':
        update_tracker_logger.warning(f"keycloak: {server}: health not UP: {health}")
        return f"{server}: health not UP: {health.get('status')}"
    sizes = [float(s) for s in CLUSTER_SIZE.findall(metrics)]
    if not sizes or any(s != settings['expected nodes'] for s in sizes):
        update_tracker_logger.warning(f"keycloak: {server}: cluster size {sizes}, "
                                      f"expected {settings['expected nodes']}")
        return f"{server}: cluster size {sizes}, expected {settings['expected nodes']}"
    return None


def status(config: PluginConfig) -> PluginStatus:
    servers = config.config['servers']
    # Check every server (no short circuit) so each problem is logged.
    problems = [p for p in (server_problem(s, config.config) for s in servers) if p]
    if problems:
        reason = '; '.join(problems)
        return PluginStatus(list(servers), {s: reason for s in servers})
    # Good: allow one server needing update (if any) to proceed.
    hold, reasons = one_at_a_time(servers, config.state)
    return PluginStatus(hold, reasons)
