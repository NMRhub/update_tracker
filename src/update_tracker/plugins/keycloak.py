import re

import requests
import urllib3

from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus

CLUSTER_SIZE = re.compile(r'^vendor_cluster_size\{[^}]*cache_manager="keycloak"[^}]*\}\s+([0-9.eE+-]+)\s*$',
                          re.MULTILINE)


def get(server: str, path: str, settings: dict) -> requests.Response:
    url = f"https://{server}:{settings['port']}/{path}"
    response = requests.get(url, timeout=settings['timeout seconds'], verify=False)
    response.raise_for_status()
    return response


def server_good(server: str, settings: dict) -> bool:
    """True if /health reports UP and /metrics reports the expected keycloak cluster size."""
    try:
        health = get(server, 'health', settings).json()
        metrics = get(server, 'metrics', settings).text
    except (requests.RequestException, ValueError) as e:
        update_tracker_logger.error(f"keycloak: {server}: {e}")
        return False
    if health.get('status') != 'UP':
        update_tracker_logger.warning(f"keycloak: {server}: health not UP: {health}")
        return False
    sizes = [float(s) for s in CLUSTER_SIZE.findall(metrics)]
    if not sizes or any(s != settings['expected nodes'] for s in sizes):
        update_tracker_logger.warning(f"keycloak: {server}: cluster size {sizes}, "
                                      f"expected {settings['expected nodes']}")
        return False
    return True


def status(config: PluginConfig) -> PluginStatus:
    servers = config.config['servers']
    # Check every server (no short circuit) so each problem is logged.
    results = [server_good(s, config.config) for s in servers]
    if not all(results):
        return PluginStatus(list(servers))
    # Good: allow one server needing update (if any) to proceed.
    allowed = next((s for s in servers if s in config.state), None)
    return PluginStatus([s for s in servers if s != allowed])
