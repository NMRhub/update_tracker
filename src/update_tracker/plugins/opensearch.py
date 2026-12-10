import requests
import urllib3

from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus

# The servers' certificate can't be verified; accept it.
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def cluster_healthy(server: str, settings: dict) -> bool:
    """Query one server's _cluster/health; True if green with the expected node and data node counts."""
    account = settings['account']
    expected_nodes = settings['expected nodes']
    url = f"https://{server}:{settings['port']}/_cluster/health"
    try:
        response = requests.get(url, auth=(account['user'], account['password']),
                                timeout=settings['timeout seconds'], verify=False)
        response.raise_for_status()
        health = response.json()
    except (requests.RequestException, ValueError) as e:
        update_tracker_logger.error(f"opensearch: {url}: {e}")
        return False
    healthy = (health.get('status') == 'green'
               and health.get('number_of_nodes') == expected_nodes
               and health.get('number_of_data_nodes') == expected_nodes)
    if not healthy:
        update_tracker_logger.warning(f"opensearch: cluster not healthy: {health}")
    return healthy


def dashboard_online(host: str, settings: dict, account: dict) -> bool:
    """True if the dashboard at host answers /api/status with success."""
    url = f"http://{host}:{settings['port']}/api/status"
    try:
        response = requests.get(url, auth=(account['user'], account['password']),
                                timeout=settings['timeout seconds'], verify=False)
        response.raise_for_status()
    except requests.RequestException as e:
        update_tracker_logger.error(f"opensearch: {url}: {e}")
        return False
    return True


def hold_all_but_one(servers: list[str], state: list[str]) -> list[str]:
    """Hold every server except the first one needing update (if any)."""
    allowed = next((s for s in servers if s in state), None)
    return [s for s in servers if s != allowed]


def status(config: PluginConfig) -> PluginStatus:
    servers = config.config['servers']
    # Any one server speaks for the cluster.
    if cluster_healthy(servers[0], config.config):
        hold = hold_all_but_one(servers, config.state)
    else:
        hold = list(servers)

    dashboard = config.config['opendashboard']
    dashboard_servers = dashboard['servers']
    # Both dashboard servers and the keepalived address must be online.
    hosts = dashboard_servers + dashboard['keepalived']
    # Check every host (no short circuit) so each problem is logged.
    results = [dashboard_online(h, dashboard, config.config['account']) for h in hosts]
    if all(results):
        hold += hold_all_but_one(dashboard_servers, config.state)
    else:
        hold += dashboard_servers
    return PluginStatus(hold)
