import requests
import urllib3

from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus, one_at_a_time

# The servers' certificate can't be verified; accept it.
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def cluster_problem(server: str, settings: dict) -> str | None:
    """Query one server's _cluster/health. Return None if green with the expected
    node and data node counts, otherwise a description of the problem."""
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
        return f"cannot query cluster health on {server}: {e}"
    healthy = (health.get('status') == 'green'
               and health.get('number_of_nodes') == expected_nodes
               and health.get('number_of_data_nodes') == expected_nodes)
    if not healthy:
        update_tracker_logger.warning(f"opensearch: cluster not healthy: {health}")
        return (f"cluster not healthy: status={health.get('status')}, "
                f"nodes={health.get('number_of_nodes')}, "
                f"data nodes={health.get('number_of_data_nodes')}, expected {expected_nodes}")
    return None


def dashboard_problem(host: str, settings: dict, account: dict) -> str | None:
    """None if the dashboard at host answers /api/status with success, else the problem."""
    url = f"http://{host}:{settings['port']}/api/status"
    try:
        response = requests.get(url, auth=(account['user'], account['password']),
                                timeout=settings['timeout seconds'], verify=False)
        response.raise_for_status()
    except requests.RequestException as e:
        update_tracker_logger.error(f"opensearch: {url}: {e}")
        return f"dashboard {host} offline: {e}"
    return None


def status(config: PluginConfig) -> PluginStatus:
    servers = config.config['servers']
    # Any one server can speak for the cluster; use the first that answers
    # so a single node being down doesn't blind the check.
    problems = []
    for server in servers:
        problem = cluster_problem(server, config.config)
        if problem is None or not problem.startswith('cannot query'):
            break
        problems.append(problem)
    else:
        problem = "no cluster node answered health query: " + '; '.join(problems)

    if problem is None:
        hold, reasons = one_at_a_time(servers, config.state)
    else:
        hold, reasons = list(servers), {s: problem for s in servers}

    dashboard = config.config['opendashboard']
    dashboard_servers = dashboard['servers']
    # Both dashboard servers and the keepalived address must be online.
    hosts = dashboard_servers + dashboard['keepalived']
    # Check every host (no short circuit) so each problem is logged.
    dash_problems = [p for p in (dashboard_problem(h, dashboard, config.config['account'])
                                 for h in hosts) if p]
    if dash_problems:
        dash_hold = list(dashboard_servers)
        dash_reasons = {s: '; '.join(dash_problems) for s in dashboard_servers}
    else:
        dash_hold, dash_reasons = one_at_a_time(dashboard_servers, config.state)
    return PluginStatus(hold + dash_hold, {**reasons, **dash_reasons})
