"""FreeIPA cluster plugin (tested against IPA 4.13.4, API 2.257).

Allows one node at a time to be updated, and only while every node is healthy:
  * each server answers an authenticated JSON-RPC ``ping``
  * every server sees ``expected nodes`` servers in ``server_find``
  * replication topology is in order for the ``domain`` and ``ca`` suffixes

Config keys: servers, port (default 443), timeout seconds, expected nodes,
account (user, password), verify tls (default false).
"""
import requests
import urllib3

from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus, one_at_a_time

API_VERSION = '2.257'
SUFFIXES = ('domain', 'ca')

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def login(server: str, settings: dict) -> requests.Session:
    """Return a session authenticated against one specific server."""
    port = settings.get('port', 443)
    # IPA's CSRF check requires Referer == https://<fqdn>/ipa with no default port.
    host = server if port == 443 else f"{server}:{port}"
    base = f"https://{host}/ipa"
    session = requests.Session()
    session.verify = settings.get('verify tls', False)
    session.headers.update({'Referer': base, 'Accept': 'application/json'})
    response = session.post(f"{base}/session/login_password",
                            data={'user': settings['account']['user'],
                                  'password': settings['account']['password']},
                            headers={'Accept': 'text/plain',
                                     'Content-Type': 'application/x-www-form-urlencoded'},
                            timeout=settings['timeout seconds'])
    if not response.ok:
        # IPA explains login failures in a header (e.g. invalid-password, password-expired).
        reason = response.headers.get('X-IPA-Rejection-Reason', 'unknown')
        raise ValueError(f"login failed: HTTP {response.status_code}, reason {reason}")
    session.base = base  # type: ignore[attr-defined]
    return session


def call(session: requests.Session, method: str, args: list, options: dict, settings: dict):
    """Invoke an IPA JSON-RPC method and return its ``result`` member."""
    payload = {'method': method,
               'params': [args, {**options, 'version': API_VERSION}]}
    response = session.post(f"{session.base}/session/json",  # type: ignore[attr-defined]
                            json=payload,
                            headers={'Content-Type': 'application/json'},
                            timeout=settings['timeout seconds'])
    response.raise_for_status()
    body = response.json()
    if body.get('error'):
        raise ValueError(f"{method}: {body['error']}")
    return body['result']


def server_problem(server: str, settings: dict) -> str | None:
    """None if the server is healthy, otherwise a description of the problem."""
    try:
        session = login(server, settings)
        call(session, 'ping', [], {}, settings)
        found = call(session, 'server_find', [], {'sizelimit': 0}, settings)
        count = found.get('count', len(found.get('result', [])))
        if count != settings['expected nodes']:
            update_tracker_logger.warning(f"freeipa: {server}: sees {count} servers, "
                                          f"expected {settings['expected nodes']}")
            return f"{server}: sees {count} servers, expected {settings['expected nodes']}"
        for suffix in SUFFIXES:
            verify = call(session, 'topologysuffix_verify', [suffix], {}, settings)['result']
            if not verify.get('in_order', False):
                update_tracker_logger.warning(f"freeipa: {server}: topology {suffix} not in order: {verify}")
                return f"{server}: topology {suffix} not in order"
    except (requests.RequestException, ValueError, KeyError) as e:
        update_tracker_logger.error(f"freeipa: {server}: {e}")
        return f"{server}: {e}"
    return None


def status(config: PluginConfig) -> PluginStatus:
    servers = config.config['servers']
    # Check every server (no short circuit) so each problem is logged.
    problems = [p for p in (server_problem(s, config.config) for s in servers) if p]
    if problems:
        reason = '; '.join(problems)
        return PluginStatus(list(servers), {s: reason for s in servers})
    # Healthy: allow exactly one server needing update (if any) to proceed.
    hold, reasons = one_at_a_time(servers, config.state)
    return PluginStatus(hold, reasons)
