import configparser
import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


@dataclass
class AnsibleInfo:
    account: str
    keyfile: Path
    inventory: list[str]


def _collect_hosts(data: dict, group_name: str, visited: set) -> list[str]:
    """Recursively collect all hosts from a group and its children."""
    if group_name in visited:
        return []
    visited.add(group_name)
    group = data.get(group_name, {})
    hosts = list(group.get('hosts', []))
    for child in group.get('children', []):
        hosts.extend(_collect_hosts(data, child, visited))
    return hosts


def query_ansible(config: Path, names: Iterable[str]) -> AnsibleInfo:
    """
    List hosts for the given inventory/group names using ansible-inventory CLI.
    """
    ansible_config = configparser.ConfigParser()
    ansible_config.read(config)

    inventory_path = ansible_config.get('defaults', 'inventory', fallback='/etc/ansible/hosts')
    inventory_path = Path(inventory_path)
    if not inventory_path.is_absolute():
        inventory_path = config.parent / inventory_path

    remote_user = ansible_config.get('defaults', 'remote_user', fallback='root')
    private_key_file = ansible_config.get('defaults', 'private_key_file', fallback='')

    env = {**os.environ, 'ANSIBLE_CONFIG': str(config)}
    result = subprocess.run(
        ['ansible-inventory', '--list', '-i', str(inventory_path)],
        capture_output=True, text=True, env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(f"ansible-inventory failed: {result.stderr}")

    data = json.loads(result.stdout)
    hostvars = data.get('_meta', {}).get('hostvars', {})

    combined: dict[str, None] = {}
    for name in names:
        for host in _collect_hosts(data, name, set()):
            combined[host] = None

    host_list = list(combined.keys())

    if host_list:
        sample_vars = hostvars.get(host_list[0], {})
        remote_user = sample_vars.get('ansible_user') or sample_vars.get('ansible_ssh_user') or remote_user
        private_key_file = sample_vars.get('ansible_ssh_private_key_file') or private_key_file

    if private_key_file:
        private_key_path = Path(private_key_file)
        if not private_key_path.is_absolute():
            private_key_path = config.parent / private_key_file
    else:
        private_key_path = Path()

    return AnsibleInfo(
        account=remote_user,
        keyfile=private_key_path,
        inventory=host_list
    )
