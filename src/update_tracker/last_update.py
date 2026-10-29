import concurrent.futures
import datetime
import re
import subprocess
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from update_tracker import SshUser, update_tracker_logger


@dataclass
class KernelStatus:
    needs_reboot: bool | None
    available: bool | None
    ubuntu_version: str | None = None
    os_name: str | None = None        # e.g. "Rocky Linux 9.2" for non-Ubuntu
    last_update: datetime.date | None = None  # from dnf/yum history for RHEL-like systems


@dataclass
class LastUpdate:
    update: datetime.date | None
    kernel_needs_reboot: bool | None = field(default=None)
    kernel_available: bool | None = field(default=None)
    ubuntu_version: str | None = field(default=None)
    os_name: str | None = field(default=None)  # set for non-Ubuntu systems


class UpdateChecker:
    _REMOTE_SCRIPT = '/tmp/_check_kernel.py'
    _KERNEL_SCRIPT = """\
import datetime, re, subprocess, sys

try:
    with open('/etc/os-release') as f:
        content = f.read()
    os_info = {}
    for line in content.splitlines():
        if '=' in line:
            k, _, v = line.partition('=')
            os_info[k] = v.strip('"')
except FileNotFoundError:
    print('other:0:0:Unknown')
    sys.exit(0)

id_ = os_info.get('ID', '').lower()
id_like = os_info.get('ID_LIKE', '').lower()
name = os_info.get('NAME', 'Unknown')
version_id = os_info.get('VERSION_ID', '')
current = subprocess.run(['uname', '-r'], capture_output=True, text=True).stdout.strip()

is_ubuntu = 'ubuntu' in id_
is_rhel_like = any(x in id_ + ' ' + id_like for x in ('rhel', 'centos', 'fedora', 'rocky', 'almalinux'))

if is_ubuntu:
    dpkg = subprocess.run(['dpkg', '-l', 'linux-image-[0-9]*'], capture_output=True, text=True)
    versions = [current]
    for line in dpkg.stdout.splitlines():
        if line.startswith('ii'):
            pkg = line.split()[1]
            versions.append(pkg.replace('linux-image-', ''))
    newest = sorted(set(versions), key=lambda v: tuple(int(x) for x in re.findall(r'\\d+', v)))[-1]
    needs_reboot = 1 if newest != current else 0
    subprocess.run(['apt-get', 'update', '-qq'], capture_output=True)
    apt_list = subprocess.run(['apt', 'list', '--upgradable'], capture_output=True, text=True)
    available = sum(1 for line in apt_list.stdout.splitlines() if 'linux-image' in line)
    print(f'ubuntu:{needs_reboot}:{available}:{version_id}')

elif is_rhel_like:
    rpm_out = subprocess.run(['rpm', '-q', 'kernel'], capture_output=True, text=True).stdout
    installed = [line.replace('kernel-', '') for line in rpm_out.splitlines() if line.startswith('kernel-')]
    if installed:
        newest = sorted(installed, key=lambda v: tuple(int(x) for x in re.findall(r'\\d+', v)))[-1]
        needs_reboot = 1 if newest != current else 0
    else:
        needs_reboot = 0
    dnf_check = subprocess.run(['dnf', 'check-update', 'kernel', '-q'], capture_output=True)
    available = 1 if dnf_check.returncode == 100 else 0
    last_upgrade = None
    for mgr in (['dnf', 'history', 'list'], ['yum', 'history', 'list', 'all']):
        hist = subprocess.run(mgr, capture_output=True, text=True)
        if hist.returncode == 0:
            for line in hist.stdout.splitlines():
                parts = [p.strip() for p in line.split('|')]
                if len(parts) >= 3:
                    cmd_lower = parts[1].lower()
                    date_str = parts[2][:10].strip()
                    if ('upgrade' in cmd_lower or 'update' in cmd_lower) and re.match(r'\\d{4}-\\d{2}-\\d{2}', date_str):
                        try:
                            d = datetime.date.fromisoformat(date_str)
                            if last_upgrade is None or d > last_upgrade:
                                last_upgrade = d
                        except ValueError:
                            pass
            break
    os_name = f'{name} {version_id}'.strip()
    last_str = last_upgrade.isoformat() if last_upgrade else 'none'
    print(f'rhel:{needs_reboot}:{available}:{os_name}:{last_str}')

else:
    os_name = f'{name} {version_id}'.strip()
    print(f'other:0:0:{os_name}')
"""

    def __init__(self, ssh_user: SshUser, timeout: int):
        self.subprocess_timeout = timeout + 5
        self._account = ssh_user.account
        self._ssh_opts = [
            '-i', str(ssh_user.keyfile),
            '-o', f'ConnectTimeout={timeout}',
            '-o', 'ServerAliveInterval=5',
            '-o', 'ServerAliveCountMax=3',
            '-o', 'StrictHostKeyChecking=no',
            '-o', 'UserKnownHostsFile=/dev/null',
        ]
        self.scp_base = ['scp'] + self._ssh_opts
        self._local_script: Path | None = None
        self._executor = concurrent.futures.ThreadPoolExecutor()

    def __enter__(self):
        with tempfile.NamedTemporaryFile(mode='w', suffix='.py', delete=False) as f:
            f.write(self._KERNEL_SCRIPT)
            self._local_script = Path(f.name)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._executor.shutdown(wait=False)
        if self._local_script is not None:
            self._local_script.unlink(missing_ok=True)
        return False

    def submit(self, hostname: str) -> concurrent.futures.Future:
        """Submit get_last for hostname to the thread pool and return the Future."""
        return self._executor.submit(self.get_last, hostname)

    def get_last(self, hostname: str) -> LastUpdate:
        update_tracker_logger.info(f"Sampling {hostname}")
        remote_user_host = f'{self._account}@{hostname}'
        ssh_base = ['ssh'] + self._ssh_opts + [remote_user_host]

        system_info = self._check_system(ssh_base, remote_user_host)

        if system_info.ubuntu_version is not None:
            last_upgrade_date = self._parse_apt_history(ssh_base)
        else:
            last_upgrade_date = system_info.last_update

        return LastUpdate(
            update=last_upgrade_date,
            kernel_needs_reboot=system_info.needs_reboot,
            kernel_available=system_info.available,
            ubuntu_version=system_info.ubuntu_version,
            os_name=system_info.os_name,
        )

    def _parse_apt_history(self, ssh_base: list) -> datetime.date | None:
        apt_cmd = ssh_base + ['zless /var/log/apt/history*']
        apt_result = subprocess.run(apt_cmd, capture_output=True, text=True, timeout=self.subprocess_timeout)

        if apt_result.returncode != 0:
            raise RuntimeError(f"Failed to get apt history: {apt_result.stderr}")

        last_upgrade_date = None
        lines = apt_result.stdout.splitlines()
        for i, line in enumerate(lines):
            if line.startswith('Start-Date:'):
                match = re.search(r'Start-Date:\s+(\d{4}-\d{2}-\d{2})', line)
                if match and i + 1 < len(lines):
                    next_line = lines[i + 1]
                    if 'apt-get' in next_line and 'upgrade' in next_line:
                        date_str = match.group(1)
                        current_date = datetime.datetime.strptime(date_str, '%Y-%m-%d').date()
                        if last_upgrade_date is None or current_date > last_upgrade_date:
                            last_upgrade_date = current_date
        return last_upgrade_date

    def _check_system(self, ssh_base: list, remote_user_host: str) -> KernelStatus:
        scp_cmd = self.scp_base + [str(self._local_script), f'{remote_user_host}:{self._REMOTE_SCRIPT}']
        subprocess.run(scp_cmd, capture_output=True, timeout=self.subprocess_timeout)

        result = subprocess.run(
            ssh_base + [f'python3 {self._REMOTE_SCRIPT}'],
            capture_output=True,
            text=True,
            timeout=self.subprocess_timeout,
        )

        output = result.stdout.strip()

        if output.startswith('ubuntu:'):
            parts = output.split(':')
            if len(parts) >= 3:
                try:
                    version = parts[3] if len(parts) >= 4 else None
                    return KernelStatus(
                        needs_reboot=bool(int(parts[1])),
                        available=bool(int(parts[2])),
                        ubuntu_version=version or None,
                    )
                except ValueError:
                    pass

        if output.startswith('rhel:'):
            parts = output.split(':')
            if len(parts) >= 5:
                try:
                    os_name = parts[3]
                    last_str = parts[4]
                    last_update = datetime.date.fromisoformat(last_str) if last_str != 'none' else None
                    return KernelStatus(
                        needs_reboot=bool(int(parts[1])),
                        available=bool(int(parts[2])),
                        os_name=os_name,
                        last_update=last_update,
                    )
                except ValueError:
                    pass

        if output.startswith('other:'):
            parts = output.split(':')
            os_name = parts[3] if len(parts) >= 4 else 'Unknown'
            return KernelStatus(needs_reboot=None, available=None, os_name=os_name)

        return KernelStatus(needs_reboot=None, available=None)
