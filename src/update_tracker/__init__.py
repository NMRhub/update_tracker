import dataclasses
import importlib.metadata
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

update_tracker_logger = logging.getLogger(__name__)

__version__ =  importlib.metadata.version('update_tracker')
from update_tracker.db import postgres_connect

class SshUser(Protocol):
    account: str
    keyfile: Path

from update_tracker.query import query_ansible

HostLimit = dict[str, int]


@dataclass
class HostSpec:
    """Selects which hosts to report on or update, and how stale each may be.

    Attributes:
        only_these: Hostnames to restrict processing to (e.g. from the
            ``--server`` option). Empty means no restriction. ``update`` also
            uses this list directly as the hosts to update, skipping the
            per-host prompts.
        host_limits: Mapping of hostname to the maximum number of days allowed
            since its last update, as built by ``build_host_limits`` from the
            ``cutoffs`` config. A host whose last update is more than this
            many days ago is reported as old. Hosts not in the mapping default
            to 0.
    """
    only_these : list[str] = dataclasses.field(default_factory=list)
    host_limits : HostLimit = dataclasses.field(default_factory=dict)

    def filter(self,hostname:str)->bool:
        """Return True if ``hostname`` should be processed.

        Every host passes when ``only_these`` is empty or None; otherwise
        only hosts named in ``only_these`` pass.
        """
        return self.only_these is None or len(self.only_these) == 0 or hostname in self.only_these

from update_tracker.lib import add_common_args, setup_logging, load_config, build_host_limits
