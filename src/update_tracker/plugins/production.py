import pretty_subprocess

from update_tracker import update_tracker_logger
from update_tracker.plugins import PluginConfig, PluginStatus




def status(config: PluginConfig) -> PluginStatus:
    cp = pretty_subprocess.run(('/usr/bin/ansible','production','--list-hosts'),
                               capture_output=True, check=True,text=True)
    lines = cp.stdout.split('\n')
    prod = [s.strip() for s in lines[1:]]
    update_tracker_logger.info(f"Prod {','.join(prod)}")
    prod = [p for p in prod if p]
    return PluginStatus(prod, {p: "in ansible 'production' inventory; not handled automatically"
                               for p in prod})
