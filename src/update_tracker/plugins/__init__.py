from typing import NamedTuple

class PluginConfig(NamedTuple):
    config: dict
    state: list[str] # list of servers needing update


class PluginStatus(NamedTuple):
    hold: list[str] # list of servers should not be updated now 

#
# Plugins must have signature
# def status(config:PluginConfig) -> PluginStatus

    
