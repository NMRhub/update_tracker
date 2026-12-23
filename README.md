# update_tracker

Keeps track of OS updates on a fleet of servers. It samples each host over SSH
(hosts and credentials come from Ansible inventories), records when it was last
updated and whether a kernel update or reboot is pending, stores the results in
PostgreSQL, and provides tools to report on, update, and notify owners about
servers that are overdue.

Ubuntu/Debian hosts are the primary target (`apt`); RHEL-like systems
(e.g. Rocky Linux) are sampled using dnf/yum history.

## Installation

Requires Python >= 3.10 and access to the `nmrbox` pip index
(`https://apt.nmrbox.org/pip`, configured under `[[tool.uv.index]]` in
`pyproject.toml`) for the internal dependencies (`database_email`,
`nmrboxemail`, `postgresql_access`, `pretty-subprocess`, `keyrings.efile`).

```
uv pip install -e .
```

Other dependencies: `ansible`, `psycopg`, `PySide6` (GUI), `requests`, `pyyaml`.

## Commands

All commands accept `-l/--loglevel` (default `WARN`) and `--yaml` (default
`/etc/nmrhub.d/update_tracker.yaml`).

| Command | Module | Purpose |
|---|---|---|
| `scan` | `main.py` | SSH to every host in the configured inventories, determine last update date, pending kernel/reboot, and OS version, and store in the database. |
| `report` | `report.py` | Print overdue servers: never updated, update too old, kernel needs reboot, kernel update available, old OS version. |
| `gui` | `gui_report.py` | PySide6 front end for the report with per-host selection and output panes. |
| `update` | `update.py` | Perform `kernel`, `update`, `apply` (and, not yet implemented, `reboot`) actions on servers. |
| `manage` | `manage.py` | Database maintenance: `--delete HOST`, `--mark-updated HOST`. |
| `notify_upgrade` | `notify_upgrade.py` | Email owners of user-managed VMs that an upgrade is scheduled. |

### scan
```
scan [-s SERVER] [-r] [-n] [--reset]
```
- default: sample all hosts, skipping any sampled within `sample hours`
- `-s` sample one server; `-r` sample only overdue servers;
  `-n` resample everything regardless of last sample time
- `--reset` deletes all rows from `audit.host_updates`

### report
```
report [--all] [--prod]
```
Hosts with a regular schedule (`audit.update_schedule`) are hidden unless
`--all`; hosts listed under `plugins: production` are hidden unless `--prod`.

### update
```
update {kernel,update,apply,reboot} [-s SERVER ...] [--dry-run]
```
- `kernel` – prompt to reboot servers that need a reboot for a new kernel.
- `update` – for overdue servers, prompt (N/y/q) or use `-s` to skip prompts;
  runs `apt-get update` and `apt-get upgrade` concurrently. dpkg conffile
  prompts are answered interactively and the choice (keep old / install new)
  is stored in `audit.conffile_choices`.
- `apply` – apply stored conffile choices, re-run the upgrade, and clear the
  choices on success. It does not scan hosts for conffiles: it only acts on
  choices recorded in `audit.conffile_choices` during an earlier
  `update update`. For each prompt-answered file, `new` moves
  `<file>.dpkg-new` over `<file>`; otherwise the `.dpkg-new` file is removed.
  A `.dpkg-new` file with no stored choice is left alone.
- `--dry-run` shows what would happen without changing anything.

### gui
```
gui [--all] [--dry-run]
```

### notify_upgrade
```
notify_upgrade [--dry-run]
```
For hosts with a registered owner (`audit.user_managed`) that are overdue or
need a kernel update/reboot, sends an HTML email from a template naming the
next weekday at least 7 days out, and records it in `next_upgrade`.
Hosts on an old OS version are only logged as a warning.

## Configuration

YAML file (default `/etc/nmrhub.d/update_tracker.yaml`). Keys used by the code:

- `database` – connection settings for `postgresql_access.DatabaseDict`
- `ansible` – `config` (path to `ansible.cfg`) and `inventory` (list of
  inventory group names); SSH user and key are taken from the ansible config
- `cutoffs` – `ssh seconds`, `sample hours`, and one entry per inventory group
  with `update days` (max days between updates). If a host is in several
  groups, the largest limit wins
- `current ubuntu` – e.g. `"24.04"`; hosts running an older release are
  flagged `old_version`
- `mail template`, `reply`, plus SMTP settings for `nmrboxemail` (notify_upgrade)
- `plugins` – per-plugin settings (see below)

## Database

PostgreSQL, schema `audit`:

- `host_updates` – hostname, last_update, sample_time, kernel_needs_reboot,
  kernel_available, old_version
- `operating_system` – hostname, operating_system (non-Ubuntu hosts)
- `update_schedule` – hosts with a regular update schedule
- `user_managed` – owner (`person_id`), `user_managed` flag, `next_upgrade`
- `conffile_choices` – stored dpkg conffile decisions per host

Owner names and emails come from `public.persons`.

## Plugins

`update.py` loads each module in `update_tracker/plugins/` that defines
`status(PluginConfig) -> PluginStatus` and has a top-level key of the same name
under `plugins` in the config. The plugin receives its config and the list of
candidate servers, and returns a `hold` list of servers that must not be
touched now, plus an optional `reasons` dict mapping each held server to a
human readable explanation (`PluginStatus(hold, reasons)`; `one_at_a_time()` in
`plugins/__init__.py` builds both for the common one-node-at-a-time rule).
Held servers are skipped by `kernel` and `update`, and the reasons are printed
(and shown in the GUI's "Held" tab) and logged at INFO.

| Plugin | Behaviour |
|---|---|
| `bind` | Allows one DNS server at a time, and only if all others answer a `dig` query. |
| `keycloak` | Checks `/health` and cluster size in `/metrics`; if healthy allows one node at a time. |
| `opensearch` | Requires green cluster with expected node counts and online dashboards; allows one node at a time. |
| `production` | Holds every host in the Ansible `production` group. |

To add a plugin, create a module with a `status` function and add a config
section of the same name.

## Thursday update playbook

`thursday_update.yml` is an Ansible playbook for the weekly coordinated update.
Plays run in order with `any_errors_fatal`: `apt-get update` everywhere,
disable the website, stop PostgreSQL on `data17`, upgrade packages and reboot,
wait for all hosts, restart PostgreSQL, and turn website maintenance off.
Output is logged to `thursday_update_<timestamp>.log` next to the playbook.

```
ansible-playbook thursday_update.yml
```

## Tests

```
pytest src/tests
```
