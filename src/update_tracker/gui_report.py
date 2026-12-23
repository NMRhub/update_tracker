#!/usr/bin/env python3
import argparse
import contextlib
import datetime
import io
import sys

from PySide6.QtCore import Qt, QProcess, QProcessEnvironment
from PySide6.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QLabel, QCheckBox, QScrollArea, QPushButton, QTextEdit, QGroupBox,
    QTabWidget,
)

from update_tracker import postgres_connect, HostSpec, add_common_args, setup_logging, load_config, build_host_limits
from update_tracker.database import report
from update_tracker.update import apply_plugin_holds


class UpdateTrackerWindow(QMainWindow):
    def __init__(self, config: dict, host_limits: dict, show_all: bool = False, dry_run: bool = False,
                 current_ubuntu: str | None = None, yaml_path: str | None = None,
                 loglevel: str = 'WARN'):
        super().__init__()
        self.yaml_path = yaml_path
        self.loglevel = loglevel
        self.config = config
        self.host_limits = host_limits
        self.show_all = show_all
        self.dry_run = dry_run
        self.current_ubuntu = current_ubuntu
        self.server_checkboxes: list[tuple[str, QCheckBox]] = []
        self.active_processes: dict[QProcess, str] = {}
        self.host_output_widgets: dict[str, QTextEdit] = {}
        self.pending_count = 0
        self.tab_reboot: list[bool] = []  # parallel to self.tabs: True = action is Reboot

        title = "Update Tracker"
        if dry_run:
            title += " [DRY RUN]"
        self.setWindowTitle(title)
        self.resize(800, 700)

        central = QWidget()
        self.setCentralWidget(central)
        main_layout = QVBoxLayout(central)

        self.header_label = QLabel()
        self.header_label.setWordWrap(True)
        main_layout.addWidget(self.header_label)

        self.tabs = QTabWidget()
        main_layout.addWidget(self.tabs, stretch=2)

        selected_group = QGroupBox("Selected Servers")
        selected_layout = QVBoxLayout(selected_group)
        self.selected_label = QLabel("(none)")
        self.selected_label.setWordWrap(True)
        selected_layout.addWidget(self.selected_label)
        main_layout.addWidget(selected_group)

        self.output_tabs = QTabWidget()
        self.output_tabs.setMinimumHeight(100)
        main_layout.addWidget(self.output_tabs, stretch=1)
        self._set_output_placeholder("Output will appear here when Update is clicked.")

        btn_layout = QHBoxLayout()
        self.refresh_btn = QPushButton("Refresh")
        self.refresh_btn.clicked.connect(self.load_report)
        self.rescan_btn = QPushButton("Rescan Issue Servers")
        self.rescan_btn.setToolTip("Re-run scan on every server listed in the report tabs")
        self.rescan_btn.clicked.connect(self.run_rescan)
        self.update_btn = QPushButton()
        self._refresh_action_label()
        self.update_btn.clicked.connect(self.run_action)
        self.tabs.currentChanged.connect(lambda _i: self._refresh_action_label())
        btn_layout.addWidget(self.refresh_btn)
        btn_layout.addWidget(self.rescan_btn)
        btn_layout.addStretch()
        btn_layout.addWidget(self.update_btn)
        main_layout.addLayout(btn_layout)

        self.load_report()

    def _set_output_placeholder(self, text: str):
        self._clear_output_tabs()
        label = QLabel(text)
        label.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.output_tabs.addTab(label, "Output")

    def _clear_output_tabs(self):
        while self.output_tabs.count():
            w = self.output_tabs.widget(0)
            self.output_tabs.removeTab(0)
            if w:
                w.deleteLater()

    def load_report(self):
        self.server_checkboxes = []
        self.tab_reboot = []
        while self.tabs.count():
            w = self.tabs.widget(0)
            self.tabs.removeTab(0)
            if w:
                w.deleteLater()
        self.selected_label.setText("(none)")

        conn = postgres_connect(self.config)
        hs = HostSpec(host_limits=self.host_limits)
        issues = report(conn, hs, show_all=self.show_all)
        conn.close()

        current_time = datetime.datetime.now().astimezone()
        a = self.config['ansible']
        c = self.config['cutoffs']
        limits_text = ', '.join(
            f"{inv}: update={c[inv]['update days']}d"
            for inv in a['inventory']
        )
        self.header_label.setText(
            f"<b>UPDATE TRACKER REPORT</b><br>"
            f"Generated: {current_time.strftime('%Y-%m-%d %H:%M:%S %Z')}<br>"
            f"Limits: {limits_text}"
        )

        self._add_tab("Never Updated", [
            (h, h) for h in sorted(issues.never_updated)
        ])
        self._add_tab("Outdated Updates", [
            (h, f"{h}: last updated {date} ({days} days ago, limit: {self.host_limits.get(h, 0)})")
            for h, date, days in sorted(issues.update_old, key=lambda x: x[2], reverse=True)
        ])
        self._add_tab("Kernel Reboot Needed", [
            (h, h) for h in sorted(issues.kernel_needs_reboot)
        ], reboot=True)
        self._add_tab("Kernel Update Available", [
            (h, h) for h in sorted(issues.kernel_available)
        ])
        old_title = f"Old Ubuntu (< {self.current_ubuntu})" if self.current_ubuntu else "Old Ubuntu Version"
        self._add_tab(old_title, [
            (h, h) for h in sorted(issues.old_version)
        ])

        if self.tabs.count() == 0:
            placeholder = QLabel("All servers are up to date!")
            placeholder.setAlignment(Qt.AlignmentFlag.AlignCenter)
            self.tabs.addTab(placeholder, "Status")
            self.tab_reboot.append(False)
        self._refresh_action_label()

    def _add_tab(self, title: str, items: list[tuple[str, str]], reboot: bool = False):
        if not items:
            return
        self.tab_reboot.append(reboot)
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        widget = QWidget()
        layout = QVBoxLayout(widget)
        layout.setAlignment(Qt.AlignmentFlag.AlignTop)
        for hostname, label_text in items:
            cb = QCheckBox(label_text)
            cb.setChecked(False)
            cb.stateChanged.connect(self._update_selected_panel)
            layout.addWidget(cb)
            self.server_checkboxes.append((hostname, cb))
        scroll.setWidget(widget)
        self.tabs.addTab(scroll, f"{title} ({len(items)})")

    def _update_selected_panel(self):
        selected = sorted({h for h, cb in self.server_checkboxes if cb.isChecked()})
        self.selected_label.setText(', '.join(selected) if selected else "(none)")

    @property
    def reboot_mode(self) -> bool:
        """True when the visible report tab is the reboot tab."""
        i = self.tabs.currentIndex()
        return 0 <= i < len(self.tab_reboot) and self.tab_reboot[i]

    def _refresh_action_label(self):
        label = "Reboot Selected" if self.reboot_mode else "Update Selected"
        if self.dry_run:
            label += " (dry run)"
        self.update_btn.setText(label)

    def run_action(self):
        if self.reboot_mode:
            self.run_reboot()
        else:
            self.run_update()

    def run_reboot(self):
        selected = sorted({h for h, cb in self.server_checkboxes if cb.isChecked()})
        if not selected:
            self._set_output_placeholder("No servers selected.")
            return

        # Ask the plugins (plugins/*) which hosts may go down now, so members of
        # a cluster are not rebooted together. Held hosts are retried on a later click.
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf):
                allowed = set(apply_plugin_holds(self.config, selected))
        except Exception as e:
            self._set_output_placeholder(f"ERROR: plugin check failed, nothing rebooted: {e}")
            return
        to_reboot = [h for h in selected if h in allowed]
        held = [h for h in selected if h not in allowed]
        held_text = buf.getvalue().strip()
        if held and not held_text:
            held_text = '\n'.join(f"{h}: held by plugin, skipping" for h in held)

        if not to_reboot:
            self._set_output_placeholder(
                "All selected servers are held by plugins; nothing rebooted.\n" + held_text)
            return

        ansible_config = str(self.config['ansible']['config'])
        tasks = []
        for hostname in to_reboot:
            args = [hostname + ',', '-b', '-m', 'ansible.builtin.reboot']
            if self.dry_run:
                args.append('--check')
            tasks.append((hostname, 'ansible', args))

        self._start_processes(tasks, ansible_config)
        if held_text:
            held_edit = QTextEdit()
            held_edit.setReadOnly(True)
            held_edit.setPlainText(held_text + "\n\nHeld servers can be rebooted after the "
                                   "cluster is healthy again; click Reboot again.")
            self.output_tabs.addTab(held_edit, f"Held ({len(held)})")

    def run_update(self):
        selected = sorted({h for h, cb in self.server_checkboxes if cb.isChecked()})
        if not selected:
            self._set_output_placeholder("No servers selected.")
            return

        update_script = self.config.get('update script', '')
        if not update_script:
            self._set_output_placeholder("ERROR: 'update script' not defined in config.")
            return

        ansible_config = str(self.config['ansible']['config'])

        tasks = []
        for hostname in selected:
            args = [hostname + ',', '-m', 'shell', '-a', f'sudo {update_script}']
            if self.dry_run:
                args.append('--check')
            tasks.append((hostname, 'ansible', args))

        self._start_processes(tasks, ansible_config)

    def run_rescan(self):
        hosts = sorted({h for h, _cb in self.server_checkboxes})
        if not hosts:
            self._set_output_placeholder("No servers with reported issues to rescan.")
            return
        ansible_config = str(self.config['ansible']['config'])

        # Single scan process (one DB connection) handling all hosts
        args = ['-c', 'from update_tracker.main import main; main()', '-l', self.loglevel]
        if self.yaml_path:
            args += ['--yaml', self.yaml_path]
        for hostname in hosts:
            args += ['-s', hostname]

        self._start_processes([("Rescan", sys.executable, args)], ansible_config)

    def _start_processes(self, tasks: list[tuple[str, str, list[str]]], ansible_config: str):
        """Start one process per (tab label, program, args) task."""
        self._clear_output_tabs()
        self.active_processes = {}
        self.host_output_widgets = {}
        self.pending_count = len(tasks)

        for hostname, program, args in tasks:
            output_edit = QTextEdit()
            output_edit.setReadOnly(True)
            self.output_tabs.addTab(output_edit, hostname)
            self.host_output_widgets[hostname] = output_edit

            output_edit.append(f"Running: {program} {' '.join(args)}\n")

            process = QProcess(self)
            env = QProcessEnvironment.systemEnvironment()
            env.insert('ANSIBLE_CONFIG', ansible_config)
            process.setProcessEnvironment(env)
            process.readyReadStandardOutput.connect(
                lambda p=process, h=hostname: self._on_host_stdout(p, h)
            )
            process.readyReadStandardError.connect(
                lambda p=process, h=hostname: self._on_host_stderr(p, h)
            )
            process.finished.connect(
                lambda exit_code, _status, h=hostname: self._on_host_finished(exit_code, h)
            )
            self.active_processes[process] = hostname
            process.start(program, args)

        self.update_btn.setEnabled(False)
        self.refresh_btn.setEnabled(False)
        self.rescan_btn.setEnabled(False)

    def _on_host_stdout(self, process: QProcess, hostname: str):
        data = process.readAllStandardOutput().data().decode('utf-8', errors='replace')
        self.host_output_widgets[hostname].append(data.rstrip())

    def _on_host_stderr(self, process: QProcess, hostname: str):
        data = process.readAllStandardError().data().decode('utf-8', errors='replace')
        self.host_output_widgets[hostname].append(data.rstrip())

    def _on_host_finished(self, exit_code: int, hostname: str):
        self.host_output_widgets[hostname].append(f"\nDone (exit code: {exit_code})")
        self.pending_count -= 1
        if self.pending_count == 0:
            self.update_btn.setEnabled(True)
            self.refresh_btn.setEnabled(True)
            self.rescan_btn.setEnabled(True)
            self.load_report()


def main():
    parser = argparse.ArgumentParser(formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    add_common_args(parser)
    parser.add_argument('--all', dest='show_all', action='store_true',
                        help="Include hosts that have a regular update schedule")
    parser.add_argument('--dry-run', action='store_true',
                        help="Pass --check to ansible; show what would run without executing")
    args = parser.parse_args()

    setup_logging(args)
    config = load_config(args)
    host_limits = build_host_limits(config)
    current_ubuntu = str(config['current ubuntu']) if 'current ubuntu' in config else None
    app = QApplication([])
    window = UpdateTrackerWindow(config, host_limits, show_all=args.show_all, dry_run=args.dry_run,
                                 current_ubuntu=current_ubuntu, yaml_path=args.yaml,
                                 loglevel=args.loglevel)
    window.show()
    app.exec()


if __name__ == "__main__":
    main()
