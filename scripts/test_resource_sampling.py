"""Optional sampled descendant accounting for one runner execution phase.

RSS sums are observations, not unique physical memory or enforced limits.
Short-lived processes between samples can be missed; CPU is a lower bound.
"""
import json
import os
from pathlib import Path
import subprocess
import threading
import time


def cpu_seconds(value):
    days, clock = value.split('-', 1) if '-' in value else ('0', value)
    parts = list(map(float, clock.split(':')))
    return int(days) * 86400 + sum(v * 60 ** i for i, v in enumerate(reversed(parts)))


def descendants(rows, root):
    owned = {root}
    while True:
        expanded = owned | {r['pid'] for r in rows if r['ppid'] in owned}
        if expanded == owned:
            return [r for r in rows if r['pid'] in owned and r['pid'] != root and r['name'] != 'ps']
        owned = expanded


class ResourceSampling:
    def __init__(self, path, root=None):
        self.path = Path(path)
        self.root = os.getpid() if root is None else root
        self.stop_event = threading.Event()
        self.errors = []
        self.peak_rss = self.peak_processes = self.samples = 0
        self.cpu = {}

    def snapshot(self):
        output = subprocess.check_output(
            ['ps', '-axo', 'pid=,ppid=,rss=,time=,lstart=,comm='], text=True, timeout=2)
        rows = []
        for line in output.splitlines():
            fields = line.split(None, 9)
            if len(fields) != 10:
                continue
            pid, ppid, rss = map(int, fields[:3])
            rows.append({'pid': pid, 'ppid': ppid, 'rss_bytes': rss * 1024,
                         'cpu_seconds': cpu_seconds(fields[3]),
                         'birth': ' '.join(fields[4:9]), 'name': Path(fields[9]).name})
        return descendants(rows, self.root)

    def collect(self):
        try:
            self._collect()
        except OSError as error:
            self.errors.append(str(error))

    def _collect(self):
        with self.path.open('w') as stream:
            while not self.stop_event.is_set():
                try:
                    rows = self.snapshot()
                    rss = sum(r['rss_bytes'] for r in rows)
                    self.peak_rss = max(self.peak_rss, rss)
                    self.peak_processes = max(self.peak_processes, len(rows))
                    for r in rows:
                        key = (r['pid'], r['birth'])
                        self.cpu[key] = max(self.cpu.get(key, 0), r['cpu_seconds'])
                    stream.write(json.dumps({'seconds': time.monotonic() - self.started,
                                             'rss_bytes': rss, 'processes': rows}) + '\n')
                    stream.flush()
                    self.samples += 1
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    self.errors.append(str(error))
                self.stop_event.wait(.1)

    def start(self):
        self.started = time.monotonic()
        self.thread = threading.Thread(target=self.collect, name='test-resource-sampling')
        self.thread.start()

    def finish(self):
        self.stop_event.set()
        self.thread.join()
        return {'samples': str(self.path), 'sample_count': self.samples,
                'elapsed_seconds': time.monotonic() - self.started,
                'sampled_peak_rss_bytes': self.peak_rss,
                'sampled_peak_processes': self.peak_processes,
                'observed_cpu_seconds': sum(self.cpu.values()), 'errors': self.errors,
                'scope': 'Runner descendants during this phase; excludes runner and ps. '
                         'Sampled RSS sum may double count shared pages. CPU can miss short-lived processes; '
                         'includes shared fixture preparation and cleanup, excludes build. No hard limits.'}
