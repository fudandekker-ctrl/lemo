"""Adapter for the existing Spark pytest writer fixture; no new process host."""
import json
import hashlib
import shlex
import subprocess
import sqlite3
import time
from pathlib import Path
from spark_sql_write_state import snapshot
from iceberg_read_environment import settled_catalog_state


class SharedSparkWriter:
    def __init__(self, resource_factory, *, success_cases=()):
        self.resource_factory=resource_factory
        self.generator=None
        self.runner=None
        self.info={}
        self.broken=False
        self.members=None
        self.success_cases=tuple(success_cases)
        self.mode=None
        self.current_case=None
        self.used_cases=set()

    def command(self, verb):
        result=subprocess.run([str(self.info['binary']),verb,self.info['settings']['LEMO_SPARK_SQL_MASTER']],
                              capture_output=True,text=True,timeout=15)
        assert result.returncode==0,(verb,result.stdout,result.stderr)
        return result.stdout

    def drained(self):
        deadline=time.monotonic()+10
        while True:
            assert all(child.poll() is None for child in self.info['children']), 'Shared Spark service exited'
            diagnostics=self.command('cluster-diagnostics')
            text=self.command('cluster-members')
            rows=[shlex.split(line) for line in text.splitlines()[1:]]
            assert len(rows)==2 and all(row[4]=='alive' for row in rows),text
            identity=sorted(tuple(row[:4]) for row in rows)
            if self.members is None:self.members=identity
            assert identity==self.members,'Shared Spark membership changed'
            with sqlite3.connect((self.info['root']/'warehouse'/'catalog.db').resolve().as_uri()+'?mode=ro', uri=True) as db:
                active = db.execute("SELECT count(*) FROM ice_read_transactions WHERE state='active'").fetchone()[0]
                pins = db.execute('SELECT count(*) FROM ice_reads').fetchone()[0]
            if 'LEMO_QUERIES 1 0' in diagnostics and all(row[8:10]==['0','0'] for row in rows) and not active and not pins:return
            assert time.monotonic()<deadline,(diagnostics,text)
            time.sleep(.02)

    def snapshot(self):
        warehouse = self.info['root']/'warehouse'
        # Query drain does not include asynchronous seed/commit maintenance.
        # Keep the durable ownership fence, but observe it after probes settle.
        settled_catalog_state(warehouse, self.drained)
        return snapshot(warehouse)

    def acquire(self, case=None):
        from resident_shared_cases import SHARED_SPARK_SUCCESSES
        if self.broken:raise RuntimeError('Shared Spark cleanup requires intervention')
        writing=case in SHARED_SPARK_SUCCESSES
        mode='writes' if writing else 'rejections'
        if self.runner is not None and (self.mode!=mode or case in self.used_cases):
            self.close()
        if self.runner is None:
            self.info={'success_cases':self.success_cases if writing else ()}
            self.mode=mode
            self.current_case=None
            self.used_cases=set()
            self.members=None
            self.generator=self.resource_factory(self.info)
            try:
                self.runner=next(self.generator)
                self.baseline=self.snapshot()
                self.source_baseline={str(path):hashlib.sha256(path.read_bytes()).hexdigest()
                                      for path in self.info.get('facts',())}
            except BaseException:
                self.broken=True
                self.close()
                raise
        self.verify()
        if writing:
            assert case in self.info['case_runners'], 'Unprepared Spark success case'
            self.current_case=case
            return self.info['case_runners'][case]
        return self.runner

    def verify(self):
        # snapshot() observes settled catalog state through drained(), so each
        # boundary needs only that single membership/query/read-pin fence.
        current=self.snapshot()
        assert all(hashlib.sha256(Path(path).read_bytes()).hexdigest()==digest
                   for path,digest in self.source_baseline.items()), 'Shared Spark input changed'
        if self.current_case is not None:
            from spark_sql_write_state import validate_write_transition
            validate_write_transition(self.baseline,current,self.current_case)
            self.used_cases.add(self.current_case)
            self.current_case=None
            self.baseline=current
        else:
            assert current==self.baseline,'Spark fixture changed outside the selected case'

    def close(self):
        if self.generator is None:return
        try:
            self.generator.close()
            if not self.info.get('cleanup_confirmed',False):
                raise RuntimeError('Shared Spark cleanup is unconfirmed')
        except BaseException:
            self.broken=True
            raise
        self.generator=self.runner=None
        self.members=None
        self.mode=self.current_case=None
        self.used_cases=set()

    def discard(self):
        try:self.close()
        except BaseException:
            self.broken=True
            raise
