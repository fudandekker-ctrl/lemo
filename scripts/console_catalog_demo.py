#!/usr/bin/env python3
"""Keep two real Catalog demo tables available for the local console."""
import argparse
import json
from pathlib import Path
import signal
import subprocess
import tempfile
import time

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, IntegerType, LongType
from test_worker_resources import rpc, quote

ROOT = Path(__file__).resolve().parents[1]


class Fixture:
    tables = ['internal.sales.inventory','lake.sales.payments']

    def __init__(self, root, binary):
        self.root, self.binary = Path(root), Path(binary).resolve()
        self.process = None
        self.root.mkdir(parents=True,exist_ok=False)
        try:
            owned = SqlCatalog('fixture_writer',uri='sqlite:///'+str(self.root/'writer.sqlite'),warehouse=(self.root/'owned').as_uri())
            owned.create_namespace('sales')
            self.internal = owned.create_table('sales.inventory',schema=Schema(NestedField(1,'stock',IntegerType(),required=False)))
            self.internal_arrow = pa.schema([pa.field('stock',pa.int32())])
            self.internal.append(pa.Table.from_pylist([{'stock':4},{'stock':7},{'stock':None}],schema=self.internal_arrow))
            external = SqlCatalog('third_party',uri='sqlite:///'+str(self.root/'external.sqlite'),warehouse=(self.root/'external').as_uri())
            external.create_namespace('sales')
            self.external = external.create_table('sales.payments',schema=Schema(
                NestedField(1,'discard',IntegerType(),required=False),
                NestedField(2,'value',LongType(),required=False),NestedField(3,'key',IntegerType(),required=False)))
            with self.external.update_schema() as update:
                update.delete_column('discard')
            self.external_arrow = pa.schema([pa.field('value',pa.int64()),pa.field('key',pa.int32())])
            self.external.append(pa.Table.from_pylist([{'value':10,'key':1},{'value':20,'key':2},
                                                      {'value':20,'key':2},{'value':None,'key':None}],schema=self.external_arrow))
            with (self.root/'catalog.log').open('w') as log:
                self.process = subprocess.Popen([str(self.binary),'catalog-serve','127.0.0.1:0',str(self.root/'catalog.sqlite'),str(self.root/'service')],stdout=log,stderr=log)
            deadline = time.monotonic()+10
            while not (self.root/'service/endpoint').exists():
                if self.process.poll() is not None or time.monotonic()>deadline:
                    raise RuntimeError('demo Catalog startup failed')
                time.sleep(.02)
            self.endpoint = (self.root/'service/endpoint').read_text().split()[0]
            self.commit(0)
            self.config = self.root/'mounts.json'
            self.config.write_text(json.dumps({'version':1,'mounts':{
                'internal':{'kind':'internal','endpoint':self.endpoint,'storage':'local'},
                'lake':{'kind':'iceberg','name':'third_party','revision':1,'storage':'local',
                        'properties':{'type':'sql','uri':'sqlite:///'+str(self.root/'external.sqlite')}}}},indent=2)+'\n')
        except BaseException:
            self.close()
            raise

    def commit(self, revision):
        schema = '1\n1 "stock" 5 0 0 1\n'
        payload = ('CSPARK_CATALOG 1 commit\n'+quote('demo-'+str(revision))+' '+quote(str(self.internal.metadata.table_uuid))+
                   ' "sales.inventory" '+str(revision)+' '+quote(self.internal.metadata_location)+'\n'+schema)
        response = rpc(self.endpoint,6,payload)
        if not response.startswith('CSPARK_CATALOG 1 ok'):
            raise RuntimeError(response)

    def advance(self):
        self.internal.overwrite(pa.Table.from_pylist([{'stock':999}],schema=self.internal_arrow))
        self.commit(1)
        self.external.overwrite(pa.Table.from_pylist([{'value':777,'key':99}],schema=self.external_arrow))

    def close(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try: self.process.wait(timeout=5)
            except subprocess.TimeoutExpired: self.process.kill();self.process.wait()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',required=True,type=Path)
    p.add_argument('--ready-file',type=Path)
    args=p.parse_args()
    base=ROOT/'runs/console-catalog-demo';base.mkdir(parents=True,exist_ok=True)
    root=Path(tempfile.mkdtemp(dir=base))/'data'
    fixture=Fixture(root,args.binary)
    stopped=False
    def stop(*_):
        nonlocal stopped
        stopped=True
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    info={'config':str(fixture.config),'tables':fixture.tables,'pid':__import__('os').getpid()}
    if args.ready_file: args.ready_file.write_text(json.dumps(info))
    print(json.dumps(info),flush=True)
    try:
        while not stopped: time.sleep(.2)
    finally: fixture.close()


if __name__=='__main__': main()
