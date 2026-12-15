"""PG write protocol client and native table action evidence shared by managed tests."""
import json
import struct
import time
from test_pg_custom_scan import Client

def assert_native_table_handoff(master):
    history = master / 'logs/query-history.log'
    deadline = time.monotonic() + 5
    events = []
    while time.monotonic() < deadline:
        events = [json.loads(line) for line in (history.read_text() if history.exists() else '').split('\n')[:-1]
                  if line.startswith('{')]
        if any(event.get('event') == 'native_table_job_handed_off' for event in events):
            return
        time.sleep(.02)
    raise AssertionError(('default write did not complete its native Spark table action', events[-20:]))


class TaggedClient(Client):
    def read_until(self, terminal):
        rows, errors, description = [], [], None
        self.tags = []
        while True:
            kind = self.receive(1)
            data = self.receive(struct.unpack('!I', self.receive(4))[0] - 4)
            if kind == b'K':
                self.key = struct.unpack('!II', data)
            elif kind == b'E':
                errors.append(dict((f[:1].decode(), f[1:].decode()) for f in data.split(b'\0') if f))
            elif kind == b'T':
                description = data
            elif kind == b'C':
                self.tags.append(data.rstrip(b'\0').decode())
            elif kind == b'D':
                count = struct.unpack('!H', data[:2])[0]
                offset, row = 2, []
                for _ in range(count):
                    size = struct.unpack('!i', data[offset:offset + 4])[0]
                    offset += 4
                    row.append(None if size < 0 else data[offset:offset + size].decode())
                    offset += max(size, 0)
                rows.append(row)
            if kind == terminal or (terminal == b's' and kind in (b'C', b'E')):
                return rows, errors, description, kind
