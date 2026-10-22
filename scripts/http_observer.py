"""Test/benchmark WSGI response-body accounting; not a packet/network monitor."""
import copy
import re
import threading
import time


class HttpObserver:
    def __init__(self, app, client_labels=None):
        self.app = app
        self.client_labels = dict(client_labels) if client_labels is not None else None
        self.lock = threading.Lock()
        self.active = 0
        self.groups = {}

    def snapshot(self):
        with self.lock:
            if self.active:
                raise RuntimeError('HTTP requests still active; counters not quiescent')
            return copy.deepcopy(self.groups)

    def __call__(self, environ, start_response):
        method = environ.get('REQUEST_METHOD', 'UNKNOWN')
        category = 'parquet' if environ.get('PATH_INFO', '').endswith('.parquet') else 'metadata_or_control'
        key = category + '_' + method
        if self.client_labels is not None:
            credential = re.search(r'Credential=([^/ ,]+)/', environ.get('HTTP_AUTHORIZATION', ''))
            label = self.client_labels.get(credential.group(1), 'unknown') if credential else 'unknown'
            key = label + '/' + key
        started = time.perf_counter_ns()
        body_bytes = 0
        status = 0
        complete = False
        iterable = None
        def response(value, headers, exc_info=None):
            nonlocal status
            status = int(value.split()[0])
            return start_response(value, headers, exc_info)
        with self.lock:
            self.active += 1
        try:
            iterable = self.app(environ, response)
            for chunk in iterable:
                body_bytes += len(chunk)
                yield chunk
            complete = True
        finally:
            try:
                if iterable is not None and hasattr(iterable, 'close'):
                    iterable.close()
            finally:
                with self.lock:
                    group = self.groups.setdefault(key, dict(requests=0, body_bytes=0, elapsed_ns=0, failed=0))
                    group['requests'] += 1
                    group['body_bytes'] += body_bytes
                    group['elapsed_ns'] += time.perf_counter_ns() - started
                    group['failed'] += int(not complete or not 200 <= status < 300)
                    self.active -= 1


def counter_delta(before, after):
    result = {}
    for key in before.keys() | after.keys():
        values = {field: after.get(key, {}).get(field, 0) - before.get(key, {}).get(field, 0)
                  for field in ('requests', 'body_bytes', 'elapsed_ns', 'failed')}
        if any(value < 0 for value in values.values()):
            raise ValueError('HTTP counters decreased')
        if values['requests']:
            result[key] = values
    return result
