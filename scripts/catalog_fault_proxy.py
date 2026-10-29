"""Test-only gRPC proxy: lose one commit request or its successful response."""
import threading
import grpc
from grpc_transport import ProxyServer, call


class CommitFaultProxy:
    def __init__(self, upstream, after_commit, publication_ack=False):
        self.after_commit = after_commit
        self.publication_ack = publication_ack
        self.publication_suffix = b'/table.metadata.json"'
        self.hold_reply = False
        self.reply_ready = threading.Event()
        self.release_reply = threading.Event()
        self.reply_released = threading.Event()
        self.dropped = False
        self.commit_reply = None
        self.errors = []
        self.lock = threading.Lock()
        self.proxy = ProxyServer(upstream, self.handle)
        self.endpoint = self.proxy.endpoint

    def __enter__(self):
        self.proxy.start()
        return self

    def handle(self, request, context, connection):
        body = request.body
        commit = request.command == 6 and body.split(None, 3)[:3] == [b'CSPARK_CATALOG', b'1', b'commit']
        publication = (request.command == 6 and body.split(None, 3)[:3] ==
            [b'CSPARK_CATALOG', b'1', b'record-published-file-v2'] and self.publication_suffix in body)
        with self.lock:
            lose = (publication if self.publication_ack else commit) and not self.dropped
            if lose:
                self.dropped = True
        if lose and not self.after_commit:
            context.abort(grpc.StatusCode.UNAVAILABLE, 'injected request loss before commit')
        reply = call(connection, request.command, body, timeout=10)
        if lose:
            expected = b'recorded' if publication else b'ok'
            if reply.status != 0 or reply.body.split(None, 3)[:3] != [b'CSPARK_CATALOG', b'1', expected]:
                self.errors.append(repr(reply))
                context.abort(grpc.StatusCode.INTERNAL, 'expected successful commit')
            self.commit_reply = reply.body
            if self.hold_reply:
                self.reply_ready.set()
                if not self.release_reply.wait(20):
                    self.errors.append('test did not release held acknowledgement')
                    context.abort(grpc.StatusCode.INTERNAL, 'held acknowledgement expired')
                self.reply_released.set()
            context.abort(grpc.StatusCode.UNAVAILABLE, 'injected response loss after commit')
        return reply

    def __exit__(self, kind, value, traceback):
        self.release_reply.set()
        self.proxy.close()
        if kind is None and self.errors:
            raise AssertionError('fault proxy failed: ' + repr(self.errors))
