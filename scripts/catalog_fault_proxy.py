"""Test-only CSP1 proxy: lose one commit request or its successful response."""
import socket
import threading


def receive(sock, count):
    chunks = bytearray()
    while len(chunks) < count:
        part = sock.recv(count - len(chunks))
        if not part:
            raise EOFError('incomplete CSP1 frame')
        chunks.extend(part)
    return bytes(chunks)


def frame(sock, eof_ok=False):
    first = sock.recv(1)
    if not first and eof_ok:
        return None
    if not first:
        raise EOFError('incomplete CSP1 frame')
    header = first + receive(sock, 12)
    if header[:4] != b'CSP1':
        raise ValueError('unexpected protocol')
    size = int.from_bytes(header[5:], 'big')
    if size > 8 * 1024 * 1024:
        raise ValueError('frame too large')
    return header, receive(sock, size)


class CommitFaultProxy:
    def __init__(self, upstream, after_commit, publication_ack=False):
        host, port = upstream.split(':')
        self.upstream = (host, int(port))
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
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.sockets = set()
        self.handlers = []
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen()
        self.listener.settimeout(.1)
        self.endpoint = '127.0.0.1:' + str(self.listener.getsockname()[1])
        self.thread = threading.Thread(target=self.run)

    def __enter__(self):
        self.thread.start()
        return self

    def run(self):
        while not self.stop.is_set():
            try:
                client, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                if self.stop.is_set():
                    return
                raise
            with self.lock:
                self.sockets.add(client)
            handler = threading.Thread(target=self.handle, args=(client,))
            self.handlers.append(handler)
            handler.start()

    def handle(self, client):
        upstream = None
        try:
            with client:
                client.settimeout(10)
                while not self.stop.is_set():
                    try:
                        packet = frame(client, eof_ok=True)
                    except socket.timeout:
                        return  # No new request has been received.
                    if packet is None:
                        return
                    header, body = packet
                    commit = header[4] == 6 and body.split(None, 3)[:3] == [b'CSPARK_CATALOG', b'1', b'commit']
                    publication = (header[4] == 6 and body.split(None, 3)[:3] ==
                        [b'CSPARK_CATALOG', b'1', b'record-published-file-v2'] and self.publication_suffix in body)
                    with self.lock:
                        lose = (publication if self.publication_ack else commit) and not self.dropped
                        if lose:
                            self.dropped = True
                    if lose and not self.after_commit:
                        return  # No commit bytes forwarded: commit cannot have executed.
                    if upstream is None:
                        upstream = socket.create_connection(self.upstream, timeout=10)
                        with self.lock:
                            self.sockets.add(upstream)
                    upstream.sendall(header + body)
                    reply_header, reply_body = frame(upstream)
                    if lose:
                        expected = b'recorded' if publication else b'ok'
                        if reply_header[4] != 0 or reply_body.split(None, 3)[:3] != [b'CSPARK_CATALOG', b'1', expected]:
                            raise AssertionError('expected successful commit before dropping reply: ' + repr(reply_body))
                        self.commit_reply = reply_body
                        if self.hold_reply:
                            self.reply_ready.set()
                            if not self.release_reply.wait(20):
                                raise TimeoutError('test did not release held acknowledgement')
                            self.reply_released.set()
                        return  # Commit completed; caller receives EOF, never the result.
                    client.sendall(reply_header + reply_body)
        except BaseException as error:
            if not self.stop.is_set():
                with self.lock:
                    self.errors.append(error)
        finally:
            with self.lock:
                self.sockets.discard(client)
                if upstream is not None:
                    self.sockets.discard(upstream)
            if upstream is not None:
                upstream.close()

    def __exit__(self, kind, value, traceback):
        self.stop.set()
        self.release_reply.set()
        with self.lock:
            for connection in self.sockets:
                try: connection.shutdown(socket.SHUT_RDWR)
                except OSError: pass
        self.thread.join(timeout=12)
        for handler in self.handlers:
            handler.join(timeout=12)
            if handler.is_alive():
                raise RuntimeError('fault proxy handler did not stop')
        self.listener.close()
        if self.thread.is_alive():
            raise RuntimeError('fault proxy did not stop')
        if kind is None and self.errors:
            raise AssertionError('fault proxy failed: ' + repr(self.errors))
