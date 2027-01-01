"""A Web query owns one replica selection, never a second SQL submission."""
from contextlib import ExitStack
import random
import re
import time

from resident import messages, rpc


def endpoints(value):
    peers = tuple(dict.fromkeys(value.split(',')))
    if not 1 <= len(peers) <= 16:
        raise ValueError('expected 1..16 DuckDB frontend endpoints')
    for peer in peers:
        match = re.fullmatch(r'(?:[a-zA-Z0-9_.-]+|\[[0-9a-fA-F:]+\]):([0-9]{1,5})', peer)
        if not match or not 1 <= int(match[1]) <= 65535:
            raise ValueError('expected DuckDB frontend HOST:PORT')
    return peers


def namespace(value):
    if not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}=[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*', value):
        raise ValueError('expected SCHEMA=CATALOG.NAMESPACE')
    return tuple(value.split('='))


def probe(peer, incarnation):
    ready = rpc(peer, 'DuckDBFrontend', 'Ready', timeout=1)
    if not ready.supports_web_queries:
        raise ValueError('DuckDB Frontend 版本不支持 Web 查询参数与结果保留')
    if not incarnation or not ready.pool.endswith('.' + incarnation):
        raise ValueError('DuckDB Frontend 与控制台连接的 Master 实例不同')
    return ready.pool


class Replicas(ExitStack):
    def __init__(self, peers, pool):
        super().__init__()
        self.peers = peers
        self.index = random.randrange(len(peers))
        self.pool = pool
        self.channels = {}

    def new_reader(self):
        return Replicas(self.peers, self.pool)

    def _connect(self, index, timeout=1):
        from grpc_transport import channel, call
        if index not in self.channels:
            connection = self.enter_context(channel(self.peers[index]))
            ready = call(connection, 'DuckDBFrontend', 'Ready', timeout=timeout)
            if not ready.supports_web_queries or not self.pool or ready.pool != self.pool:
                raise ConnectionError('DuckDB Frontend 副本配置或 Master 实例已改变')
            self.channels[index] = connection
        return self.channels[index]

    def resume(self, method=None, request=None, timeout=6, *, wait_check=None):
        # Only foreground WaitQuery may revisit a busy replica after failover.
        import grpc
        from grpc_transport import call
        deadline = time.monotonic() + 12
        polling = method == 'WaitQuery' and wait_check is not None

        def budget(limit):
            if not polling:
                return limit
            # Ready can block while a Web job is stopped or reaches its deadline.
            # Check again before sending WaitQuery on the selected connection.
            wait_check()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('DuckDB wait failover deadline exceeded')
            return min(limit, remaining)

        index = self.index
        busy = None
        for attempt in range(len(self.peers) + 7):
            extra = attempt >= len(self.peers)
            connected = False
            try:
                connection = self._connect(index, budget(1))
                self.index = index
                connected = True
                if method is None:
                    return connection
                return call(connection, 'DuckDBFrontend', method, request, budget(min(timeout, 6)))
            except (grpc.RpcError, ConnectionError) as error:
                if isinstance(error, grpc.RpcError) and error.code() not in (
                        grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED,
                        grpc.StatusCode.RESOURCE_EXHAUSTED, grpc.StatusCode.CANCELLED):
                    raise
                if (polling and connected and isinstance(error, grpc.RpcError)
                        and error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED):
                    busy = index
                elif extra:
                    raise
                if time.monotonic() >= deadline:
                    raise
                if attempt + 1 < len(self.peers):
                    index = (index + 1) % len(self.peers)
                    continue
                retries = attempt + 1 - len(self.peers)
                if busy is None or retries == 7:
                    raise
                delay = min(.002 * 2**retries, .020)
                if time.monotonic() + delay >= deadline:
                    raise
                time.sleep(delay)
                index = busy

    def execute(self, sql, stopped, *, query_partitions, explain):
        import grpc
        from grpc_transport import call
        connection = self.resume()
        from duckdb_frontend_pb2 import DuckDBSql
        if stopped.is_set():
            raise InterruptedError('Web 已停止')
        request = DuckDBSql(query_partitions=query_partitions)
        if explain:
            request.explain_sql = sql
        else:
            request.sql = sql
        try:
            return call(connection, 'DuckDBFrontend', 'Execute', request, timeout=15)
        except grpc.RpcError as error:
            if error.code() in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.RESOURCE_EXHAUSTED):
                raise ValueError(error.details()) from error
            raise RuntimeError('提交状态未知，未重放 SQL。' + error.details()) from error

    def wait(self, identity, check):
        request = messages().WaitQueryRequest(request_id=identity, wait_ms=500)
        while True:
            status = self.resume('WaitQuery', request, wait_check=check)
            if status.id != identity:
                raise ValueError('查询编号不匹配')
            if status.state == 'succeeded':
                check()
                return
            if status.state in ('failed', 'cancelled'):
                error = RuntimeError(status.message)
                error.sqlstate = status.sqlstate
                raise error

    def release(self, identity, cancel=False):
        request = messages().QueryId(request_id=identity)
        if cancel:
            try:
                self.resume('CancelQuery', request, timeout=2)
                self.resume('WaitQuery', messages().WaitQueryRequest(request_id=identity, wait_ms=500), timeout=2)
            except Exception:
                pass  # Leave unreachable consumers to the Master's lease.
        if self.resume('ReleaseQuery', request, timeout=2).state != 'released':
            raise ValueError('未确认释放查询')

    def preview(self, read, check, retain_ms):
        import json
        import uuid
        from resident import Catalog, result_batches
        m = messages()
        cursor = dict(request_id=read.query_id, cursor_id='web-' + uuid.uuid4().hex)
        limits = m.ResultLimits(rows=1024, bytes=1024 * 1024)
        try:
            descriptor = self.resume('OpenResult', m.OpenResultRequest(**cursor, limits=limits))
            if (not descriptor.token or descriptor.limits != limits or not read.schema or
                    len(descriptor.schema) != len(read.schema)):
                raise ValueError('结果描述不匹配')
            columns = Catalog.schema(descriptor.schema)
            for actual, bound in zip(descriptor.schema, read.schema):
                # Match result_schema_matches_binding: only widening nullability is legal.
                if bound.nullable and not actual.nullable:
                    raise ValueError('结果可空性不匹配')
                actual.nullable = bound.nullable
                if actual != bound:
                    raise ValueError('结果字段不匹配')
            rows = []
            count = size = 0
            for batch in result_batches(self.resume, cursor, descriptor):
                check()
                count += len(batch)
                for values in batch:
                    if len(rows) >= 100 or size > 1024 * 1024:
                        break
                    row = [value.decode() if value is not None else None for value in values]
                    size += len(json.dumps(row, ensure_ascii=False).encode())
                    if size <= 1024 * 1024:
                        rows.append(row)
            check()
            # Hand the lease to Master only after consuming the complete final batch.
            close = m.CloseResultRequest(**cursor, retain_ms=retain_ms)
            if self.resume('CloseResult', close).state != 'closed':
                raise ValueError('未确认关闭结果游标')
            return dict(columns=columns, rows=rows, row_count=str(count), limit=100,
                        truncated=count > len(rows), format='csv')
        except Exception:
            try:
                self.resume('CloseResult', m.CloseResultRequest(**cursor), timeout=2)
            except Exception:
                pass
            raise
