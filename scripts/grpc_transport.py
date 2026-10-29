"""Shared gRPC fixtures; generated messages come from the owning CMake build."""
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import importlib
import os
from pathlib import Path
import sys
import grpc

@lru_cache(maxsize=1)
def _messages():
    # Process-free fixture checks may import this module without a native build.
    root = Path(__file__).resolve().parents[1]
    generated = root / 'build/generated'
    if not generated.is_dir():
        generated = root / 'build/test-runner/generated'
    sys.path.insert(0, os.environ.get('CSPARK_GRPC_PYTHON', str(generated)))
    return importlib.import_module('transport_pb2')

OPTIONS = (('grpc.enable_retries', 0), ('grpc.max_receive_message_length', 8 * 1024 * 1024 + 1024),
           ('grpc.max_send_message_length', 8 * 1024 * 1024 + 1024))


def channel(endpoint):
    return grpc.insecure_channel(endpoint, options=OPTIONS)


def call(connection, command, body, timeout=5):
    messages = _messages()
    method = connection.unary_unary('/cspark.wire.Transport/Call',
        request_serializer=messages.Request.SerializeToString, response_deserializer=messages.Response.FromString)
    return method(messages.Request(command=command, body=body if isinstance(body, bytes) else body.encode()), timeout=timeout, wait_for_ready=True)


def rpc(endpoint, command, body, timeout=5):
    with channel(endpoint) as connection:
        response = call(connection, command, body, timeout)
    assert response.status == 0, response.body.decode()
    return response.body.decode()


class ProxyServer:
    def __init__(self, upstream, handle):
        messages = _messages()
        self.connection = channel(upstream)
        self.pool = ThreadPoolExecutor(max_workers=16)
        self.server = grpc.server(self.pool, options=OPTIONS, maximum_concurrent_rpcs=32)
        def invoke(request, context):
            try:
                return handle(request, context, self.connection)
            except grpc.RpcError as error:
                context.abort(error.code(), error.details())
        self.server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler('cspark.wire.Transport', {
            'Call': grpc.unary_unary_rpc_method_handler(invoke,
                request_deserializer=messages.Request.FromString, response_serializer=messages.Response.SerializeToString),
            'Download': grpc.unary_stream_rpc_method_handler(self.download,
                request_deserializer=messages.ArtifactRequest.FromString, response_serializer=messages.ArtifactChunk.SerializeToString),
        }),))
        port = self.server.add_insecure_port('127.0.0.1:0')
        self.endpoint = '127.0.0.1:' + str(port)

    def download(self, request, context):
        messages = _messages()
        method = self.connection.unary_stream('/cspark.wire.Transport/Download',
            request_serializer=messages.ArtifactRequest.SerializeToString,
            response_deserializer=messages.ArtifactChunk.FromString)
        stream = method(request, timeout=context.time_remaining(), wait_for_ready=True)
        context.add_callback(stream.cancel)
        try:
            yield from stream
        except grpc.RpcError as error:
            context.abort(error.code(), error.details())

    def start(self):
        self.server.start()

    def close(self):
        self.server.stop(0).wait(10)
        self.connection.close()
        self.pool.shutdown(wait=True)
