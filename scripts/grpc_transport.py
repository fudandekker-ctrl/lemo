"""Typed gRPC calls and descriptor-driven test proxies."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import lru_cache
import importlib
import os
from pathlib import Path
import sys
import grpc

@lru_cache(maxsize=1)
def _messages():
    root = Path(__file__).resolve().parents[1]
    generated = root / 'build/generated'
    if not generated.is_dir():
        generated = root / 'build/test-runner/generated'
    sys.path.insert(0, environment_module_directory(generated))
    return importlib.import_module('transport_pb2')

OPTIONS = (('grpc.enable_retries', 0), ('grpc.max_receive_message_length', 8 * 1024 * 1024 + 1024),
           ('grpc.max_send_message_length', 8 * 1024 * 1024 + 1024))


def environment_module_directory(default):
    from parameter_names import canonical_environment
    values = {value for key, value in os.environ.items()
              if canonical_environment(key) == 'LEMO_RPC_PYTHON_MODULE_DIRECTORY'}
    if len(values) > 1:
        raise ValueError('conflicting environment settings: RPC Python module directory')
    return next(iter(values), str(default))


def channel(endpoint):
    return grpc.insecure_channel(endpoint, options=OPTIONS)


def message_class(descriptor):
    from google.protobuf.message_factory import GetMessageClass
    return GetMessageClass(descriptor)


def method_descriptor(service, method):
    return _messages().DESCRIPTOR.services_by_name[service].methods_by_name[method]


def call(connection, service, method, request=None, timeout=5):
    descriptor = method_descriptor(service, method)
    if request is None:
        request = message_class(descriptor.input_type)()
    operation = connection.unary_unary('/' + descriptor.full_name.rsplit('.', 1)[0] + '/' + descriptor.name,
        request_serializer=message_class(descriptor.input_type).SerializeToString,
        response_deserializer=message_class(descriptor.output_type).FromString)
    return operation(request, timeout=timeout, wait_for_ready=True)


@dataclass(frozen=True)
class RpcCall:
    service: str
    method: str
    message: object


def forward(connection, request, timeout=5):
    return call(connection, request.service, request.method, request.message, timeout)


class ProxyServer:
    def __init__(self, upstream, handle):
        messages = _messages()
        self.connection = channel(upstream)
        self.pool = ThreadPoolExecutor(max_workers=16)
        self.server = grpc.server(self.pool, options=OPTIONS, maximum_concurrent_rpcs=32)
        for service in messages.DESCRIPTOR.services_by_name.values():
            handlers = {}
            for method in service.methods:
                request_class, response_class = message_class(method.input_type), message_class(method.output_type)
                if method.server_streaming:
                    def stream(request, context, method=method, service=service):
                        return self.download(service, method, request, context)
                    handlers[method.name] = grpc.unary_stream_rpc_method_handler(stream,
                        request_deserializer=request_class.FromString, response_serializer=response_class.SerializeToString)
                else:
                    def invoke(request, context, method=method, service=service):
                        try:
                            return handle(RpcCall(service.name, method.name, request), context, self.connection)
                        except grpc.RpcError as error:
                            context.abort(error.code(), error.details())
                    handlers[method.name] = grpc.unary_unary_rpc_method_handler(invoke,
                        request_deserializer=request_class.FromString, response_serializer=response_class.SerializeToString)
            self.server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(service.full_name, handlers),))
        port = self.server.add_insecure_port('127.0.0.1:0')
        self.endpoint = '127.0.0.1:' + str(port)

    def download(self, service, method, request, context):
        operation = self.connection.unary_stream('/' + service.full_name + '/' + method.name,
            request_serializer=message_class(method.input_type).SerializeToString,
            response_deserializer=message_class(method.output_type).FromString)
        stream = operation(request, timeout=context.time_remaining(), wait_for_ready=True)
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
