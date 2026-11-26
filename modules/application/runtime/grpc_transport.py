"""Typed gRPC calls and descriptor-driven test proxies."""
from functools import lru_cache
import importlib
import os
from pathlib import Path
import sys
import grpc

@lru_cache(maxsize=1)
def _messages():
    root = Path(__file__).resolve().parents[3]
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


def __getattr__(name):
    if name not in {'ProxyServer', 'RpcCall', 'forward'}:
        raise AttributeError(name)
    # Compatibility for existing test fixtures; production releases omit tests.
    import importlib.util
    root = Path(__file__).resolve().parents[3]
    key = '_lemo_rpc_test_proxy'
    if key not in sys.modules:
        spec = importlib.util.spec_from_file_location(key, root / 'tests/support/rpc_proxy.py')
        module = importlib.util.module_from_spec(spec)
        sys.modules[key] = module
        spec.loader.exec_module(module)
    return getattr(sys.modules[key], name)
