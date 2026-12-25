"""Small install trees for publisher, preflight and deployment contract tests."""
import platform

import build_cache
import native_package


GRPC_FILES = build_cache.GRPC_REQUIRED | {'lib/libprotobuf.a'}


def install_files(directory, names):
    files = {}
    for name in names:
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'fixture')
        if name in build_cache.GRPC_TOOLS or name in native_package.PG_TOOLS:
            path.chmod(0o755)
        files[name] = build_cache.sha(path)
    return files


def install_component(directory, name):
    if name == 'grpc':
        names = GRPC_FILES | {'lemo-build-receipt.json'}
    elif name == 'pg':
        names = native_package.PG_REQUIRED
    elif name == 'duckdb':
        names = ['duckdb.h', 'libduckdb.dylib' if platform.system() == 'Darwin' else 'libduckdb.so',
                 'cancel-build.json', 'source/src/include/duckdb.hpp',
                 *('source/' + header for header in native_package.DUCKDB_SOURCE_HEADERS)]
    else:
        raise ValueError(name)
    return install_files(directory, names)
