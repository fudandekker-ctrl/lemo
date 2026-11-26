"""Reuse a verified CMake configuration; Ninja still owns source dependency tracking."""
import hashlib
import json
import os
from pathlib import Path

from bootstrap_provenance import fingerprint
from build_cache import sha


def signature(root, command):
    inputs = [name for name in ('CMakeLists.txt', 'cmake', 'modules', 'modules/catalog/service/CMakeLists.txt',
                                'modules/catalog/service/arrow-package') if (Path(root) / name).exists()]
    value = {'command': list(map(str, command)), 'cmake_sources': fingerprint(root, inputs),
             'environment': {key: os.environ.get(key, '') for key in (
                 'CFLAGS', 'CXXFLAGS', 'LDFLAGS', 'SDKROOT', 'MACOSX_DEPLOYMENT_TARGET',
                 'CMAKE_PREFIX_PATH', 'PKG_CONFIG_PATH')}}
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def matches(build, expected):
    try:
        saved = json.loads((build / 'test-runner-configuration.json').read_text())
        return (saved['signature'] == expected and (build / 'build.ninja').is_file()
                and saved['cache_sha256'] == sha(build / 'CMakeCache.txt'))
    except (OSError, ValueError, KeyError):
        return False


def save(build, expected):
    path = build / 'test-runner-configuration.json'
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps({'signature': expected,
                                    'cache_sha256': sha(build / 'CMakeCache.txt')}) + '\n')
    temporary.replace(path)
