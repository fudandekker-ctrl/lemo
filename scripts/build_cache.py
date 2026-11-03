"""Checkout-owned, provenance-checked native dependencies and safe compiler caching."""
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess


class BuildCacheError(RuntimeError):
    pass


def sha(path):
    result = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()


def launcher(mode):
    if mode == 'off':
        return ''
    executable = shutil.which('ccache')
    if not executable and mode == 'ccache':
        raise BuildCacheError('ccache requested but not installed')
    return str(Path(executable).resolve()) if executable else ''


def identity(root, build_type):
    compilers = {}
    for name, fallback in [('CC', 'cc'), ('CXX', 'c++')]:
        executable = shutil.which(os.environ.get(name, fallback))
        if not executable:
            raise BuildCacheError('Compiler unavailable: ' + name)
        path = str(Path(executable).resolve())
        compilers[name] = [path, sha(path), subprocess.check_output([path, '--version'], text=True)]
    environment = {k: os.environ.get(k, '') for k in (
        'CFLAGS', 'CXXFLAGS', 'LDFLAGS', 'SDKROOT', 'MACOSX_DEPLOYMENT_TARGET',
        'CMAKE_OSX_ARCHITECTURES', 'CMAKE_TOOLCHAIN_FILE')}
    sdk = ''
    if platform.system() == 'Darwin':
        sdk = subprocess.check_output(['xcrun', '--show-sdk-path'], text=True).strip()
    return {'version': 1, 'build_type': build_type, 'system': platform.platform(),
            'machine': platform.machine(), 'compilers': compilers, 'environment': environment,
            'sdk': sdk, 'cmake': subprocess.check_output(['cmake', '--version'], text=True),
            'sources': {p: sha(root / p) for p in ('scripts/grpc-sources.json',
                'scripts/bootstrap_grpc.py', 'scripts/build_cache.py', 'cmake/GrpcSource.cmake')}}


def verified(prefix, expected):
    try:
        receipt = json.loads((prefix / 'cspark-build-receipt.json').read_text())
        if receipt['identity'] != expected or not receipt['files']:
            return False
        for relative, digest in receipt['files'].items():
            path = prefix / relative
            if not path.resolve().is_relative_to(prefix.resolve()) or not path.is_file() or sha(path) != digest:
                return False
        return True
    except (OSError, ValueError, KeyError):
        return False


def grpc_package(root, source, build_type, jobs, cache_launcher, command, prepare):
    root, source = Path(root).resolve(), Path(source).resolve()
    expected = identity(root, build_type)
    key = hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()[:20]
    directory = root / '.deps/test-runner/grpc-builds' / key
    prefix = directory / 'install'
    if not directory.resolve().is_relative_to(root) or not prefix.resolve().is_relative_to(root):
        raise BuildCacheError('Dependency build escapes its checkout')
    if verified(prefix, expected):
        return prefix
    if not prepare:
        raise BuildCacheError('Verified gRPC build missing or modified; run --prepare-only')
    if (prefix / 'cspark-build-receipt.json').exists():
        # Do not overwrite a modified install or another process's artifacts.
        raise BuildCacheError('gRPC install failed integrity checks: ' + str(prefix))
    project = directory / 'project'
    project.mkdir(parents=True, exist_ok=True)
    wrapper = ('cmake_minimum_required(VERSION 3.20)\nproject(cspark_grpc LANGUAGES C CXX)\n'
               'set(CMAKE_CXX_STANDARD 17)\nset(CMAKE_POSITION_INDEPENDENT_CODE ON)\n'
               'set(CSPARK_GRPC_INSTALL ON)\ninclude("' + str(root / 'cmake/GrpcSource.cmake') + '")\n')
    path = project / 'CMakeLists.txt'
    if not path.exists() or path.read_text() != wrapper:
        path.write_text(wrapper)
    command(['cmake', '-S', project, '-B', directory / 'build', '-G', 'Ninja',
             '-DCMAKE_BUILD_TYPE=' + build_type, '-DCMAKE_INSTALL_PREFIX=' + str(prefix),
             '-DCSPARK_GRPC_SOURCE=' + str(source),
             '-DCMAKE_C_COMPILER=' + expected['compilers']['CC'][0],
             '-DCMAKE_CXX_COMPILER=' + expected['compilers']['CXX'][0],
             '-DCMAKE_C_COMPILER_LAUNCHER=' + cache_launcher,
             '-DCMAKE_CXX_COMPILER_LAUNCHER=' + cache_launcher])
    command(['cmake', '--build', directory / 'build', '-j', str(jobs), '--target', 'install'])
    files = {str(p.relative_to(prefix)): sha(p) for p in sorted(prefix.rglob('*')) if p.is_file()}
    if not files:
        raise BuildCacheError('gRPC install produced no artifacts')
    (prefix / 'cspark-build-receipt.json').write_text(json.dumps({'identity': expected, 'files': files}, sort_keys=True))
    return prefix
