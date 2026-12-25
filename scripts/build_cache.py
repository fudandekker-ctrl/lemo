"""Checkout-owned, provenance-checked native dependencies and safe compiler caching."""
import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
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


# Audited against b115a500: these preparation implementations generated the
# exact initial JSON recipe below. Unknown old recipes are never normalized.
LEGACY_GRPC_RECIPE_SHA256 = '0adbed84e4fe3c401d5e9219eeea36f2580fe7a57b36eba53ffb95533985906d'
LEGACY_GRPC_SCRIPTS = {
    ('adce363f132003b34d449203cad251a9a27d5e66435cf26028f69dd679095a70',
     '347ca523534ddf6df6e8438ffae27a4b651f12915ecf07247568d53b13b9ec6c'),
    ('15784d6a9f25fd8a587c27081074eb50b9f90f4faa34c73af51b163c64d8cdaf',
     '347ca523534ddf6df6e8438ffae27a4b651f12915ecf07247568d53b13b9ec6c'),
}


def matching_identity(recorded, expected):
    if recorded == expected:
        return True
    try:
        sources = dict(recorded['sources'])
        if set(sources) != {'scripts/grpc-sources.json', 'scripts/bootstrap_grpc.py',
                            'scripts/build_cache.py', 'cmake/GrpcSource.cmake'}:
            return False
        scripts = (sources.pop('scripts/bootstrap_grpc.py'), sources.pop('scripts/build_cache.py'))
        if scripts not in LEGACY_GRPC_SCRIPTS:
            return False
        if expected['sources']['scripts/grpc-build-recipe.json'] != LEGACY_GRPC_RECIPE_SHA256:
            return False
        sources['scripts/grpc-build-recipe.json'] = LEGACY_GRPC_RECIPE_SHA256
        return dict(recorded, sources=sources) == expected
    except (KeyError, TypeError, ValueError):
        return False


GRPC_TOOLS = {'bin/protoc', 'bin/grpc_cpp_plugin'}
GRPC_REQUIRED = GRPC_TOOLS | {
    'lib/cmake/protobuf/protobuf-config.cmake', 'lib/cmake/grpc/gRPCConfig.cmake',
    'include/grpcpp/grpcpp.h', 'include/google/protobuf/message.h',
    'lib/libgrpc++.a', 'lib/libgrpc.a'}


def grpc_outputs(prefix):
    return (all((prefix / name).is_file() for name in GRPC_REQUIRED)
            and any((prefix / name).is_file() for name in ('lib/libprotobuf.a', 'lib/libprotobufd.a'))
            and all(os.access(prefix / name, os.X_OK) for name in GRPC_TOOLS))


def cxx_library(compiler, standard):
    # Clang can select a different GCC installation without changing its own binary.
    command = [str(compiler), *shlex.split(os.environ.get('CXXFLAGS', '')),
               '-std=c++' + str(standard), '-x', 'c++', '-E', '-dM', '-include', 'version', '-']
    try:
        macros = subprocess.check_output(command, input='', text=True)
    except (OSError, subprocess.CalledProcessError) as error:
        raise BuildCacheError('Cannot identify C++ standard library for ' + str(compiler)) from error
    tracked = {'__GLIBCXX__', '_GLIBCXX_RELEASE', '_GLIBCXX_USE_CXX11_ABI',
               '_LIBCPP_VERSION', '_LIBCPP_ABI_VERSION', '__cpp_lib_ranges_to_container'}
    library = {parts[1]: parts[2] for line in macros.splitlines()
               if len(parts := line.split(None, 2)) == 3 and parts[1] in tracked}
    if not library.keys() & {'__GLIBCXX__', '_LIBCPP_VERSION'}:
        raise BuildCacheError('Unknown C++ standard library for ' + str(compiler))
    return library


def identity(root, build_type, *, compiler=None, standard=17):
    compilers = {}
    for name, fallback in [('CC', 'cc'), ('CXX', 'c++')]:
        executable = shutil.which(compiler if compiler and name == 'CXX' else os.environ.get(name, fallback))
        if not executable:
            raise BuildCacheError('Compiler unavailable: ' + name)
        path = str(compiler) if compiler and name == 'CXX' else str(Path(executable).resolve())
        compilers[name] = [path, sha(path), subprocess.check_output([path, '--version'], text=True)]
    environment = {k: os.environ.get(k, '') for k in (
        'CFLAGS', 'CXXFLAGS', 'LDFLAGS', 'SDKROOT', 'MACOSX_DEPLOYMENT_TARGET',
        'CMAKE_OSX_ARCHITECTURES', 'CMAKE_TOOLCHAIN_FILE')}
    sdk = ''
    if platform.system() == 'Darwin':
        sdk = subprocess.check_output(['xcrun', '--show-sdk-path'], text=True).strip()
    inputs = {'version': 1, 'build_type': build_type, 'system': platform.platform(),
            'machine': platform.machine(), 'compilers': compilers, 'environment': environment,
            'sdk': sdk, 'cmake': subprocess.check_output(['cmake', '--version'], text=True),
            'sources': {p: sha(root / p) for p in ('scripts/grpc-sources.json',
                'scripts/grpc-build-recipe.json', 'cmake/GrpcSource.cmake')}}
    if platform.system() == 'Linux' and standard:
        inputs['cxx_library'] = cxx_library(compilers['CXX'][0], standard)
    return inputs


def verified(prefix, expected):
    try:
        receipt = json.loads((prefix / 'lemo-build-receipt.json').read_text())
        if (not matching_identity(receipt['identity'], expected)
                or not isinstance(receipt['files'], dict) or not grpc_outputs(prefix)):
            return False
        actual = {str(path.relative_to(prefix)) for path in prefix.rglob('*') if path.is_file()}
        if actual - {'lemo-build-receipt.json', 'package.json'} != set(receipt['files']):
            return False
        for relative, digest in receipt['files'].items():
            path = prefix / relative
            if not path.resolve().is_relative_to(prefix.resolve()) or not path.is_file() or sha(path) != digest:
                return False
        return True
    except (OSError, ValueError, KeyError, TypeError):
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
    if (prefix / 'lemo-build-receipt.json').exists():
        # Do not overwrite a modified install or another process's artifacts.
        raise BuildCacheError('gRPC install failed integrity checks: ' + str(prefix))
    project = directory / 'project'
    project.mkdir(parents=True, exist_ok=True)
    recipe = json.loads((root / 'scripts/grpc-build-recipe.json').read_text())
    if recipe['format'] != 1:
        raise BuildCacheError('Unsupported gRPC build recipe')
    values = {'root': str(root), 'project': str(project), 'build': str(directory / 'build'),
              'prefix': str(prefix), 'source': str(source), 'build_type': build_type,
              'cc': expected['compilers']['CC'][0], 'cxx': expected['compilers']['CXX'][0],
              'launcher': cache_launcher, 'jobs': str(jobs)}
    path = project / 'CMakeLists.txt'
    wrapper = recipe['project'].format_map(values)
    if not path.exists() or path.read_text() != wrapper:
        path.write_text(wrapper)
    command([arg.format_map(values) for arg in recipe['configure']])
    command([arg.format_map(values) for arg in recipe['build']])
    files = {str(p.relative_to(prefix)): sha(p) for p in sorted(prefix.rglob('*')) if p.is_file()}
    if not grpc_outputs(prefix):
        raise BuildCacheError('gRPC install missing required libraries, headers, tools or CMake targets')
    if identity(root, build_type) != expected:
        raise BuildCacheError('gRPC build inputs changed during installation')
    (prefix / 'lemo-build-receipt.json').write_text(json.dumps({'identity': expected, 'files': files}, sort_keys=True))
    return prefix
