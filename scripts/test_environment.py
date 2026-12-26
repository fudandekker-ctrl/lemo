"""Pinned test environment preparation; all writes stay in the owning checkout."""
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import uuid

from bootstrap_provenance import (HUDI_SOURCES, HUDI_OUTPUTS, ORACLE_SOURCES,
                                  ORACLE_OUTPUTS, fingerprint, verify_receipt)

PYTHON_PACKAGES = {'duckdb': '2.0.0', 'pyiceberg': '0.10.0',
                   'pyarrow': '26.0.0', 'moto': '5.2.4', 'grpcio': '1.76.0', 'protobuf': '6.33.0'}


class EnvironmentError(RuntimeError):
    pass


def pytest_install_arguments(requirements):
    wheels = os.environ.get('LEMO_PYTEST_WHEEL_DIR')
    offline = ['--no-index', '--find-links', wheels] if wheels else []
    return ['--require-hashes', '--only-binary=:all:', *offline, '-r', requirements]


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def local_path(root, path):
    """Reject symlinks/paths escaping the checkout before any mutation."""
    root, path = Path(root).resolve(), Path(path).absolute()
    if not path.resolve().is_relative_to(root):
        raise EnvironmentError('Refusing to write outside this checkout: ' + str(path))
    return path


def load_module(root, name):
    spec = importlib.util.spec_from_file_location(name, Path(root) / 'scripts' / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def available_cpu_count():
    """Effective online/affinity/quota capacity, not a momentary idle sample."""
    cpus = os.cpu_count() or 2
    try:
        cpus = min(cpus, len(os.sched_getaffinity(0)))
    except (AttributeError, OSError):
        pass
    if platform.system() == 'Darwin':
        try:
            active = int(subprocess.check_output(['sysctl', '-n', 'hw.activecpu'], text=True, timeout=2))
            if active > 0:
                cpus = min(cpus, active)
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
    elif platform.system() == 'Linux':
        try:
            quota, period = Path('/sys/fs/cgroup/cpu.max').read_text().split()
            if quota != 'max':
                cpus = min(cpus, max(1, int(quota) // int(period)))
        except (OSError, ValueError, ZeroDivisionError):
            try:
                quota = int(Path('/sys/fs/cgroup/cpu/cpu.cfs_quota_us').read_text())
                period = int(Path('/sys/fs/cgroup/cpu/cpu.cfs_period_us').read_text())
                if quota > 0:
                    cpus = min(cpus, max(1, quota // period))
            except (OSError, ValueError, ZeroDivisionError):
                pass
    return max(1, cpus)


def available_memory_bytes():
    """Conservative available RAM estimate; never use swap as build capacity."""
    try:
        if platform.system() == 'Darwin':
            output = subprocess.check_output(['vm_stat'], text=True, timeout=2)
            page_size = int(re.search(r'page size of (\d+) bytes', output).group(1))
            pages = dict(re.findall(r'^Pages (free|inactive):\s+(\d+)', output, re.M))
            # Exclude active, wired and compressed pages, and avoid counting
            # speculative/purgeable categories on top of free/inactive pages.
            available = sum(int(pages[name]) for name in ('free', 'inactive')) * page_size
        elif platform.system() == 'Linux':
            counters = dict(re.findall(r'^(MemAvailable|MemFree|Buffers|Cached):\s+(\d+)',
                                      Path('/proc/meminfo').read_text(), re.M))
            available = (int(counters['MemAvailable']) if 'MemAvailable' in counters else
                         sum(int(counters[name]) for name in ('MemFree', 'Buffers', 'Cached'))) * 1024
            for limit_path, used_path in (
                    ('/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory.current'),
                    ('/sys/fs/cgroup/memory/memory.limit_in_bytes', '/sys/fs/cgroup/memory/memory.usage_in_bytes')):
                try:
                    limit = Path(limit_path).read_text().strip()
                    if limit == 'max':
                        continue
                    limit = int(limit)
                    if limit < 0:
                        raise ValueError('negative memory limit')
                except (OSError, ValueError):
                    continue
                available = min(available, limit)
                try:
                    used = int(Path(used_path).read_text())
                    if used < 0:
                        raise ValueError('negative memory usage')
                    available = min(available, max(0, limit - used))
                except (OSError, ValueError):
                    available = min(available, 2 * 1024**3)
                break
        else:
            return 2 * 1024**3
        return max(0, available)
    except (OSError, ValueError, KeyError, AttributeError, subprocess.SubprocessError):
        return 2 * 1024**3


def default_jobs(cpus=None, memory=None):
    cpus = available_cpu_count() if cpus is None else max(1, cpus)
    memory = available_memory_bytes() if memory is None else max(0, memory)
    cpu_budget = max(1, cpus - max(1, (cpus + 3) // 4))
    memory_budget = max(0, memory - max(2 * 1024**3, memory // 4))
    test_slots = max(1, memory_budget // (2 * 1024**3))
    compile_slots = max(1, memory_budget // (3 * 1024**3))
    return min(8, cpu_budget, test_slots), min(12, cpu_budget, compile_slots)


def python_versions(python):
    code = ('import importlib.metadata,json,duckdb; v={'
            + ','.join(repr(k) + ':importlib.metadata.version(' + repr(k) + ')'
                       for k in PYTHON_PACKAGES) + '}; '
            'assert duckdb.__version__==v["duckdb"]; print(json.dumps(v))')
    try:
        result = subprocess.run([str(python), '-c', code], text=True, capture_output=True, timeout=30,
                                env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1'))
        return json.loads(result.stdout) if result.returncode == 0 else {}
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return {}


def venv_python(explicit=None):
    candidates = ([str(explicit)] if explicit else [shutil.which('python3.12'), sys.executable] +
                  [shutil.which(name) for name in ('python3.11', 'python3.13', 'python3')])
    for candidate in dict.fromkeys(filter(None, candidates)):
        try:
            result = subprocess.run([candidate, '-c', 'import json,sys;print(json.dumps(list(sys.version_info[:2])))'],
                                    capture_output=True, text=True, timeout=10,
                                    env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1'))
            version = json.loads(result.stdout)
            if result.returncode == 0 and tuple(version) >= (3, 11):
                return candidate, '.'.join(map(str, version))
        except (OSError, ValueError, subprocess.TimeoutExpired):
            continue
    return None, 'unavailable'


def verify_duckdb(root, directory):
    try:
        pin = load_module(root, 'bootstrap_duckdb')
        target = pin.native_target()
        if target is None:
            return False
        _, _, library = pin.ARTIFACTS[target]
        if (directory / 'parquet-diagnostics.json').exists():
            from duckdb_parquet_diagnostics import verify
            return verify(directory, library)
        from bootstrap_duckdb_cancel import verified
        return verified(root, directory, library)
    except (OSError, ValueError, KeyError, StopIteration, tarfile.TarError):
        return False


def verify_pg(root, directory):
    from native_package import pg_outputs
    if not pg_outputs(directory):
        return False
    try:
        pin = load_module(root, 'bootstrap_pg')
        receipt = json.loads((directory / 'portal-build.json').read_text())
        version = subprocess.check_output([str(directory / 'install/bin/pg_config'), '--version'], text=True, timeout=10).strip()
        return (version == 'PostgreSQL ' + pin.VERSION
                and receipt.get('archive_sha256') == pin.SHA256
                and receipt.get('patch_sha256') == digest(Path(root) / 'patches/postgresql/0001-portal-engine.patch'))
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


def verify_extensions(root, directory):
    try:
        pin = load_module(root, 'bootstrap_duckdb_extensions')
        for name, checksum in pin.PLATFORM_PINS[pin.native_platform()].items():
            archive = directory / (name + '.gz')
            if digest(archive) != checksum:
                return False
            if hashlib.sha256(gzip.decompress(archive.read_bytes())).hexdigest() != digest(directory / (name + '.duckdb_extension')):
                return False
        return True
    except (OSError, ValueError, KeyError, EOFError):
        return False


def verify_boost(root, directory):
    return load_module(root, 'bootstrap_boost').verified(root, directory)


def java_home(explicit):
    candidates = [explicit, os.environ.get('JAVA_HOME')]
    if platform.system() == 'Darwin':
        result = subprocess.run(['/usr/libexec/java_home', '-v', '17'], capture_output=True, text=True)
        if result.returncode == 0:
            candidates.append(result.stdout.strip())
    java = shutil.which('java')
    if java:
        candidates.append(str(Path(java).resolve().parent.parent))
    for home in filter(None, candidates):
        result = subprocess.run([str(Path(home) / 'bin/java'), '-version'], capture_output=True, text=True)
        if result.returncode == 0 and 'version "17.' in result.stderr:
            return str(Path(home).resolve())
    raise EnvironmentError('JDK 17 required; pass --java-home PATH')


class Environment:
    def __init__(self, root, args, command):
        self.root, self.args, self.command = Path(root), args, command
        self.deps = self.root / '.deps'
        self.base = local_path(root, self.deps / 'test-runner')
        self.grpc = self.base / 'grpc-1.76.0'
        # Match every input checked by the Boost provenance receipt. A changed
        # receipt helper needs a new directory, never an overwrite of the old kit.
        self.boost = self.base / ('boost-1.84.0-' + fingerprint(self.root, [
            'scripts/bootstrap_boost.py', 'scripts/bootstrap_provenance.py', 'scripts/boost-headers.json'])[:12])
        self.hdfs_writer = Path(args.hdfs_writer_root).absolute() if getattr(args, 'hdfs_writer_root', None) else self.base / 'hdfs-writer'
        self.hdfspp = Path(args.hdfspp_root).absolute() if getattr(args, 'hdfspp_root', None) else self.base / 'hdfspp-3.4.2'
        self.duckdb = Path(args.duckdb_root).absolute() if args.duckdb_root else self.base / 'duckdb-2.0.0'
        self.diagnostic_source = None
        if getattr(args, 'duckdb_parquet_diagnostics', False):
            from duckdb_parquet_diagnostics import identity
            self.diagnostic_source = self.duckdb
            key = hashlib.sha256(json.dumps(identity(), sort_keys=True).encode()).hexdigest()[:12]
            self.duckdb = self.base / ('duckdb-parquet-diagnostics-' + key)
        self.pg = Path(args.pg_deps).absolute() if args.pg_deps else self.base / ('pg-' + digest(self.root / 'patches/postgresql/0001-portal-engine.patch')[:12])
        self.python_builder, builder_version = ((None, 'external') if args.test_python else venv_python(args.venv_python))
        self.python_builder_version = builder_version
        python_key = hashlib.sha256((json.dumps(PYTHON_PACKAGES, sort_keys=True) + builder_version).encode()).hexdigest()[:12]
        # Preserve argv[0]'s venv path: resolving its symlink selects base Python.
        self.python = Path(args.test_python).absolute() if args.test_python else self.base / ('python-' + python_key) / 'bin/python'
        if not args.test_python:
            for candidate in sorted(self.base.glob('python-' + python_key + '*')):
                if python_versions(candidate / 'bin/python') == PYTHON_PACKAGES:
                    self.python = candidate / 'bin/python'
                    break
        self.pytest_requirements = self.root / 'scripts/e2e-pytest-requirements.txt'
        self.pytest_python = self.base / ('pytest-' + digest(self.pytest_requirements)[:12]) / 'bin/python' if self.pytest_requirements.is_file() else None
        self.extensions = Path(args.extensions_dir).absolute() if args.extensions_dir else self.base / 'extensions-2.0.0'
        self.hudi = self.base / ('hudi-' + fingerprint(root, HUDI_SOURCES)[:12])
        self.oracle = self.base / ('metadata-oracle-' + fingerprint(root, ORACLE_SOURCES)[:12])
        self.metadata = local_path(root, self.root / Path(getattr(args, 'metadata_build_dir', None) or self.base / 'metadata-build'))
        self.fixture_sources = ['scripts/create_iceberg_fixture.py']
        self.fixture_outputs = ['fixture.txt', 'wrong-field.metadata.json', 'test',
                                'format-version.metadata.json', 'history-shape.metadata.json',
                                'missing-history.metadata.json', 'missing-statistics-path.metadata.json',
                                'absent-snapshot-ref.metadata.json', 'with-statistics.metadata.json']
        fixture_key = 'iceberg-fixture-' + fingerprint(root, self.fixture_sources)[:12]
        self.fixture = self.base / fixture_key
        for candidate in sorted(self.base.glob(fixture_key + '*')):
            if verify_receipt(root, candidate, self.fixture_sources, self.fixture_outputs):
                self.fixture = candidate
                break

    def bootstrap(self, name, arguments):
        for option in ('--destination', '--deps', '--build-dir'):
            if option in arguments:
                local_path(self.root, arguments[arguments.index(option) + 1])
        if name == 'bootstrap_cppgc.py':
            from cppgc_materials import ensure_source_material
            destination = Path(arguments[arguments.index('--destination') + 1])
            pins = json.loads((self.root / 'scripts/cppgc-sources.json').read_text())
            ensure_source_material(self.root, destination.parent / 'cppgc-material', pins)
            arguments = [*arguments, '--offline']
            offline = dict(os.environ, GIT_ALLOW_PROTOCOL='', GIT_NO_LAZY_FETCH='1',
                           GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull)
            self.command([sys.executable, self.root / 'scripts' / name, *arguments], env=offline)
            return
        self.command([sys.executable, self.root / 'scripts' / name, *arguments])

    def provision(self, option, name, arguments):
        if getattr(self.args, option) or option in getattr(self, 'reused', {}):
            raise EnvironmentError('--' + option.replace('_', '-') + ' is read-only and failed verification; omit it to prepare an isolated dependency')
        self.bootstrap(name, arguments)

    def cache_archives(self, cache):
        """Copy only immutable downloads; bootstrap still validates their pins."""
        if not cache:
            return
        if isinstance(cache, (list, tuple)):
            for source in cache:
                self.cache_archives(source)
            return
        cache = Path(cache).resolve()
        targets = [(self.deps / 'grpc-downloads', cache, tuple(pin['archive'] for pin in json.loads((self.root / 'scripts/grpc-sources.json').read_text()))),
                   (self.deps / 'boost-downloads', cache, ('multiprecision-*.tar.gz', 'config-*.tar.gz', 'boost-*.tar.gz')),
                   (self.duckdb, cache / 'duckdb', ('*.tar.gz',)),
                   (self.pg, cache, ('postgresql-*.tar.bz2',)),
                   (self.pg, cache / 'pg', ('postgresql-*.tar.bz2',)),
                   (self.deps, cache, ('avro-source.tar.gz', 'iceberg-cpp-source.tar.gz', 'pyarrow-25*.whl',
                                       'croaring-v4.7.1.tar.gz', 'apache-arrow-nanoarrow-0.9.0.tar.gz',
                                       'utf8proc-2.10.0.tar.gz', 'nlohmann-json-3.11.3.tar.xz')),
                   (self.extensions, cache / 'duckdb_extensions', ('*.gz',))]
        for destination, origin, patterns in targets:
            if ((destination == self.duckdb and self.args.duckdb_root)
                    or (destination == self.pg and self.args.pg_deps)
                    or (destination == self.extensions and self.args.extensions_dir)):
                continue
            for pattern in patterns:
                for source in origin.glob(pattern):
                    target = local_path(self.root, destination / source.name)
                    if not target.exists():
                        target.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(source, target)
        # Boost's downloader also caches individual Git blobs. Import only
        # manifest-listed download objects, checking their content identities;
        # an installed include tree or another checkout's build is not input.
        if (cache / 'boost-downloads').is_dir():
            boost_pin = load_module(self.root, 'bootstrap_boost')
            for module in boost_pin.manifest(self.root)['modules']:
                name = module['repository'].split('/')[-1] + '-' + module['commit']
                for entry in module['files']:
                    source = cache / 'boost-downloads' / name / entry['path']
                    if not source.is_file():
                        continue
                    data = source.read_bytes()
                    boost_pin.validate_bytes(entry, data)
                    target = local_path(self.root, self.deps / 'boost-downloads' / name / entry['path'])
                    if target.exists():
                        boost_pin.validate_bytes(entry, target.read_bytes())
                    else:
                        target.parent.mkdir(parents=True, exist_ok=True)
                        temporary = target.with_name(target.name + '.' + uuid.uuid4().hex[:8] + '.partial')
                        temporary.write_bytes(data)
                        temporary.replace(target)
        # Bootstrap checks the explicit pins before supplying file URLs. Copy
        # archives only, never generated CMake, sources, libraries or objects.
        cached_names = {'v4.7.1.tar.gz': 'croaring-v4.7.1.tar.gz',
                        'apache-arrow-nanoarrow-0.9.0.tar.gz': 'apache-arrow-nanoarrow-0.9.0.tar.gz',
                        'utf8proc-2.10.0.tar.gz': 'utf8proc-2.10.0.tar.gz',
                        'json.tar.xz': 'nlohmann-json-3.11.3.tar.xz'}
        for build in (cache / 'metadata-build', cache / 'test-runner/metadata-build'):
            for source in build.glob('_deps/*-subbuild/*-populate-prefix/src/*'):
                if source.is_file() and source.name in cached_names:
                    target = local_path(self.root, self.deps / cached_names[source.name])
                    target.parent.mkdir(parents=True, exist_ok=True)
                    if target.exists():
                        if digest(target) == digest(source):
                            continue
                        target.rename(target.with_name(target.name + '.retained-' + uuid.uuid4().hex[:8]))
                    shutil.copyfile(source, target)

    def ensure(self, features, prepare):
        errors = []

        def require(ok, message, action):
            if not ok():
                if prepare:
                    action()
                    if not ok():
                        raise EnvironmentError('Preparation verification failed: ' + message)
                else:
                    errors.append(message)

        if prepare:
            local_path(self.root, self.deps).mkdir(exist_ok=True)
            self.base.mkdir(exist_ok=True)
            self.cache_archives(self.args.cache_from)
            archive = getattr(self.args, 'pg_source_archive', None)
            if archive:
                target = local_path(self.root, self.pg / 'postgresql-17.4.tar.bz2')
                target.parent.mkdir(parents=True, exist_ok=True)
                if not target.exists():
                    shutil.copyfile(archive, target)
                elif digest(target) != digest(archive):
                    raise EnvironmentError('PostgreSQL source archive differs; preserving existing preparation')
        if 'native' in features:
            from dependency_reuse import grpc_install
            self.reused = {}
            native_verified = set()
            self.grpc_prefix = ''
            explicit_grpc = getattr(self.args, 'grpc_prefix', None)
            if explicit_grpc and self.args.grpc_build != 'cached':
                raise EnvironmentError('--grpc-prefix requires --grpc-build cached')
            duckdb_cache = getattr(self.args, 'duckdb_dependency_cache', None)
            if duckdb_cache and (self.args.duckdb_root or self.diagnostic_source):
                raise EnvironmentError('Shared DuckDB cache cannot replace an explicit or diagnostic install')
            package_mode = (getattr(self.args, 'dependency_reuse', 'off') == 'auto'
                            and self.args.grpc_build == 'cached'
                            and not (self.args.duckdb_root or self.args.pg_deps or explicit_grpc or self.diagnostic_source or duckdb_cache))
            if package_mode:
                if getattr(self.args, 'dependency_archive', None) or getattr(self.args, 'native_package_only', False):
                    from native_package import acquire
                    kit = acquire(self, prepare)
                    self.duckdb, self.pg, self.grpc_prefix = kit / 'duckdb', kit / 'pg', str(kit / 'grpc')
                else:
                    from component_package import acquire_all
                    components = acquire_all(self, prepare)
                    self.duckdb, self.pg, self.grpc_prefix = components['duckdb'], components['pg'], str(components['grpc'])
                native_verified = {'duckdb_root', 'pg_deps'}
                self.reused = {'duckdb_root': str(self.duckdb), 'pg_deps': str(self.pg)}
            elif self.args.grpc_build == 'cached':
                if self.args.dependency_reuse == 'auto' and not explicit_grpc:
                    from component_package import acquire, cache_root
                    prefix = acquire(self, cache_root(self), 'grpc', prepare)
                else:
                    prefix = grpc_install(self.root, [self.root], self.args.build_type, explicit_grpc)
                self.grpc_prefix = str(prefix) if prefix else ''
                if self.grpc_prefix:
                    print('Reusing verified read-only gRPC: ' + str(self.grpc_prefix), flush=True)
            if self.args.dependency_reuse == 'auto' and not package_mode:
                from component_package import acquire, cache_root
                if not self.args.duckdb_root and not self.diagnostic_source and not duckdb_cache:
                    self.duckdb = acquire(self, cache_root(self), 'duckdb', prepare)
                    native_verified.add('duckdb_root')
                if not self.args.pg_deps:
                    self.pg = acquire(self, cache_root(self), 'pg', prepare)
                    native_verified.add('pg_deps')
            if duckdb_cache:
                from duckdb_package import acquire
                self.duckdb = acquire(self, duckdb_cache, prepare)
                native_verified.add('duckdb_root')
            grpc_pin = load_module(self.root, 'bootstrap_grpc')
            if not self.grpc_prefix:
                require(lambda: grpc_pin.verified(self.grpc), 'gRPC source archive/provenance checksums mismatch',
                        lambda: self.bootstrap('bootstrap_grpc.py', ['--destination', self.grpc, '--jobs', str(self.args.build_jobs)]))
            if self.diagnostic_source:
                require(lambda: verify_duckdb(self.root, self.duckdb), 'Diagnostic DuckDB source/library/patch mismatch',
                        lambda: self.bootstrap('bootstrap_duckdb.py', ['--cpp', '--parquet-diagnostics',
                                                                   '--destination', self.duckdb, '--jobs', str(self.args.build_jobs)] +
                                               (['--source-root', self.diagnostic_source] if self.args.duckdb_root else [])))
            else:
                require(lambda: 'duckdb_root' in native_verified or verify_duckdb(self.root, self.duckdb), 'DuckDB C++ archive/library/headers mismatch',
                        lambda: self.provision('duckdb_root', 'bootstrap_duckdb.py', ['--cpp', '--request-cancellation', '--jobs', str(self.args.build_jobs), '--destination', self.duckdb]))
            require(lambda: 'pg_deps' in native_verified or verify_pg(self.root, self.pg), 'PG version/patch provenance mismatch',
                    lambda: self.provision('pg_deps', 'bootstrap_pg.py', ['--deps', self.pg, '--jobs', str(self.args.build_jobs)]))
            if self.args.dependency_reuse == 'auto':
                from sdk_package import acquire
                self.boost = acquire(self, 'boost', prepare)
            else:
                require(lambda: verify_boost(self.root, self.boost), 'Boost header archive/provenance mismatch',
                        lambda: self.bootstrap('bootstrap_boost.py', ['--destination', self.boost]))
        if 'cppgc' in features:
            from cppgc_package import acquire
            self.cppgc = acquire(self, prepare)
        if 'hdfs_writer' in features:
            sdk = load_module(self.root, 'bootstrap_hdfs_extension')
            writer_arguments = ['--destination', self.hdfs_writer, '--jobs', str(self.args.build_jobs)]
            if getattr(self.args, 'hdfs_writer_git_bundle', None):writer_arguments += ['--git-bundle', self.args.hdfs_writer_git_bundle]
            if self.args.dependency_reuse == 'auto' and not self.args.hdfs_writer_root:
                from sdk_package import acquire
                self.hdfs_writer = acquire(self, 'hdfs_writer', prepare)
            else:
                require(lambda: sdk.verified(self.root, self.hdfs_writer), 'native HDFS writer provenance mismatch',
                        lambda: self.provision('hdfs_writer_root', 'bootstrap_hdfs_extension.py', writer_arguments))
        if 'hdfspp' in features:
            sdk = load_module(self.root, 'bootstrap_hdfspp')
            if not getattr(self, 'grpc_prefix', ''):
                if 'native' not in features or self.args.grpc_build != 'cached':
                    raise EnvironmentError('native HDFS SDK requires cached native gRPC dependencies')
                import build_cache
                self.grpc_prefix = str(build_cache.grpc_package(
                    self.root, self.grpc, self.args.build_type, self.args.build_jobs,
                    build_cache.launcher(self.args.compiler_cache), self.command, prepare))
                if prepare:
                    staging = local_path(self.root, Path(self.grpc_prefix).parent / 'build')
                    if staging.is_symlink():
                        raise EnvironmentError('Refusing symlinked dependency staging directory')
                    if staging.is_dir():
                        shutil.rmtree(staging)
            arguments = ['--destination', self.hdfspp, '--grpc-prefix', self.grpc_prefix, '--jobs', str(self.args.build_jobs)]
            cache = getattr(self.args, 'hdfspp_archive_cache', None)
            if cache: arguments += ['--archive-cache', cache]
            if self.args.dependency_reuse == 'auto' and not self.args.hdfspp_root:
                from sdk_package import acquire
                self.hdfspp = acquire(self, 'hdfspp', prepare, self.grpc_prefix)
            else:
                require(lambda: sdk.verified(self.root, self.hdfspp, self.grpc_prefix), 'native HDFS SDK provenance mismatch',
                        lambda: self.provision('hdfspp_root', 'bootstrap_hdfspp.py', arguments))
        if 'python' in features:
            def prepare_python():
                if self.args.test_python:
                    raise EnvironmentError('--test-python is read-only and does not match pinned packages')
                if self.python_builder is None:
                    raise EnvironmentError('Pinned DuckDB/PyArrow need Python >=3.11; install it or pass --venv-python PATH')
                from repository_downloads import manifest as downloads_manifest
                if downloads_manifest(self.root, required=False) is not None and self.python_builder_version != '3.12':
                    raise EnvironmentError('Repository wheels require CPython 3.12; pass --venv-python PATH')
                destination = self.python.parent.parent
                if destination.exists():
                    # Preserve interrupted/old environments instead of repairing
                    # a directory that another process might already be using.
                    destination = destination.with_name(destination.name + '-' + uuid.uuid4().hex[:8])
                    self.python = destination / 'bin/python'
                local_path(self.root, destination)
                self.command([self.python_builder, '-m', 'venv', destination])
                from repository_downloads import python_arguments
                offline = python_arguments(self.root)
                if offline is not None:
                    self.command([self.python, '-m', 'pip', 'install', *offline])
                    return
                self.command([self.python, '-m', 'pip', 'install', 'duckdb==2.0.0',
                              'pyiceberg[sql-sqlite,pyarrow]==0.10.0', 'pyarrow==26.0.0', 'moto[server]==5.2.4', 'grpcio==1.76.0', 'protobuf==6.33.0'])
            require(lambda: python_versions(self.python) == PYTHON_PACKAGES, 'Python package versions mismatch', prepare_python)
        if 'pytest' in features:
            def pytest_ready():
                if self.pytest_python is None or not self.pytest_python.is_file():
                    return False
                pinned = [line.split()[0].split('==') for line in self.pytest_requirements.read_text().splitlines()]
                code = 'from importlib.metadata import version; assert all(version(k)==v for k,v in ' + repr(pinned) + ')'
                return subprocess.run([self.pytest_python, '-c', code], capture_output=True, timeout=30).returncode == 0

            def prepare_pytest():
                builder, version = venv_python(self.args.venv_python)
                if builder is None or version != '3.12':
                    raise EnvironmentError('pytest requires the managed CPython 3.12 builder')
                destination = self.pytest_python.parent.parent
                if destination.exists():
                    destination = destination.with_name(destination.name + '-' + uuid.uuid4().hex[:8])
                    self.pytest_python = destination / 'bin/python'
                local_path(self.root, destination)
                self.command([builder, '-m', 'venv', destination])
                self.command([self.pytest_python, '-m', 'pip', 'install',
                              *pytest_install_arguments(self.pytest_requirements)])

            require(pytest_ready, 'Managed pytest environment is missing or mismatched', prepare_pytest)
        if 'extensions' in features:
            require(lambda: verify_extensions(self.root, self.extensions), 'DuckDB extension checksums mismatch',
                    lambda: self.provision('extensions_dir', 'bootstrap_duckdb_extensions.py', ['--destination', self.extensions]))
            if not errors:
                self.command([self.python, '-c',
                              'import duckdb,sys; c=duckdb.connect(); '
                              '[c.execute("LOAD "+chr(39)+p.replace(chr(39),chr(39)*2)+chr(39)) for p in sys.argv[1:]]',
                              *[self.extensions / (name + '.duckdb_extension') for name in ('avro', 'httpfs', 'iceberg')]])
        if features & {'hudi', 'oracle'}:
            home = java_home(self.args.java_home)
            if 'hudi' in features:
                require(lambda: verify_receipt(self.root, self.hudi, HUDI_SOURCES, HUDI_OUTPUTS), 'Hudi/oracle source or build receipt mismatch',
                        lambda: self.bootstrap('bootstrap_hudi.py', ['--java-home', home, '--with-oracle', '--destination', self.hudi]))
            if 'oracle' in features:
                require(lambda: verify_receipt(self.root, self.oracle, ORACLE_SOURCES, ORACLE_OUTPUTS), 'Metadata oracle source/build receipt mismatch',
                        lambda: self.bootstrap('bootstrap_metadata_oracle.py', ['--java-home', home, '--destination', self.oracle]))
        if 'metadata' in features:
            from metadata_package import acquire
            self.metadata_prefix = acquire(self, prepare)
        if 'metadata_hdfs' in features:
            sdk = load_module(self.root, 'bootstrap_hdfspp')
            compiler = self.metadata_configuration()['compiler']
            self.metadata_hdfspp = self.base / ('metadata-hdfspp-' + self.metadata_prefix.name)
            arguments = ['--destination', self.metadata_hdfspp, '--grpc-prefix', self.metadata_prefix,
                         '--compiler', compiler, '--jobs', str(self.args.build_jobs)]
            if self.args.hdfspp_archive_cache:
                arguments += ['--archive-cache', self.args.hdfspp_archive_cache]
            if self.args.dependency_reuse == 'auto':
                from sdk_package import acquire
                self.metadata_hdfspp = acquire(self, 'hdfspp', prepare, self.metadata_prefix, compiler)
            else:
                require(lambda: sdk.verified(self.root, self.metadata_hdfspp, self.metadata_prefix, compiler),
                        'metadata libhdfspp SDK provenance mismatch',
                        lambda: self.bootstrap('bootstrap_hdfspp.py', arguments))
        if 'fixture' in features:
            def prepare_fixture():
                from bootstrap_provenance import write_receipt
                if self.fixture.exists():
                    self.fixture = self.fixture.with_name(self.fixture.name + '-' + uuid.uuid4().hex[:8])
                local_path(self.root, self.fixture)
                self.command([self.python, self.root / 'scripts/create_iceberg_fixture.py', self.fixture])
                write_receipt(self.root, self.fixture, self.fixture_sources, self.fixture_outputs)
            require(lambda: verify_receipt(self.root, self.fixture, self.fixture_sources, self.fixture_outputs),
                    'Iceberg fixture/source receipt mismatch', prepare_fixture)
        if errors:
            raise EnvironmentError('; '.join(errors) + '; run with --prepare-only first')
        # Verify the actual native library, not just a copied manifest.
        if 'native' in features:
            if hasattr(self, 'package_info'):
                self.command([sys.executable, '-c',
                    'import pathlib,subprocess,sys; p=pathlib.Path(sys.argv[1]).resolve(); '
                    'subprocess.run([str(p/"bin/psql"),"--version"],check=True); '
                    'paths=[subprocess.check_output([str(p/"bin/pg_config"),option],text=True).strip() '
                    'for option in ("--sharedir","--includedir-server","--pkglibdir")]; '
                    'assert all(pathlib.Path(value).resolve().is_relative_to(p) for value in paths),paths',
                    self.pg / 'install'])
            library = self.duckdb / ('libduckdb.dylib' if platform.system() == 'Darwin' else 'libduckdb.so')
            self.command([sys.executable, '-c',
                          'import ctypes,sys; d=ctypes.CDLL(sys.argv[1]); d.duckdb_library_version.restype=ctypes.c_char_p; '
                          'assert d.duckdb_library_version().decode().removeprefix("v")=="2.0.0"', library])

    def metadata_configuration(self):
        compiler = self.args.metadata_compiler or os.environ.get('CXX') or (
            '/opt/homebrew/opt/llvm/bin/clang++'
            if Path('/opt/homebrew/opt/llvm/bin/clang++').exists() else 'clang++')
        executable = shutil.which(compiler)
        if not executable:
            raise EnvironmentError('C++23 compiler missing: ' + compiler)
        # argv[0] selects the C++ driver even when clang++ links to clang.
        # Hash the actual bytes without replacing the invocation path.
        path = str(Path(executable).absolute())
        from build_cache import launcher
        return {'compiler': path, 'compiler_sha256': digest(path),
                'compiler_launcher': launcher(self.args.compiler_cache),
                'debug_link_mode': getattr(self.args, 'debug_link_mode', 'standard'),
                'build_type': self.args.build_type, 'hudi_bridge': str(self.hudi / 'run'),
                'hdfspp': str(self.metadata_hdfspp) if hasattr(self, 'metadata_hdfspp') else '',
                'hdfs_writer': str(self.hdfs_writer) if hasattr(self, 'metadata_hdfspp') else '',
                'environment': {name: os.environ.get(name, '') for name in
                                ('CFLAGS', 'CXXFLAGS', 'LDFLAGS', 'SDKROOT', 'MACOSX_DEPLOYMENT_TARGET')}}

    def build_metadata(self):
        configuration = self.metadata_configuration()
        local_path(self.root, self.metadata)
        cache = self.metadata / 'CMakeCache.txt'
        if cache.exists() and ('CMAKE_HOME_DIRECTORY:INTERNAL=' + str(self.root / 'modules/catalog/service')) not in cache.read_text().splitlines():
            raise EnvironmentError('Metadata build belongs to another source checkout')
        import project_build
        configure = [sys.executable, self.root / 'scripts/configure_metadata.py',
                     '--compiler', configuration['compiler'], '--build-type', self.args.build_type,
                     '--build-dir', self.metadata, '--compiler-launcher', configuration['compiler_launcher'],
                     '--hudi-bridge', self.hudi / 'run', '--dependency-prefix', self.metadata_prefix,
                     '--hdfspp-root', configuration['hdfspp'], '--hdfs-writer-root', configuration['hdfs_writer'],
                     '--googletest']
        requested = project_build.signature(self.root, configure + [configuration['debug_link_mode']])
        if not project_build.matches(self.metadata, requested):
            self.command(configure)
        else:
            print('Metadata CMake configuration unchanged; Ninja checks tracked inputs', flush=True)
        self.command(['cmake', '--build', self.metadata, '-j', str(self.args.build_jobs)])
        project_build.save(self.metadata, requested)

    def cmake_arguments(self, features):
        return ['-DLEMO_HDFS_WRITER_ROOT=' + (str(self.hdfs_writer) if 'hdfs_writer' in features else ''), '-DLEMO_HDFSPP_ROOT=' + (str(self.hdfspp) if 'hdfspp' in features else ''), '-DLEMO_GRPC_SOURCE=' + str(self.grpc), '-DDUCKDB_ROOT=' + str(self.duckdb), '-DLEMO_PG_FRONTEND_DEPS=' + str(self.pg),
                '-DLEMO_BOOST_ROOT=' + str(self.boost),
                '-DLEMO_CPPGC_ROOT=' + (str(self.cppgc) if 'cppgc' in features else ''),
                '-UDUCKDB_INCLUDE_DIR', '-UDUCKDB_LIBRARY',
                '-DLEMO_DUCKDB_EXTENSIONS=' + str(self.extensions),
                '-DLEMO_HUDI_BRIDGE=' + str(self.hudi / 'run'),
                '-DLEMO_HUDI_TEST_ORACLE=' + str(self.hudi / 'oracle'),
                '-DLEMO_METADATA_ORACLE=' + str(self.oracle / 'run'),
                '-DLEMO_METADATA_BINARY=' + str(self.metadata / 'lemo-metadata'),
                '-DLEMO_WITH_STANDALONE_HOST=' + ('ON' if getattr(self.args,'standalone_host',False) else 'OFF'),
                '-DLEMO_METADATA_PREFIX=' + (str(self.metadata_prefix) if getattr(self.args,'standalone_host',False) else ''),
                '-DLEMO_METADATA_CXX_COMPILER=' + (self.metadata_configuration()['compiler'] if getattr(self.args,'standalone_host',False) else ''),
                '-DLEMO_PYTEST_PYTHON=' + (str(self.pytest_python) if 'pytest' in features else ''),
                '-DLEMO_S3_TEST_PYTHON=' + (str(self.python) if 'python' in features else ''),
                '-DLEMO_ICEBERG_FIXTURE=' + (str(self.fixture) if 'fixture' in features else ''),
                '-DLEMO_TEST_PARALLEL_JOBS=' + str(self.args.jobs)]

    def identity(self, features):
        paths = {'duckdb': str(self.duckdb), 'pg': str(self.pg), 'grpc': str(self.grpc),
                 'grpc_commit': load_module(self.root, 'bootstrap_grpc').COMMIT} if 'native' in features else {}
        if 'native' in features:
            paths['grpc_prefix'] = getattr(self, 'grpc_prefix', '')
            paths['boost'] = str(self.boost)
            paths['boost_receipt'] = digest(self.boost / 'bootstrap-provenance.json')
        if 'cppgc' in features:
            paths['cppgc'] = str(self.cppgc)
            paths['cppgc_receipt'] = digest(self.cppgc / 'bootstrap-provenance.json')
        if 'hdfs_writer' in features:
            paths['hdfs_writer'] = str(self.hdfs_writer)
            paths['hdfs_writer_receipt'] = digest(self.hdfs_writer / 'receipt.json')
        if 'hdfspp' in features:
            paths['hdfspp'] = str(self.hdfspp)
            paths['hdfspp_receipt'] = digest(self.hdfspp / 'receipt.json')
        if 'metadata_hdfs' in features:
            paths['metadata_hdfspp'] = str(self.metadata_hdfspp)
            paths['metadata_hdfspp_receipt'] = digest(self.metadata_hdfspp / 'receipt.json')
        if 'metadata' in features:
            paths['metadata_prefix'] = str(self.metadata_prefix)
        for feature, value in [('python', self.python), ('extensions', self.extensions),
                               ('hudi', self.hudi), ('oracle', self.oracle), ('metadata', self.metadata)]:
            if feature in features:
                paths[feature] = str(value)
        if 'pytest' in features:
            paths['pytest_python'] = str(self.pytest_python)
            paths['pytest_requirements_sha256'] = digest(self.pytest_requirements)
        if 'python' in features:
            paths['python_versions'] = python_versions(self.python)
        return paths
