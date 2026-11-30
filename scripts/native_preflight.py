"""Read-only preparation plan for the selected daily native dependency closure."""
import json
import os
import subprocess
from pathlib import Path

import repository_downloads as downloads


def component_cache(environment):
    cache = Path(environment.args.dependency_cache or os.environ.get('CSPARK_DEPENDENCY_CACHE',
        Path.home() / '.cache/cspark/native-v1')).expanduser().resolve()
    from dependency_reuse import checkouts
    if any(cache.is_relative_to(checkout) for checkout in checkouts(environment.root)):
        raise RuntimeError('Native component cache must be outside all worktrees')
    return cache


def component_ready(environment, name):
    import component_package as package
    import native_package
    from test_environment import verify_duckdb, verify_pg
    from dependency_reuse import grpc_install
    args = environment.args
    explicit = getattr(args, {'duckdb': 'duckdb_root', 'pg': 'pg_deps', 'grpc': 'grpc_prefix'}[name], None)
    if name == 'duckdb' and args.duckdb_parquet_diagnostics:
        # Here --duckdb-root supplies read-only archives, not the diagnostic SDK.
        explicit = None
    if explicit:
        if name == 'grpc':
            grpc_install(environment.root, [], args.build_type, explicit)
            return str(explicit)
        verify = verify_duckdb if name == 'duckdb' else verify_pg
        if not verify(environment.root, Path(explicit)):
            raise RuntimeError('Explicit ' + name + ' installation failed verification')
        return str(explicit)
    # Preserve explicit aggregate archives and the established optional modes.
    package_mode = (args.dependency_reuse == 'auto' and args.grpc_build == 'cached'
                    and not (name == 'duckdb' and (args.duckdb_dependency_cache or args.duckdb_parquet_diagnostics)))
    if package_mode:
        if args.dependency_archive or args.native_package_only:
            try:
                return str(native_package.acquire(environment, False) / name)
            except native_package.PackageError as error:
                if 'missing' not in str(error).lower(): raise
            expected = native_package.identity(environment.root, args.build_type)
            archive = args.dependency_archive or component_cache(environment) / (native_package.key_for(expected) + '.tar.gz')
            if args.dependency_archive and not Path(archive).is_file():
                raise RuntimeError('Explicit aggregate archive unavailable: ' + str(archive))
            if Path(archive).is_file():
                import tempfile
                with tempfile.TemporaryDirectory(prefix='native-archive-check-') as temporary:
                    native_package.unpack(archive, Path(temporary), expected)
                return 'verified aggregate archive: ' + str(archive)
        else:
            cache = component_cache(environment)
            expected = package.identity(environment.root, name, args.build_type)
            directory = cache / 'components-v1' / name / native_package.key_for(expected)
            if ((cache / 'components-v1').is_symlink() or directory.parent.is_symlink() or
                    not directory.resolve().is_relative_to(cache)):
                raise RuntimeError('Native component cache path uses a symlink or escapes cache')
            if directory.exists() or directory.is_symlink():
                if directory.is_symlink() or not native_package.verify(directory, expected):
                    raise RuntimeError('Cached ' + name + ' component modified: ' + str(directory))
                return str(directory)
            for receipt in sorted(cache.glob('*/package.json')):
                if package.old_component_matches(environment.root, receipt.parent, name, expected):
                    return 'verified legacy component: ' + str(receipt.parent / name)
    if name == 'duckdb' and args.duckdb_dependency_cache:
        import duckdb_package
        existing = duckdb_package.lookup(environment.root, args.duckdb_dependency_cache)
        if existing: return str(existing)
    if name == 'duckdb':
        if package_mode:
            expected = package.identity(environment.root, name, args.build_type)
            source = package.duckdb_source(environment, expected['inputs']['toolchain'])
            if source is not None:
                return str(source)
        elif verify_duckdb(environment.root, environment.duckdb):
            return str(environment.duckdb)
    if name == 'pg':
        if not package_mode and verify_pg(environment.root, environment.pg): return str(environment.pg)
        expected = package.identity(environment.root, 'pg', args.build_type)
        source = environment.base / ('pg-component-' + native_package.key_for(expected))
        if package.pg_producer_matches(source, expected, environment.root): return str(source)
    if name == 'grpc' and args.grpc_build == 'cached':
        existing = grpc_install(environment.root, [environment.root], args.build_type)
        if existing: return str(existing)
    return None


def source_archive(environment, name, expected, local, cache_paths=()):
    if not downloads.configured_directory():
        candidates = [Path(local) / name, *[Path(p) / name for p in cache_paths]]
        for candidate in candidates:
            if candidate.exists() or candidate.is_symlink():
                if candidate.is_symlink() or not candidate.is_file() or downloads.sha256(candidate) != expected:
                    raise RuntimeError('Local preparation archive checksum mismatch: ' + str(candidate))
                return str(candidate)
    return str(downloads.archive(environment.root, name, expected))


def component_sources(environment, name):
    root = environment.root
    caches = list(map(Path, environment.args.cache_from or []))
    if name == 'duckdb':
        import bootstrap_duckdb as pin
        import bootstrap_duckdb_cancel as adapter
        target = pin.native_target()
        if target is None: raise RuntimeError('Unsupported DuckDB native platform')
        cache_paths = [p / 'duckdb' for p in caches]
        if environment.args.duckdb_root and getattr(environment, 'diagnostic_source', None):
            sources = []
            for archive, sha in (('duckdb-shared-libs-' + target + '.tar.gz', pin.ARTIFACTS[target][0]),
                                 ('v' + pin.VERSION + '-source.tar.gz', pin.SOURCE_SHA256)):
                path = environment.duckdb / archive
                if not path.exists():
                    path = environment.diagnostic_source / archive
                if path.is_symlink() or not path.is_file() or downloads.sha256(path) != sha:
                    raise RuntimeError('Diagnostic DuckDB archive missing or checksum mismatch: ' + str(path))
                sources.append(str(path))
            sources.append(source_archive(environment, 'httpfs-source.tar.gz', adapter.HTTPFS_SHA256,
                                          environment.duckdb, cache_paths))
            return sources
        return [source_archive(environment, archive, sha, environment.duckdb, cache_paths) for archive, sha in (
            ('duckdb-shared-libs-' + target + '.tar.gz', pin.ARTIFACTS[target][0]),
            ('v' + pin.VERSION + '-source.tar.gz', pin.SOURCE_SHA256),
            ('httpfs-source.tar.gz', adapter.HTTPFS_SHA256))]
    if name == 'pg':
        import bootstrap_pg as pin
        explicit = environment.args.pg_source_archive
        if explicit:
            if downloads.sha256(explicit) != pin.SHA256: raise RuntimeError('Explicit PG archive checksum mismatch')
            return [str(explicit)]
        return [source_archive(environment, 'postgresql-' + pin.VERSION + '.tar.bz2', pin.SHA256,
            environment.pg, [*caches, *[p / 'pg' for p in caches]])]
    return [source_archive(environment, pin['archive'], pin['sha256'], environment.deps / 'grpc-downloads', caches)
            for pin in json.loads((root / 'scripts/grpc-sources.json').read_text())]


def collector_ready(environment):
    import cppgc_package as package
    expected = package.identity(environment.root, environment.args.build_type)
    if environment.args.cppgc_root:
        directory = Path(environment.args.cppgc_root).expanduser().absolute()
        if not package.verify(directory, expected) or not package.install_matches(environment.root, directory, expected):
            raise RuntimeError('Explicit cppgc installation failed verification')
        return str(directory)
    if environment.args.dependency_reuse == 'off':
        directory = environment.base / ('cppgc-' + package.key_for(expected))
        if package.install_matches(environment.root, directory, expected): return str(directory)
    else:
        cache = Path(environment.args.cppgc_dependency_cache or '~/.cache/cspark/cppgc-v1').expanduser().resolve()
        from dependency_reuse import checkouts
        if any(cache.is_relative_to(checkout) for checkout in checkouts(environment.root)):
            raise RuntimeError('cppgc cache must be outside all worktrees')
        directory = cache / package.key_for(expected)
        if directory.exists() or directory.is_symlink():
            if directory.is_symlink() or not package.verify(directory, expected) or not package.install_matches(environment.root, directory, expected):
                raise RuntimeError('Cached cppgc installation modified')
            return str(directory)
        source = environment.base / ('cppgc-' + package.key_for(expected))
        if package.install_matches(environment.root, source, expected): return str(source)
    return None


def inspect(environment, features):
    """Inspect all selected components, accumulating errors before any compiler starts."""
    plan = {'status': 'ready', 'components': [], 'errors': []}
    ready = {}
    def item(name, check):
        print('Checking native preparation input: ' + name, flush=True)
        try:
            action, source = check()
            plan['components'].append({'name': name, 'action': action, 'source': source})
        except (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as error:
            plan['components'].append({'name': name, 'action': 'blocked', 'error': str(error)})
            plan['errors'].append(name + ': ' + str(error))
    def native(name):
        existing = component_ready(environment, name)
        if existing:
            ready[name] = existing
            return 'reuse', existing
        sources = component_sources(environment, name)
        import native_package
        native_package.preflight(pg_build=name == 'pg')
        return 'prepare', sources
    def boost():
        import bootstrap_boost as pin
        if pin.verified(environment.root, environment.boost): return 'reuse', str(environment.boost)
        if environment.args.dependency_reuse == 'auto':
            from sdk_package import lookup
            existing = lookup(environment, 'boost')
            if existing:
                return 'reuse', str(existing)
        caches = [p for source in (environment.args.cache_from or []) for p in (Path(source), Path(source) / 'boost-downloads')]
        pin.source_objects(environment.root, environment.deps / 'boost-downloads', caches)
        return 'prepare-headers', 'verified local Boost objects or repository release archive'
    def hdfs():
        import bootstrap_hdfspp as pin
        directory = environment.hdfspp
        grpc = ready.get('grpc')
        if ((environment.args.hdfspp_root or environment.args.dependency_reuse == 'off')
                and grpc and Path(grpc).is_dir() and pin.verified(environment.root, directory, grpc)):
            return 'reuse', str(directory)
        if environment.args.hdfspp_root:
            raise RuntimeError('Explicit libhdfspp SDK failed verification with the selected gRPC installation')
        if environment.args.dependency_reuse == 'auto' and grpc and Path(grpc).is_dir():
            from sdk_package import lookup
            existing = lookup(environment, 'hdfspp', grpc)
            if existing:
                return 'reuse', str(existing)
        cache = environment.args.hdfspp_archive_cache
        aliases = {'hadoop.tar.gz': 'hadoop-release-3.4.2.tar.gz',
                   'googletest.zip': 'googletest-703bd9ca.zip',
                   'boost.tar.bz2': 'boost_1_84_0.tar.bz2'}
        sources, failures = [], []
        for name, (_, digest) in pin.PINS.items():
            try:
                # The SDK's legacy read-only cache uses historical filenames.
                legacy = Path(cache) / aliases[name] if cache else None
                if not downloads.configured_directory() and legacy is not None and legacy.exists():
                    if legacy.is_symlink() or not legacy.is_file() or downloads.sha256(legacy) != digest:
                        raise RuntimeError('libhdfspp archive checksum mismatch: ' + str(legacy))
                    sources.append(str(legacy))
                else:
                    sources.append(source_archive(environment, name, digest, directory, []))
            except (OSError, ValueError, RuntimeError) as error:
                failures.append(str(error))
        if failures:
            raise RuntimeError('; '.join(failures))
        return 'prepare', sources
    def collector():
        existing = collector_ready(environment)
        if existing: return 'reuse', existing
        import cppgc_package
        expected = cppgc_package.identity(environment.root, environment.args.build_type)
        archive = cppgc_package.check_prebuilt(environment.root, expected)
        if archive is not None: return 'import-prebuilt', str(archive)
        import cppgc_materials as pin
        local = environment.base / 'cppgc-material'
        if local.exists():
            pins = json.loads((environment.root / 'scripts/cppgc-sources.json').read_text())
            pin.verify_source_material(local, pins)
            return 'prepare', str(local)
        pin.check_source_archive(environment.root)
        return 'prepare', str(downloads.directory(environment.root))
    if 'native' in features:
        for name in ('duckdb', 'pg', 'grpc'): item(name, lambda name=name: native(name))
        item('boost', boost)
    if 'cppgc' in features: item('cppgc', collector)
    if 'hdfspp' in features: item('hdfspp', hdfs)
    if plan['errors']: plan['status'] = 'blocked'
    return plan


def require(plan):
    if plan['errors']:
        from test_environment import EnvironmentError
        raise EnvironmentError('Native preparation preflight failed before compilation:\n' + '\n'.join(plan['errors']))
