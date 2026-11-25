"""Resolve nightly inputs in its build container before launching compilers."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import bootstrap_duckdb as duckdb
import bootstrap_duckdb_cancel
import bootstrap_hdfspp as hdfspp
import build_cache
from dependency_reuse import grpc_install
from test_environment import verify_duckdb
from repository_downloads import archive as repository_archive, manifest as downloads_manifest, DownloadError

# Names consumed by bootstrap_hdfspp.py's read-only archive cache.
HDFSPP_ARCHIVES = {
    'hadoop.tar.gz': 'hadoop-release-3.4.2.tar.gz',
    'googletest.zip': 'googletest-703bd9ca.zip',
    'boost.tar.bz2': 'boost_1_84_0.tar.bz2',
}


def plan(root, options, site_dependencies=Path('/deps'), grpc_archives=Path('/grpc-cache')):
    base = root / '.deps/test-runner'
    local_duckdb = base / f'duckdb-{duckdb.VERSION}'
    dependencies, errors, arguments = {}, [], []

    def archive(name, digest, paths, repository_name=None):
        if downloads_manifest(root, required=False) is not None:
            try:
                path = repository_archive(root, repository_name or name, digest)
                dependencies[name] = f'verified repository archive {path}'
            except DownloadError as error:
                dependencies[name] = 'unavailable'
                errors.append(str(error))
            return
        path = None
        try:
            path = next((p for p in paths if p.exists()), None)
            if path and path.is_file() and build_cache.sha(path) == digest:
                dependencies[name] = f'verified archive {path}'
                return
        except OSError:
            pass
        if path:
            errors.append(f'{name}: archive checksum/read failed at {path}')
        else:
            errors.append(f'{name}: missing pinned archive (checked {", ".join(map(str, paths))})')
        dependencies[name] = 'unavailable'

    explicit_duckdb = options['duckdb']
    duckdb_root = Path(explicit_duckdb) if explicit_duckdb else None
    if duckdb_root is not None:
        if verify_duckdb(root, duckdb_root):
            arguments += ['--duckdb-root', str(duckdb_root)]
            dependencies['DuckDB'] = f'reuse {duckdb_root}'
        else:
            errors.append(f'DuckDB: configured installation failed verification at {duckdb_root}')
            dependencies['DuckDB'] = 'unavailable'
    elif options.get('duckdb_cache') and not options['diagnostics']:
        from duckdb_package import cached_source, identity, lookup, source_compatible
        cached = lookup(root, options['duckdb_cache'])
        arguments += ['--duckdb-dependency-cache', options['duckdb_cache']]
        if cached:
            dependencies['DuckDB'] = f'reuse shared package {cached}'
        elif source_compatible(root, local_duckdb, identity(root)['toolchain']):
            dependencies['DuckDB'] = f'publish verified workspace install {local_duckdb}'
        elif source_compatible(root, site_dependencies / 'duckdb', identity(root)['toolchain']):
            dependencies['DuckDB'] = f'publish verified site install {site_dependencies / "duckdb"}'
        elif (previous := cached_source(root, options['duckdb_cache'], identity(root))) is not None:
            dependencies['DuckDB'] = f'publish verified shared install {previous}'
        else:
            dependencies['DuckDB'] = 'build from pinned archives'
    elif verify_duckdb(root, local_duckdb):
        dependencies['DuckDB'] = f'reuse {local_duckdb}'
    elif verify_duckdb(root, site_dependencies / 'duckdb'):
        duckdb_root = site_dependencies / 'duckdb'
        arguments += ['--duckdb-root', str(duckdb_root)]
        dependencies['DuckDB'] = f'reuse {duckdb_root}'
    else:
        dependencies['DuckDB'] = 'build from pinned archives'

    archive_dirs = [local_duckdb, grpc_archives / 'duckdb', site_dependencies / 'duckdb']
    if options['diagnostics']:
        from duckdb_parquet_diagnostics import identity, verify

        arguments += ['--duckdb-parquet-diagnostics']
        key = hashlib.sha256(json.dumps(identity(), sort_keys=True).encode()).hexdigest()[:12]
        diagnostic_root = base / ('duckdb-parquet-diagnostics-' + key)
        target = duckdb.native_target()
        if target and verify(diagnostic_root, duckdb.ARTIFACTS[target][2]):
            dependencies['DuckDB diagnostics'] = f'reuse {diagnostic_root}'
        else:
            dependencies['DuckDB diagnostics'] = 'build from pinned archives'
            archive_dirs = ([diagnostic_root, duckdb_root] if duckdb_root else
                            [diagnostic_root, *archive_dirs[1:]])
    if 'build from pinned archives' in (
            dependencies['DuckDB'], dependencies.get('DuckDB diagnostics')):
        target = duckdb.native_target()
        if target:
            asset = f'duckdb-shared-libs-{target}.tar.gz'
            for name, digest in ((asset, duckdb.ARTIFACTS[target][0]),
                                 (f'v{duckdb.VERSION}-source.tar.gz', duckdb.SOURCE_SHA256),
                                 ('httpfs-source.tar.gz', bootstrap_duckdb_cancel.HTTPFS_SHA256)):
                if options['diagnostics'] and name == 'httpfs-source.tar.gz':
                    continue
                archive(name, digest, [path / name for path in archive_dirs])
        else:
            errors.append('DuckDB: no pinned archive for the build platform')

    grpc = None
    try:
        explicit_grpc = options['grpc']
        grpc = grpc_install(root, [root], 'Release', explicit_grpc)
        if not grpc and (site_dependencies / 'grpc').is_dir():
            candidate = (site_dependencies / 'grpc').resolve()
            if build_cache.verified(candidate, build_cache.identity(root, 'Release')):
                grpc = candidate
        if grpc:
            dependencies['gRPC'] = f'reuse {grpc}'
            arguments += ['--grpc-prefix', str(grpc)]
        elif options['with_hdfspp']:
            dependencies['gRPC'] = 'unavailable'
            errors.append('gRPC: libhdfspp needs a verified Release installation; configure grpc_install')
        else:
            dependencies['gRPC'] = 'build from pinned site source archives'
            pins = json.loads((root / 'scripts/grpc-sources.json').read_text())
            for pin in pins:
                name = pin['archive']
                archive(name, pin['sha256'], [root / '.deps/grpc-downloads' / name,
                                              grpc_archives / name, site_dependencies / name])
    except (build_cache.BuildCacheError, OSError, subprocess.SubprocessError) as error:
        dependencies['gRPC'] = 'unavailable'
        errors.append(f'gRPC: {error}')

    if options['with_hdfspp']:
        arguments += ['--with-hdfspp']
        sdk = Path(options['hdfspp']) if options['hdfspp'] else base / f'hdfspp-{hdfspp.VERSION}'
        if grpc and hdfspp.verified(root, sdk, grpc):
            dependencies['libhdfspp'] = f'reuse {sdk}'
            if options['hdfspp']:
                arguments += ['--hdfspp-root', str(sdk)]
            dependencies['Boost'] = 'reuse with libhdfspp'
        elif options['hdfspp']:
            dependencies['libhdfspp'] = 'unavailable'
            errors.append(f'libhdfspp: configured SDK failed verification at {sdk} with gRPC {grpc}')
        else:
            dependencies['libhdfspp'] = 'build from pinned archives'
            cache = Path(options['archives']) if options['archives'] else None
            if cache:
                arguments += ['--hdfspp-archive-cache', str(cache)]
            for name, (_, digest) in hdfspp.PINS.items():
                paths = [sdk / name]
                if cache:
                    paths.append(cache / HDFSPP_ARCHIVES[name])
                archive('Boost' if name == 'boost.tar.bz2' else name, digest, paths, repository_name=name)
    return {'dependencies': dependencies, 'errors': errors, 'arguments': arguments}


if __name__ == '__main__':
    print(json.dumps(plan(Path(__file__).resolve().parents[1], json.loads(sys.argv[1]))))
