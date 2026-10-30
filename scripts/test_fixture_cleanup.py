"""Clean only stopped, successful test frontends; retain diagnostics and failures."""
import json
from pathlib import Path
import shutil


def cleanup_frontend(test_root, frontend, *, succeeded):
    if not succeeded:
        return
    test_root, frontend = Path(test_root).absolute(), Path(frontend).absolute()
    if frontend.parent != test_root or test_root.is_symlink() or frontend.is_symlink():
        raise ValueError('frontend must be a private child of the test root')
    if test_root.resolve() != test_root or frontend.resolve() != frontend:
        raise ValueError('test frontend path must not traverse symlinks')
    data, modules = frontend / 'data', frontend / 'modules'
    if data.is_symlink() or modules.is_symlink():
        raise ValueError('test frontend data/modules must not be symlinks')
    if (data / 'postmaster.pid').exists():
        raise RuntimeError('test frontend has not confirmed PostgreSQL shutdown')
    if not (data / 'PG_VERSION').is_file():
        raise ValueError('missing test PostgreSQL data directory')
    config = frontend / 'retained-config'
    if config.is_symlink():
        raise ValueError('retained configuration must not be a symlink')
    config.mkdir(exist_ok=True)
    for name in ('PG_VERSION', 'postgresql.conf', 'postgresql.auto.conf', 'pg_hba.conf', 'pg_ident.conf'):
        source = data / name
        if source.is_symlink():
            raise ValueError('test configuration must not be a symlink')
        if source.is_file():
            shutil.copy2(source, config / name)
    report = frontend / 'fixture-cleanup.json'
    removed = []
    try:
        for path in (data, modules):
            if path.exists():
                shutil.rmtree(path)
                removed.append(path.name)
    finally:
        report.write_text(json.dumps({'removed': removed, 'retained': 'configuration, reports and logs',
                                      'complete': not data.exists() and not modules.exists()}, indent=2) + '\n')
