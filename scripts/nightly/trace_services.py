"""Run inside either generation of a persistent trace, including pre-update packages."""
import hashlib
import json
import shutil
import sys
import time


def refresh_module(front, release):
    # pg_frontend init copies the module. Replacing the release mount alone
    # would leave shared_preload_libraries pointing to the previous binary.
    receipt = front / 'frontend.json'
    config = json.loads(receipt.read_text())
    module = front / 'modules/lemo_pg.so'
    if config['module'] != str(module) or config['portal_abi'] != 2 or not (front / 'bootstrapped').is_file():
        raise ValueError('incompatible PG frontend')
    temporary = module.with_suffix('.tmp')
    shutil.copyfile(release / 'lib/lemo_pg.so', temporary)
    config['module_sha256'] = hashlib.sha256(temporary.read_bytes()).hexdigest()
    temporary.replace(module)
    pending = receipt.with_suffix('.tmp')
    pending.write_text(json.dumps(config, indent=2) + '\n')
    pending.replace(receipt)


def main(action):
    sys.path.insert(0, '/work/source/scripts')
    from nightly.lemo_client import P, CONFIG, MASTER, BINARY, OUT, command, idle, connect
    front = OUT / 'frontend'
    launcher = ['python3', P / 'release/modules/frontend/postgres/runtime/pg_frontend.py']
    if action == 'stop':
        command([*launcher, 'stop', front])
        return
    if action == 'restart':
        refresh_module(front, P / 'release')
        command([*launcher, 'start', front, '--frontend-pg-runtime-only-enabled'])
        deadline = time.monotonic() + 90
        while True:
            try:
                command([BINARY, 'cluster-members', MASTER])
                break
            except RuntimeError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(.5)
    elif action != 'inspect':
        raise ValueError('unknown trace operation')
    idle()
    client, query = connect()
    if query('SELECT 1') != [['1']]:
        raise RuntimeError('PG readiness query failed')
    # metadata-describe includes the table UUID, metadata location, revision,
    # snapshot ID and schema. Comparing these does not scan the data files.
    tables = {}
    for table in CONFIG['manifest']['tables']:
        name = table['name']
        description = command([BINARY, 'metadata-describe', CONFIG['metadata_endpoint'], 'local.nightly.' + name])
        if not description.strip():
            raise RuntimeError('missing metadata for ' + name)
        tables[name] = hashlib.sha256(description.encode()).hexdigest()
    print(json.dumps(tables))


if __name__ == '__main__':
    main(sys.argv[1])
