"""Run inside either generation of a persistent trace, including pre-update packages."""
import hashlib
import json
import sys


def refresh_module(front, release):
    # Startup rebuilds tmp from the verified module in the mounted release.
    receipt = front / 'conf/frontend.json'
    config = json.loads(receipt.read_text())
    module = release / 'lib/lemo_pg.so'
    if (config['source'] != str(module) or config['portal_abi'] != 2 or
            config['module'] != str(front / 'tmp/modules/lemo_pg.so')):
        raise ValueError('incompatible PG frontend')
    config['module_sha256'] = hashlib.sha256(module.read_bytes()).hexdigest()
    pending = receipt.with_suffix('.tmp')
    pending.write_text(json.dumps(config, indent=2) + '\n')
    pending.replace(receipt)


def main(action):
    sys.path.insert(0, '/work/source/scripts')
    from nightly.lemo_client import P, CONFIG, BINARY, command, idle, connect, start_frontend
    front = P / 'worker/frontend'
    launcher = ['python3', P / 'release/modules/frontend/postgres/runtime/pg_frontend.py']
    if action == 'stop':
        command([*launcher, 'stop', front])
        return
    if action == 'restart':
        refresh_module(front, P / 'release')
        start_frontend(launcher, front)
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
