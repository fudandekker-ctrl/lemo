"""Assertions on live service roots, separate from launcher and client artifacts."""


def check_role_layout(root, role):
    allowed = {'conf', 'logs', 'tmp'}
    if role == 'metadata':
        allowed.add('data')
        assert (root / 'data/catalog.db').is_file()
    actual = {entry.name for entry in root.iterdir()}
    assert 'tmp' in actual and actual <= allowed, (role, root, actual)
    for name in actual:
        directory = root / name
        assert directory.is_dir() and not directory.is_symlink(), directory
    if role in ('master', 'worker'):
        assert (root / 'logs').is_dir()
        session, = (root / 'tmp').glob('session-*')
        assert session.is_dir() and not session.is_symlink()
    if role == 'frontend':
        assert (root / 'conf/frontend.json').is_file()
        assert (root / 'tmp/data/postmaster.pid').is_file()
    print('role_layout', role, sorted(actual), flush=True)
