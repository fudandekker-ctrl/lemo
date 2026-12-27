"""Storage shared by the real-process load fixtures. No host credential forwarding."""
import re


def storage_environment(env):
    def required(key, pattern):
        value = env.get(key, '')
        if not re.fullmatch(pattern, value):
            raise ValueError('missing or invalid ' + key)
        return value

    for key in ('LEMO_STORAGE_RESULT_MODE', 'LEMO_STORAGE_MODE'):
        if key in env:
            raise ValueError('retired ' + key)
    endpoint = r'[A-Za-z0-9_.-]+:[1-9][0-9]{0,4}'
    catalog = required('LEMO_TEST_CATALOG', endpoint)
    web = required('LEMO_STORAGE_HDFS_WEB_ENDPOINT', 'http://' + endpoint)
    if any(int(value.rsplit(':', 1)[1]) > 65535 for value in (catalog, web)):
        raise ValueError('invalid fixture port')
    user = required('LEMO_STORAGE_HDFS_USER', r'[A-Za-z0-9_.-]+')
    path = r'hdfs://[A-Za-z0-9_.-]+(?::[0-9]+)?(?:/[A-Za-z0-9_.-]+)+'
    warehouse = required('LEMO_METADATA_WAREHOUSE_URI', path)
    authority = warehouse.split('/')[2]
    if env.get('LEMO_STORAGE_HDFS_AUTHORITY', authority) != authority:
        raise ValueError('warehouse authority mismatch')
    root = (required('LEMO_STORAGE_RESULT_ROOT_URI', path)
            if 'LEMO_STORAGE_RESULT_ROOT_URI' in env else warehouse + '-query-results')
    if (root.split('/')[2] != authority or
            any(part in ('.', '..') for uri in (root, warehouse) for part in uri.split('/')) or
            (root + '/').startswith(warehouse + '/') or (warehouse + '/').startswith(root + '/')):
        raise ValueError('invalid or overlapping fixture storage prefixes')
    return dict(LEMO_TEST_CATALOG=catalog, LEMO_METADATA_WAREHOUSE_URI=warehouse,
                LEMO_STORAGE_RESULT_ROOT_URI=root, LEMO_STORAGE_HDFS_AUTHORITY=authority,
                LEMO_STORAGE_HDFS_WEB_ENDPOINT=web, LEMO_STORAGE_HDFS_USER=user,
                LEMO_STORAGE_HDFS_READ_BACKEND='webhdfs',
                LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND='webhdfs')


def docker_environment(env):
    return [arg for key, value in storage_environment(env).items() for arg in ('-e', key + '=' + value)]
