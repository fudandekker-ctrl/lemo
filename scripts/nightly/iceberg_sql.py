"""Initialize the benchmark through the public PG bindings and managed DDL."""
import re


def initialize(client, tables):
    def query(sql, tags=None):
        rows, errors, _, _ = client.query(sql, command_tags=tags)
        if errors:
            raise RuntimeError(f'{sql}: {errors}')
        return rows

    query('CREATE SCHEMA external_tpcds')
    query('CREATE SCHEMA business')
    query('SET search_path TO business,pg_catalog,public')
    for table in tables:
        name = table['name']
        if not re.fullmatch('[a-z_]+', name):
            raise ValueError('invalid SF10 table name')
        fields = []
        for field in table['fields']:
            kind = field['type']
            if (not re.fullmatch('[a-z_][a-z_0-9]*', field['name']) or
                    not re.fullmatch(r'BIGINT|INTEGER|DATE|VARCHAR|DECIMAL\(\d+,\d+\)', kind)):
                raise ValueError('invalid SF10 column')
            fields.append('"' + field['name'] + '" ' + ('TEXT' if kind == 'VARCHAR' else kind))
        ddl = query(f"SELECT pg_catalog.lemo_source_ddl('external_tpcds','{name}','external_{name}')")[0][0]
        query(ddl)
        query(f'CREATE TABLE business."{name}" (' + ', '.join(fields) + ')')
        tags = []
        query(f'INSERT INTO business."{name}" SELECT * FROM external_tpcds."{name}"', tags)
        count = table['rows']
        if tags != [f'INSERT 0 {count}'] or query(f'SELECT count(*) FROM business."{name}"') != [[str(count)]]:
            raise RuntimeError(f'Unexpected SF10 row count for {name}, expected {count}, received {tags}')
        print('Initialized', name, count, flush=True)
