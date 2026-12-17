"""Hash Join evidence checks shared by metadata scan scenarios and mutation tests."""
def assert_hash_join_plan(lines, buckets=3):
    writers = set()
    readers = []
    stage = None
    for line in lines:
        if line.startswith('stage '):
            stage = int(line.split()[1])
        elif line.startswith('exchange '):
            fields = line.split()
            if fields[fields.index('kind') + 1] == '0':
                assert int(fields[fields.index('buckets') + 1]) == buckets, line
                writers.add((stage, int(fields[1]), int(fields[fields.index('output_port') + 1])))
        elif line.startswith('input_summary ') and ' kind 2 exchange ' in line:
            fields = line.split()
            readers.append((int(fields[fields.index('port') + 1]),
                            (int(fields[fields.index('producer_stage_id') + 1]),
                             int(fields[fields.index('exchange') + 1]),
                             int(fields[fields.index('output_port') + 1]))))
    assert len(readers) == 2 and {port for port, _ in readers} == {1, 2}, readers
    assert writers == {writer for _, writer in readers} and 1 <= len(writers) <= 2, (writers, readers)
    return len(writers)


def assert_hash_join_routes(inputs, blocks, buckets=3, partition_rows=None):
    paths = {}
    for event in inputs:
        paths.setdefault((event['task_id'], event['input_path']), set()).add(event['input_port'])
    assert paths and {port for ports in paths.values() for port in ports} == {1, 2}, paths
    owners = {1: {}, 2: {}}
    producers = {1: set(), 2: set()}
    linked = set()
    for event in blocks:
        key = event['task_id'], event['input_path']
        assert key in paths, event
        linked.add(key)
        bucket = event['bucket']
        assert 0 <= bucket < buckets, event
        for port in paths[key]:
            assert owners[port].setdefault(bucket, event['task_id']) == event['task_id'], event
            producers[port].add(event['producer_stage'])
    assert linked == set(paths), (linked, paths)
    assert all(len(value) == 1 for value in producers.values()), producers
    for port in (1, 2):
        producer, = producers[port]
        if partition_rows is None:
            assert set(owners[port]) == set(range(buckets)), owners
        else:
            rows = partition_rows[producer]
            assert set(rows) == set(range(buckets)), rows
            assert all(bucket in owners[port] or rows[bucket] == 0 for bucket in rows), (owners, rows)
    assert all(owners[1][bucket] == owners[2][bucket]
               for bucket in owners[1].keys() & owners[2].keys()), owners
    return set(owners[1].values()) | set(owners[2].values())
