"""TPC-DS result comparison. Preserve strict evidence alongside SQL equivalence."""
from collections import Counter
from decimal import Decimal
from itertools import groupby, zip_longest
import json
import math
from pathlib import Path
import struct

from result_matching import match_rows

DOUBLE_ULPS = 4


def normalize(rows, types, oracle=False):
    if any(len(row) != len(types) for row in rows):
        raise ValueError('result width differs')
    def cell(value, kind):
        if value is None:
            return None
        kind = kind.upper()
        if oracle and kind in ('DOUBLE', 'FLOAT'):
            number = float(value)
            return ('NaN',) if math.isnan(number) else number
        if kind.startswith(('DECIMAL','DOUBLE','FLOAT','LONG','INTEGER','SHORT','BYTE','BIGINT','SMALLINT','TINYINT','HUGEINT','UBIGINT','UINTEGER','USMALLINT','UTINYINT','UHUGEINT')):
            number = Decimal(value)
            return ('NaN',) if number.is_nan() else number
        return value
    return [tuple(cell(v,t) for v,t in zip(row,types)) for row in rows]


def _near_double(a, b):
    if a == b:
        return True
    if a is None or b is None or a == ('NaN',) or b == ('NaN',):
        return False
    x, y = float(a), float(b)
    if not (math.isfinite(x) and math.isfinite(y)) or not x or not y or (x < 0) != (y < 0):
        return False
    # Within one sign the binary64 bit patterns are monotone, including
    # across powers of two. No absolute epsilon around zero.
    def bits(value):
        return struct.unpack('>Q', struct.pack('>d', value))[0]
    return abs(bits(x) - bits(y)) <= DOUBLE_ULPS


def _same_bag(actual, expected, doubles):
    def groups(rows):
        result = {}
        for row in rows:
            key = tuple(value for i, value in enumerate(row) if i not in doubles)
            result.setdefault(key, []).append(row)
        return result

    def compatible(a, b):
        return all(_near_double(a[i], b[i]) for i in doubles)

    left, right = groups(actual), groups(expected)
    return left.keys() == right.keys() and all(
        Counter(rows) == Counter(right[key]) or match_rows(rows, right[key], compatible)
        for key, rows in left.items())


def _ordered_match(actual, expected, keys, doubles):
    # Only exact ties may exchange positions. Never use approximate equality
    # to form a tie group or to accept a reversal of adjacent DOUBLE keys.
    def key(row):
        return tuple(row[i] for i in keys)

    previous = None
    for left, right in zip_longest(groupby(actual, key), groupby(expected, key)):
        if left is None or right is None:
            return False
        a, b = left[0], right[0]
        if previous:
            old_a, old_b = previous
            for j, column in enumerate(keys):
                if old_a[j] == a[j] and old_b[j] == b[j]:
                    continue
                if (old_a[j] == a[j]) != (old_b[j] == b[j]):
                    return False
                if column in doubles and all(isinstance(x, (float, Decimal)) for x in
                                             (old_a[j], a[j], old_b[j], b[j])):
                    if (old_a[j] < a[j]) != (old_b[j] < b[j]):
                        return False
                break
        previous = a, b
        if not _same_bag(left[1], right[1], doubles):
            return False
    return True


def compare(actual, expected, ordered, keys, types=()):
    """Compare normalized rows. Without a declared type no tolerance applies."""
    # Legacy callers may supply positions without a schema. Two empty
    # results have no row from which to infer an upper bound.
    rows = expected or actual
    width = len(types) if types else len(rows[0]) if rows else None
    if keys and any(type(i) is not int or i < 0 or (width is not None and i >= width) for i in keys):
        raise ValueError('invalid output position for ORDER BY')
    bag = Counter(actual) == Counter(expected)
    sequence = actual == expected
    strict = sequence if ordered else bag
    ties = ordered and not strict and bag and bool(keys) and all(
        all(a[i] == b[i] for i in keys) for a, b in zip(actual, expected))
    doubles = {i for i, t in enumerate(types) if t.upper() == 'DOUBLE'}
    tolerated = False
    if not bag and doubles and len(actual) == len(expected):
        if not ordered:
            tolerated = _same_bag(actual, expected, doubles)
        elif keys:
            tolerated = _ordered_match(actual, expected, keys, doubles)
    return {'comparison_ok': strict or ties or tolerated, 'strict_comparison_ok': strict,
            'row_bag_equal': bag, 'sequence_equal': sequence, 'tie_order_equivalent': ties,
            'double_tolerance_used': tolerated, 'double_ulp_limit': DOUBLE_ULPS if doubles else None,
            'ordered': ordered, 'order_keys': keys}


def historical_match(comparisons, field):
    """Missing comparisons keep the three-round historical verdict unknown."""
    if len(comparisons) != 3 or any(result[field] is None for result in comparisons):
        return None
    return all(result[field]['comparison_ok'] for result in comparisons)


def check_duckdb_binding(timing, types):
    # An empty result still needs the original width and DOUBLE evidence.
    bound = timing.get('types')
    if (timing.get('frontend') != 'duckdb' or not timing.get('query_id') or
            not isinstance(bound, list) or len(bound) != len(types) or
            not all(isinstance(t, str) and t for t in bound)):
        raise ValueError('missing or invalid DuckDB Frontend binding')
    if any(kind.upper() == 'DOUBLE' and t != 'DOUBLE' for t, kind in zip(bound, types)):
        raise ValueError('DuckDB Frontend DOUBLE type mismatch')


def assemble(directory, config):
    directory = Path(directory)
    read = lambda p: json.loads(p.read_text())
    items = []
    for q in range(1,100):
        item = {'query':q,'lemo':[],'spark':[],'checks':[],'oracle_checks':[],'spark_oracle_checks':[]}
        ref = read(directory/'oracle'/('q%d.json'%q))
        for r in range(4):
            prefix = 'q%d-r%d'%(q,r)
            timings = [read(directory/folder/(prefix+'-timing.json')) for folder in ('results','spark-results')]
            item['lemo'].append(timings[0]);item['spark'].append(timings[1])
            ordered,keys = ref.get('ordered', True),ref.get('order_keys')
            for field in ('checks','oracle_checks','spark_oracle_checks'):
                check={'round':r,'comparison_ok':False,'status':'not_compared'}
                actual_engine = 1 if field == 'spark_oracle_checks' else 0
                if timings[actual_engine]['status']=='succeeded' and (timings[1]['status']=='succeeded' if field=='checks' else ref['status']=='succeeded'):
                    actual=read(directory/('spark-results' if actual_engine else 'results')/(prefix+'-actual.json'))
                    if field=='checks':
                        schema=read(directory/'spark-results'/(prefix+'-schema.json'))
                        types=[v['type'] for v in schema['fields']]
                        expected=read(directory/'spark-results'/(prefix+'-actual.json'))
                    else:
                        types=ref['types'];expected=ref['rows']
                    try:
                        check.update(compare(normalize(actual,types,field!='checks'),normalize(expected,types,field!='checks'),ordered,keys,types))
                        check['status']='compared'
                        if not actual_engine and config.get('nightly', {}).get('frontend') == 'duckdb':
                            check_duckdb_binding(timings[0], types)
                        elif field=='oracle_checks':
                            # Require the PG Describe evidence; a DOUBLE must remain DOUBLE.
                            payload=bytes.fromhex((directory/'results'/(prefix+'-description.hex')).read_text())
                            offset=2;oids=[]
                            for _ in range(struct.unpack_from('!H',payload)[0]):
                                offset=payload.index(b'\0',offset)+1
                                oids.append(struct.unpack_from('!I',payload,offset+6)[0]);offset+=18
                            check['comparison_ok'] &= len(oids)==len(types) and all(t!='DOUBLE' or oid==701 for t,oid in zip(types,oids))
                        if not check['comparison_ok']:
                            check['first_rows']={'actual':actual[:3],'reference':expected[:3]}
                    except (ValueError, OSError, IndexError, struct.error) as error:
                        check.update(status='comparison_error',error=str(error),comparison_ok=False)
                item[field].append(check)
        items.append(item)
    report={'status':'complete','main_commit':config['main_commit'],'source_sha256':config['source_sha256'],'groups':{'tpcds_sf10':items}}
    (directory/'comparison.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    return report


def assemble_lemo_once(directory, config, *, render_preview=True):
    """A reduced observation, deliberately separate from the nightly schema/history."""
    directory = Path(directory)
    read = lambda p: json.loads(p.read_text())
    skipped = ((config.get('mode') == 'lemo-trace' and config.get('trace_skip_oracle'))
               or (config.get('mode') == 'lemo-single-round' and config.get('skip_oracle')))
    items = []
    for round_id in config.get('rounds', [0]):
        for q in config.get('queries', range(1, 100)):
            prefix = 'q%d-r%d' % (q, round_id)
            timing = read(directory/'results'/(prefix+'-timing.json'))
            reference = {'status': 'skipped'} if skipped else read(directory/'oracle'/('q%d.json' % q))
            check = {'status': 'not_compared', 'comparison_ok': None if skipped else False}
            if timing['status'] == 'succeeded' and reference['status'] == 'succeeded':
                try:
                    actual = read(directory/'results'/(prefix+'-actual.json'))
                    types = reference['types']
                    check.update(compare(normalize(actual, types, True),
                        normalize(reference['rows'], types, True),
                        reference.get('ordered', True), reference.get('order_keys'), types))
                    if config.get('nightly', {}).get('frontend') == 'duckdb':
                        check_duckdb_binding(timing, types)
                    else:
                        payload = bytes.fromhex((directory/'results'/(prefix+'-description.hex')).read_text())
                        offset, oids = 2, []
                        for _ in range(struct.unpack_from('!H', payload)[0]):
                            offset = payload.index(b'\0', offset) + 1
                            oids.append(struct.unpack_from('!I', payload, offset+6)[0])
                            offset += 18
                        check['comparison_ok'] &= len(oids) == len(types) and all(t != 'DOUBLE' or oid == 701 for t, oid in zip(types, oids))
                    check['status'] = 'compared'
                    if not check['comparison_ok']:
                        check['first_rows'] = {'actual': actual[:3], 'reference': reference['rows'][:3]}
                except (ValueError, OSError, IndexError, struct.error) as error:
                    check.update(status='comparison_error', error=str(error), comparison_ok=False)
            items.append({'query': q, 'round': round_id, 'lemo': timing, 'oracle_status': reference['status'],
                          'oracle_error': reference.get('error'), 'check': check})
    report = {'status': 'complete', 'mode': config.get('mode', 'lemo-single-round'),
              'main_commit': config['main_commit'], 'source_sha256': config['source_sha256'],
              'scale': 10, 'engines': ['lemo'], 'rounds': config.get('rounds', [0]), 'warmup': False,
              'succeeded': sum(x['lemo']['status'] == 'succeeded' for x in items),
              'oracle_matched': None if skipped else sum(x['check']['comparison_ok'] for x in items),
              'queries': items}
    if report['mode'] == 'lemo-trace' and 'trace_cbo' in config:
        report['trace_cbo'] = config['trace_cbo']
    (directory/'lemo-single-round.json').write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n')
    if render_preview and config.get('mode') != 'lemo-trace':
        from nightly_report import preview_lemo_once
        preview_lemo_once(directory, config['spark_baseline'])
    return report
