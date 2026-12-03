"""Exact typed result checks for nightly; no tolerances or truncation."""
from collections import Counter
from decimal import Decimal
import json
import math
from pathlib import Path
import struct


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


def compare(actual, expected, ordered, keys):
    bag = Counter(actual) == Counter(expected)
    sequence = actual == expected
    ties = bool(keys) and bag and ([tuple(row[i] for i in keys) for row in actual] == [tuple(row[i] for i in keys) for row in expected])
    return {'comparison_ok': bag and (not ordered or sequence or ties), 'row_bag_equal': bag,
            'sequence_equal': sequence, 'tie_order_equivalent': bool(ties and not sequence),
            'ordered': ordered, 'order_keys': keys}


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
                        check.update(compare(normalize(actual,types,field!='checks'),normalize(expected,types,field!='checks'),ordered,keys))
                        check['status']='compared'
                        if field=='oracle_checks':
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
                        reference.get('ordered', True), reference.get('order_keys')))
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
    (directory/'lemo-single-round.json').write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n')
    if render_preview and config.get('mode') != 'lemo-trace':
        from nightly_report import preview_lemo_once
        preview_lemo_once(directory, config['spark_baseline'])
    return report
