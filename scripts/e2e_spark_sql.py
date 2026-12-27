"""Independently selectable Spark SQL cases with isolated sessions and fixtures."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

import pytest

from contextlib import ExitStack
from hdfs_fixture import install_warehouse
from spark_sql_cluster_fixture import close_cluster, start_cluster, start_metastore
from spark_sql_grouping_cases import GROUPING_ENTRY_CASES
from spark_sql_value_cases import VALUE_ENTRY_CASES
from spark_sql_insert_cases import INSERT_ENTRY_CASES, check_insert, insert_cli, prepare_insert
from spark_sql_temporal_cases import TEMPORAL_CASES, check_temporal_case
from spark_sql_session_cases import SESSION_ENTRY_CASES
from spark_sql_range_cases import RANGE_ERRORS, RANGE_RESULTS
from spark_sql_select_cases import SPARK_SQL_CASES, UNORDERED_SET_CASES, verify_sql


def spark_cluster_resources(e2e_command, *, writable=False, session_sources=False, shared_info=None):
    data_python, executable = e2e_command[:2]
    binary = Path(executable).resolve()
    root = Path(tempfile.mkdtemp(prefix='spark-sql-slice-', dir=Path(__file__).resolve().parents[1] / 'runs'))
    children = []
    timing=None
    if shared_info is not None:
        from e2e_shared_environment import FixtureTimings
        timing=FixtureTimings(root)
        shared_info.update(root=root,binary=binary,children=children,cleanup_confirmed=False,timing=timing)
    storage = ExitStack()
    try:
        install_warehouse(storage, root)
        subprocess.run([data_python, str(Path(__file__).with_name('spark_sql_cluster_fixture.py')), str(root)],
                       check=True)
        facts = [root / f'part-{i}.parquet' for i in range(2)]
        catalog = start_metastore(e2e_command[2], root, children)
        if writable:
            shared_cases=shared_info.get('success_cases', ()) if shared_info is not None else ()
            schemas, extra_sources = prepare_insert(binary, root, children, catalog=catalog, shared_cases=shared_cases)
            extra_sources += tuple(arg for case in shared_cases
                                   for arg in ('--master-internal-table',f'shared_{case}.slice_source=local.default.slice_source'))
            settings = start_cluster(binary, root, children, extra_sources, catalog=catalog)
            if shared_info is not None:
                shared_info.update(settings=settings)
                if shared_cases:
                    runners={}
                    for case in shared_cases:
                        namespace='shared_'+case
                        names=[namespace+'.'+name for name in ('orders','required_orders','event_times','money')]
                        scoped=dict(settings, LEMO_SPARK_SQL_READ_SOURCES='\n'.join([namespace+'.slice_source',*names]))
                        base_runner=insert_cli(binary,scoped,dict.fromkeys(names))
                        def scoped_runner(sql,overrides=None,runner=base_runner,namespace=namespace):
                            return runner('USE '+namespace+'; '+sql,overrides)
                        runners[case]=scoped_runner
                    shared_info.update(case_runners=runners, facts=facts)
                timing.switch('shared_environment')
            yield insert_cli(binary, settings, schemas)
        else:
            extra_sources = ('--master-internal-table', 'showdb.slice_source=local.default.slice_source_part0') if session_sources else ()
            settings = start_cluster(binary, root, children, extra_sources, catalog=catalog)
            if session_sources:
                settings['LEMO_SPARK_SQL_READ_SOURCES'] += '\nshowdb.slice_source'
                yield binary, root, settings
            else:
                yield binary, settings, data_python, facts
    finally:
        try:
            if timing:timing.switch('environment_cleanup')
            close_cluster(root, children)
            if shared_info is not None:
                assert all(child.poll() is not None for child in children), 'Shared Spark children remain alive'
                shared_info['cleanup_confirmed']=True
        finally:
            storage.close()
            if timing:timing.finish('closed' if shared_info.get('cleanup_confirmed') else 'cleanup-unconfirmed')


@pytest.fixture(scope='session')
def spark_cluster(e2e_command):
    yield from spark_cluster_resources(e2e_command)


@pytest.fixture(scope='session')
def spark_session(e2e_command):
    yield from spark_cluster_resources(e2e_command, session_sources=True)


@pytest.fixture(scope='session')
def shared_writer_owner(e2e_command, request):
    from spark_sql_shared_writer import SharedSparkWriter
    from resident_shared_cases import SHARED_SPARK_SUCCESSES
    selected=tuple(sorted({item.callspec.params.get('case_id') for item in request.session.items
                           if hasattr(item,'callspec') and item.callspec.params.get('case_id') in SHARED_SPARK_SUCCESSES}))
    owner=SharedSparkWriter(lambda info: spark_cluster_resources(e2e_command,writable=True,shared_info=info),
                            success_cases=selected)
    try:yield owner
    finally:owner.close()


@pytest.fixture
def spark_writer(e2e_command, request, record_property, shared_writer_owner):
    from resident_shared_cases import SHARED_SPARK_REJECTIONS, SHARED_SPARK_SUCCESSES
    case=request.node.callspec.params['case_id']
    enabled=os.environ.get('LEMO_E2E_SHARED_ENVIRONMENTS','1')
    if enabled not in ('0','1'):raise ValueError('LEMO_E2E_SHARED_ENVIRONMENTS must be 0 or 1')
    if enabled=='0' or case not in SHARED_SPARK_REJECTIONS | SHARED_SPARK_SUCCESSES:
        shared_writer_owner.close()
        yield from spark_cluster_resources(e2e_command,writable=True)
        return
    owner=shared_writer_owner
    began=time.monotonic();prepared=executed=None;root=None
    try:
        runner=owner.acquire(case)
        root=owner.info['root']
        record_property('fixture',str(root))
        prepared=time.monotonic()
        yield runner
        executed=time.monotonic()
        owner.verify()
        index=request.session.items.index(request.node)
        following=request.session.items[index+1] if index+1<len(request.session.items) else None
        next_case=getattr(following,'callspec',None)
        next_case=next_case.params.get('case_id') if next_case else None
        # Pytest resumes yield fixtures normally even when the call failed.
        # The runner records its call report before fixture teardown begins.
        if (getattr(request.node,'_lemo_case_failed',True)
                or next_case not in SHARED_SPARK_REJECTIONS | SHARED_SPARK_SUCCESSES
                or (case in SHARED_SPARK_SUCCESSES)!=(next_case in SHARED_SPARK_SUCCESSES)):
            owner.close()
    except BaseException:
        owner.discard()
        raise
    finally:
        root=root or owner.info.get('root')
        if root:
            now=time.monotonic();prepared=prepared or now;executed=executed or now
            phases={'case_preparation':prepared-began,'case_execution':executed-prepared,'case_cleanup':now-executed}
            record_property('seconds_by_phase',json.dumps(phases))
            folder=root/'shared-cases';folder.mkdir(exist_ok=True)
            (folder/(case+'.json')).write_text(json.dumps({'case':case,
                'call_failed':getattr(request.node,'_lemo_case_failed',True),'seconds_by_phase':phases},indent=2)+'\n')


@pytest.mark.parametrize('case_id', INSERT_ENTRY_CASES['spark_sql_insert'])
def test_insert(spark_writer, case_id):
    check_insert(case_id, spark_writer)


@pytest.mark.parametrize('case_id', INSERT_ENTRY_CASES['spark_sql_insert_assignment'])
def test_insert_assignment(spark_writer, case_id):
    check_insert(case_id, spark_writer)


@pytest.mark.parametrize('case_id', INSERT_ENTRY_CASES['spark_sql_insert_validation'])
def test_insert_validation(spark_writer, case_id):
    check_insert(case_id, spark_writer)


@pytest.mark.parametrize('case_id', INSERT_ENTRY_CASES['spark_sql_insert_authorization'])
def test_insert_authorization(spark_writer, case_id):
    check_insert(case_id, spark_writer)


@pytest.fixture(scope='session')
def spark_cli(spark_cluster):
    binary, settings, _, _ = spark_cluster
    return binary, settings


def pytest_generate_tests(metafunc):
    if 'sql_case_id' in metafunc.fixturenames:
        entry = 'spark_sql_' + metafunc.function.__name__.removeprefix('test_')
        groups = {**GROUPING_ENTRY_CASES, **VALUE_ENTRY_CASES}
        case_ids = [case.__name__ for case in groups[entry]]
        if entry == 'spark_sql_grouping' and os.environ.get('LEMO_SPARK_SQL_REGRESSION_MANIFEST'):
            case_ids.insert(0, 'upstream_sql_replay')
        metafunc.parametrize('sql_case_id', case_ids)
        return
    if 'temporal_case' in metafunc.fixturenames:
        entry = 'spark_sql_' + metafunc.function.__name__.removeprefix('test_')
        metafunc.parametrize('temporal_case', TEMPORAL_CASES[entry], ids=lambda case: case[0])
        return
    if 'session_case' in metafunc.fixturenames:
        entry = 'spark_sql_' + metafunc.function.__name__.removeprefix('test_')
        metafunc.parametrize('session_case', SESSION_ENTRY_CASES[entry], ids=lambda case: case.__name__)
        return
    if 'select_case' not in metafunc.fixturenames:
        return
    entry = 'spark_sql_' + metafunc.function.__name__.removeprefix('test_')
    metafunc.parametrize('select_case', [
        pytest.param((name, sql, expected, error, oracle), id=name)
        for name, sql, expected, error, oracle in SPARK_SQL_CASES[entry]
    ])


def oracle_rows(data_python, facts, sql):
    oracle_script = Path(__file__).with_name('spark_sql_select_cases.py')
    result = subprocess.run([data_python, str(oracle_script), sql, *map(str, facts)],
                            capture_output=True, text=True, check=True, timeout=30)
    return json.loads(result.stdout)


def run_select_case(spark_cluster, select_case, *, unordered=False):
    binary, settings, data_python, facts = spark_cluster
    name, sql, expected, error, oracle = select_case
    if oracle is not None:
        expected = oracle_rows(data_python, facts, oracle)
    verify_sql(binary, settings, sql, expected, error, unordered=(unordered and oracle is not None) or name in UNORDERED_SET_CASES,
               empty_error_output=name == 'reject_non_utc')


def test_projection(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_joins(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case, unordered=True)


def test_binary_overlay(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_expression_errors(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_case(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_membership(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_slice(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_group_by(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_set_operations(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_time_zone(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


def test_calendar_names(spark_cluster, select_case):
    run_select_case(spark_cluster, select_case)


@pytest.mark.parametrize('sql,expected,error', [
    *(pytest.param(sql, expected, None, id=name) for name, sql, expected in RANGE_RESULTS),
    *(pytest.param(sql, None, error, id=name) for name, sql, error in RANGE_ERRORS),
])
def test_range(spark_cli, sql, expected, error):
    binary, settings = spark_cli
    result = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                            env=settings, capture_output=True, text=True, timeout=15)
    if error is None:
        assert result.returncode == 0 and result.stdout.splitlines() == expected, (
            sql, expected, result.stdout, result.stderr)
    else:
        assert result.returncode != 0 and error in result.stderr, (sql, result.stdout, result.stderr)


def test_cli_script(spark_session, session_case):
    session_case(*spark_session)


def test_catalog_metadata(spark_session, session_case):
    session_case(*spark_session)


def test_session_views(spark_session, session_case):
    session_case(*spark_session)


def test_session(spark_session, session_case):
    session_case(*spark_session)


def test_numeric_functions(spark_session, session_case):
    session_case(*spark_session)


def test_ordering(spark_session, session_case):
    session_case(*spark_session)


def test_literals(spark_session, session_case):
    session_case(*spark_session)


def test_authorization(spark_session, session_case):
    session_case(*spark_session)


def test_binary_functions(spark_session, session_case):
    session_case(*spark_session)


def test_read_syntax(spark_session, session_case):
    session_case(*spark_session)


def test_string_functions(spark_session, session_case):
    session_case(*spark_session)


def test_projection_checks(spark_session, session_case):
    session_case(*spark_session)



def run_temporal_case(spark_cluster, temporal_case):
    binary, settings, data_python, facts = spark_cluster
    check_temporal_case(binary, settings, temporal_case, lambda sql: oracle_rows(data_python, facts, sql))


def test_temporal(spark_cluster, temporal_case):
    run_temporal_case(spark_cluster, temporal_case)


def test_division(spark_cluster, temporal_case):
    run_temporal_case(spark_cluster, temporal_case)


def test_atomic_comparison(spark_cluster, temporal_case):
    run_temporal_case(spark_cluster, temporal_case)


def test_type_inspection(spark_cluster, temporal_case):
    run_temporal_case(spark_cluster, temporal_case)


def test_date_functions(spark_cluster, temporal_case):
    run_temporal_case(spark_cluster, temporal_case)


def test_window_range(spark_cluster, temporal_case):
    run_temporal_case(spark_cluster, temporal_case)



def run_sql_case(spark_cluster, script, case_id, *, replay_directory=False):
    binary, settings, data_python, facts = spark_cluster
    args = [data_python, str(Path(__file__).with_name(script)), case_id, str(binary)]
    if replay_directory:
        args.append(str(facts[0].parent))
    subprocess.run(args, env=settings, check=True)


def test_aggregate_functions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_grouping_cases.py', sql_case_id, replay_directory=True)


def test_sampling(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_grouping_cases.py', sql_case_id, replay_directory=True)


def test_statistical_aggregates(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_grouping_cases.py', sql_case_id, replay_directory=True)


def test_grouping(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_grouping_cases.py', sql_case_id, replay_directory=True)


def test_aggregate_filters(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_grouping_cases.py', sql_case_id, replay_directory=True)


def test_values(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_try_arithmetic(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_arithmetic(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_try_cast(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_value_types(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_window_ranking(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_window_values(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_expression_aggregates(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_numeric_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_binary_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_null_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_text_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_numeric_casts(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_scalar_casts(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_parse_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)


def test_subquery_expressions(spark_cluster, sql_case_id):
    run_sql_case(spark_cluster, 'spark_sql_value_cases.py', sql_case_id)
