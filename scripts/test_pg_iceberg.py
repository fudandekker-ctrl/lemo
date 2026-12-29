#!/usr/bin/env python3
"""PG/Workers -> independent Iceberg TM; verify standard files with PyIceberg."""
import fcntl
import getpass
import hashlib
import json
import socket
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
import os
import re
import shlex
import shutil
import signal
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
from threading import Barrier, Event

import grpc
from grpc_transport import OPTIONS, ProxyServer, call as metadata_rpc, channel, forward
from iceberg_ddl_admission_cases import LOCAL_DDL_INDEPENDENT_CASES, local_ddl_entry
from iceberg_shared_cases import RANGE_READ_CASES
from test_fixture_cleanup import cleanup_frontend
from e2e_shared_environment import FixtureTimings, rejection_session, announce_fixture_root
from test_pg_custom_scan import packet
from pg_write_client import TaggedClient, assert_native_table_handoff
from test_worker_resources import rpc

ROOT = Path(__file__).resolve().parents[1]


CREATE_TABLE_DDL_CASES = (
    'create_search_path_isolation',
    'create_if_not_exists_rejected',
    'create_quoted_if_not_exists_rejected',
    'create_basic_column_lifecycle',
    'create_extended_column_roundtrip',
    'create_numeric_minimum_precision',
    'create_numeric_maximum_scale',
    'create_decimal_alias',
    'create_dec_alias',
    'create_numeric_default_scale',
    'create_reject_unmapped_schema',
    'create_reject_missing_schema',
    'create_reject_default',
    'create_reject_mixed_case_column',
    'create_reject_space_in_column',
    'create_reject_non_ascii_column',
    'create_reject_reserved_column',
    'create_reject_generated_column',
    'create_reject_identity_column',
    'create_reject_collation',
    'create_reject_named_not_null',
    'create_reject_column_primary_key',
    'create_reject_column_unique',
    'create_reject_column_check',
    'create_reject_table_check',
    'create_reject_column_reference',
    'create_reject_table_primary_key',
    'create_reject_table_unique',
    'create_reject_table_foreign_key',
    'create_reject_duplicate_column',
    'create_reject_duplicate_case_folded_column',
    'create_reject_duplicate_quoted_column',
    'create_reject_unlogged',
    'create_reject_using_heap',
    'create_reject_inherits',
    'create_reject_numeric_unbounded',
    'create_reject_numeric_excess_precision',
    'create_reject_numeric_scale_above_precision',
    'create_reject_numeric_negative_scale',
    'create_reject_partition_missing_column',
    'create_reject_partition_transform_without_column',
    'create_reject_partition_month',
    'create_reject_partition_identity_transform',
    'create_reject_partition_duplicate_transform',
    'create_reject_partition_case_mismatch',
    'create_reject_partition_duplicate_column_option',
    'create_reject_partition_conflicting_spec',
    'create_reject_not_null_then_null',
    'create_reject_null_then_not_null',
    'create_reject_transaction',
    'create_managed_table_lifecycle',
    'create_without_schema_privilege',
    'create_status_without_privilege',
    'create_recover_without_privilege',
    'create_initialize_without_privilege',
    'create_concurrent_same_name',
    'create_external_publication_conflict',
    'create_crash_before_publication',
    'create_published_restart_recovery',
    'create_retired_receipt_recovery',
)
DROP_TABLE_DDL_CASES = (
    'drop_suspended_portal_lock',
    'drop_abort_before_publication',
    'drop_recover_after_gc',
    'drop_held_read_and_recreate',
    'drop_recover_after_mapping_replacement',
    'drop_reject_view_dependency',
    'drop_reject_event_trigger',
    'drop_reject_not_owner',
    'drop_reject_transaction',
    'drop_reject_cascade',
    'drop_reject_if_exists',
    'drop_reject_managed_then_local',
    'drop_reject_local_then_managed',
)
ADD_COLUMN_DDL_CASES = (
    'add_column_reject_duplicate_lowercase',
    'add_column_reject_duplicate_uppercase',
    'add_column_reject_duplicate_quoted',
    'add_column_reject_not_null',
    'add_column_reject_default',
    'add_column_reject_generated',
    'add_column_reject_identity',
    'add_column_reject_unique',
    'add_column_reject_check',
    'add_column_reject_primary_key',
    'add_column_reject_reference',
    'add_column_reject_bounded_varchar',
    'add_column_reject_timestamp_precision',
    'add_column_reject_unbounded_numeric',
    'add_column_reject_excess_numeric_precision',
    'add_column_reject_scale_above_precision',
    'add_column_reject_negative_scale',
    'add_column_reject_if_not_exists_lowercase',
    'add_column_reject_if_not_exists_uppercase',
    'add_column_reject_if_not_exists_quoted',
    'add_column_reject_if_not_exists_missing',
    'add_column_reject_two_additions',
    'add_column_reject_add_then_drop',
    'add_column_reject_drop_then_add',
    'add_column_reject_add_then_default',
    'add_column_reject_default_then_add',
    'add_column_reject_reader',
    'add_column_suspended_portal_lock',
    'add_column_owner_search_path',
    'add_column_prepared_plan_invalidation',
    'add_column_abort_before_publication',
    'add_column_recover_after_publication',
    'add_column_recover_after_frontend_restart',
    'add_column_replay_receipt_after_restart',
    'add_column_missing_table',
    'add_column_if_exists_missing_table',
    'add_column_reject_transaction',
)
IDENTITY_DDL_CASES = (
    'identity_date',
    'identity_interleaved_append',
    'identity_integer',
    'identity_text',
    'identity_boolean_decimal',
    'identity_temporal_binary_float',
    'identity_time_uuid_smallint',
)
SQL_DDL_CASES = (
    'optional_column_schema_change',
    *ADD_COLUMN_DDL_CASES,
    *DROP_TABLE_DDL_CASES,
    *CREATE_TABLE_DDL_CASES,
    *IDENTITY_DDL_CASES,
)


SCAN_CASES = ('legacy_master_read_fallback', 'pinned_snapshot_and_expiration', 'static_partition_pruning', 'typed_partition_pruning', 'multi_field_partitions', 'independent_dynamic_pruning', 'independent_pruning_cost', 'join_partition_pruning')


READ_WRITE_CASES = (
    'insert_explain_admission',
    'initial_append_and_snapshot',
    'out_of_range_pruning',
    'matching_key_read',
    'prepared_filtered_append',
    'prepared_empty_append',
    'publication_receipt_replay',
    'begin_write_interruption',
    'seal_write_interruption',
    'commit_write_interruption',
    'historical_snapshot_after_self_append',
    'read_write_transaction_rejection',
    'repeat_portal_execute',
    'publication_receipt_without_manifest',
    'parallel_publication_restart',
    'hdfs_direct_io',
    'hdfs_result_disk_replacement',
    'hdfs_upload_cancel',
    'hdfs_metadata_footer_reads',
    'hdfs_unknown_data_close',
    'hdfs_metadata_output_close',
    'hdfs_metadata_publish_close',
    'hdfs_metadata_publish_exists',
    'hdfs_metadata_publish_lost',
    'hdfs_immutable_metadata_validation',
    *RANGE_READ_CASES,
    'read_range_close_journal_restart',
    'read_execution_abort',
    'read_begin_response_loss',
    'read_end_response_loss',
    'read_close_journal_restart',
    'snapshot_expiration_gc',
    'table_drop_and_recreate',
    'read_restart_gc',
    'schema_mapping',
    'manifest_rewrite_concurrent_publication',
    'manifest_rewrite_planning_comparison',
    'manifest_rewrite_crash_before_publication',
    'manifest_rewrite_crash_after_publication',
    'hdfs_unconfirmed_worker_exit',
    'cow_update_integer_key',
    'cow_update_bigint_key_without_value_change',
    'cow_update_smallint_key_to_null',
    'cow_delete_bigint_key',
    'cow_delete_smallint_key',
    'cow_delete_integer_key',
    'cow_delete_no_match_after_removal',
    'cow_statement_scope_update',
    'cow_statement_scope_delete',
    'cow_unsupported_statement_delete_without_predicate',
    'cow_unsupported_statement_delete_returning_key',
    'cow_unsupported_statement_delete_returning_star',
    'cow_unsupported_statement_delete_returning_no_match',
    'cow_unsupported_statement_delete_returning_expression',
    'cow_unsupported_statement_delete_subquery_key',
    'cow_unsupported_statement_delete_is_null',
    'cow_unsupported_statement_delete_false',
    'cow_unsupported_statement_delete_null_boolean',
    'cow_unsupported_statement_delete_equals_null',
    'cow_unsupported_statement_delete_reverse_equality',
    'cow_unsupported_statement_delete_range',
    'cow_unsupported_statement_delete_conjunction',
    'cow_unsupported_statement_delete_disjunction',
    'cow_unsupported_statement_delete_in',
    'cow_unsupported_statement_delete_between',
    'cow_unsupported_statement_delete_null_safe_equality',
    'cow_unsupported_statement_merge_matched_update',
    'cow_unsupported_statement_merge_matched_delete',
    'cow_unsupported_statement_merge_unmatched_insert',
    'cow_unsupported_statement_merge_matched_noop',
    'cow_unsupported_statement_merge_unmatched_target_noop',
    'cow_unsupported_statement_merge_unmatched_source_noop',
    'cow_unsupported_statement_merge_unmatched_source_update',
    'cow_unsupported_statement_merge_unmatched_source_delete',
    'cow_unsupported_statement_merge_unmatched_target_insert',
    'cow_unsupported_statement_truncate_plain',
    'cow_unsupported_statement_truncate_continue_identity',
    'cow_unsupported_statement_truncate_restart_identity',
    'cow_unsupported_statement_truncate_restrict',
    'cow_unsupported_statement_truncate_cascade',
    'cow_unsupported_statement_truncate_only',
    'cow_unsupported_statement_truncate_star',
    'cow_unsupported_statement_truncate_managed_first',
    'cow_unsupported_statement_truncate_input_first',
    'cow_unsupported_statement_update_without_predicate',
    'cow_unsupported_statement_update_returning_key',
    'cow_unsupported_statement_update_returning_star',
    'cow_unsupported_statement_update_returning_no_match',
    'cow_unsupported_statement_update_returning_expression',
    'cow_unsupported_statement_update_subquery_key',
    'cow_unsupported_statement_update_is_null',
    'cow_unsupported_statement_update_false',
    'cow_unsupported_statement_update_null_boolean',
    'cow_unsupported_statement_update_equals_null',
    'cow_unsupported_statement_update_reverse_equality',
    'cow_unsupported_statement_update_range',
    'cow_unsupported_statement_update_conjunction',
    'cow_unsupported_statement_update_disjunction',
    'cow_unsupported_statement_update_in',
    'cow_unsupported_statement_update_between',
    'cow_unsupported_statement_update_null_safe_equality',
    'cow_unsupported_statement_update_key',
    'cow_unsupported_statement_update_value_expression',
    'cow_unsupported_statement_update_multiple_columns',
    'cow_unsupported_statement_update_from',
    'cow_unsupported_statement_delete_using',
    'cow_unsupported_statement_update_with_cte',
    'cow_unsupported_statement_delete_with_cte',
    'cow_binding_error_update_missing_target',
    'cow_binding_error_update_missing_key',
    'cow_binding_error_delete_missing_key',
    'cow_binding_error_update_quoted_target',
    'cow_binding_error_update_quoted_key',
    'cow_binding_error_delete_quoted_key',
    'cow_binding_error_update_hidden_table_name',
    'cow_binding_error_delete_hidden_table_name',
    'cow_binding_error_update_alias_case_mismatch',
    'cow_binding_error_delete_alias_case_mismatch',
    'cow_identifier_no_match_update_casefold',
    'cow_identifier_no_match_update_quoted',
    'cow_identifier_no_match_delete_casefold',
    'cow_identifier_no_match_delete_quoted',
    'cow_identifier_no_match_update_alias_casefold',
    'cow_identifier_no_match_delete_alias_casefold',
    'cow_identifier_no_match_update_quoted_alias',
    'cow_identifier_no_match_delete_quoted_alias',
    'cow_typed_no_match_update_smallint',
    'cow_typed_no_match_update_integer',
    'cow_typed_no_match_update_bigint',
    'cow_typed_no_match_delete_smallint',
    'cow_typed_no_match_delete_integer',
    'cow_typed_no_match_delete_bigint',
    'cow_explicit_transaction_default_update',
    'cow_explicit_transaction_default_delete',
    'cow_explicit_transaction_read_only_update',
    'cow_explicit_transaction_read_only_delete',
    'cow_permissions',
    'losing_attempt_cleanup_after_restart',
)


OVERWRITE_CASES = (
    'overwrite_same_partition_conflict',
    'overwrite_disjoint_append',
    'overwrite_reply_loss_and_empty_scope',
    'overwrite_admission_and_permissions',
    'overwrite_disconnected_receipt',
    'overwrite_duplicate_operation_restart',
    'cow_delete_publication_and_restart',
    'cow_update_publication_and_restart',
)

def main():
    from hdfs_fixture import configure_hdfs_oracle
    shared_rejections = '--shared-ddl-admission' in sys.argv
    shared_reads = '--shared-read-cases' in sys.argv
    if shared_reads:
        sys.argv.remove('--shared-read-cases')
        if shared_rejections or '--case' in sys.argv:
            raise ValueError('Shared Iceberg reads require one reviewed seed group without a fixed case')
    shared_family = 'create'
    if '--shared-family' in sys.argv:
        index = sys.argv.index('--shared-family')
        shared_family = sys.argv[index + 1]
        del sys.argv[index:index + 2]
    if shared_rejections:
        sys.argv.remove('--shared-ddl-admission')
        if '--sql-ddl-only' not in sys.argv or '--case' in sys.argv or shared_family not in ('create', 'add-column'):
            raise ValueError('Shared DDL fixture requires a reviewed SQL DDL environment')
    if shared_reads:
        from iceberg_shared_cases import FULL_PARTITION_CASES, SHARED_ICEBERG_READ_GROUPS
        if shared_family == 'ddl:all':
            if not local_ddl_entry(sys.argv[5:]):
                raise ValueError('Unified SQL-DDL host requires the local SQL-DDL entry')
        elif shared_family in FULL_PARTITION_CASES:
            if any(flag in sys.argv for flag in ('--hdfs', '--real-hdfs', '--webhdfs-read')):
                raise ValueError('Combined partition seeds require local storage')
        elif shared_family not in set(SHARED_ICEBERG_READ_GROUPS.values()):
            raise ValueError('Unknown shared Iceberg read group')
    join_cases = None
    if '--shared-join-cases' in sys.argv:
        index = sys.argv.index('--shared-join-cases')
        join_cases = json.loads(sys.argv[index + 1])
        del sys.argv[index:index + 2]
    if shared_reads and shared_family == 'join':
        from iceberg_shared_cases import SHARED_JOIN_PRUNING_CASES
        if (not isinstance(join_cases, list) or not join_cases
                or any(not isinstance(case, str) or case not in SHARED_JOIN_PRUNING_CASES for case in join_cases)
                or len(set(join_cases)) != len(join_cases)):
            raise ValueError('Shared join pruning requires the exact selected case list')
    elif join_cases is not None:
        raise ValueError('Join case list requires the shared join fixture')
    master_scan = None
    if '--master-scan' in sys.argv:
        i = sys.argv.index('--master-scan')
        master_scan = Path(sys.argv[i + 1]).resolve()
        del sys.argv[i:i + 2]
    uuid_hash_join_only = '--uuid-partition-hash-join-only' in sys.argv
    if uuid_hash_join_only:
        sys.argv.remove('--uuid-partition-hash-join-only')
    timestamptz_hash_join_only = '--timestamptz-partition-hash-join-only' in sys.argv
    if timestamptz_hash_join_only:
        sys.argv.remove('--timestamptz-partition-hash-join-only')
    partition_key_operations = '--partition-key-operations' in sys.argv
    if partition_key_operations:
        sys.argv.remove('--partition-key-operations')
    create_recovery_only = '--create-recovery-only' in sys.argv
    if create_recovery_only:
        sys.argv.remove('--create-recovery-only')
    schema_recovery_only = '--schema-recovery-only' in sys.argv or create_recovery_only
    if '--schema-recovery-only' in sys.argv:
        sys.argv.remove('--schema-recovery-only')
    sql_only = '--sql-ddl-only' in sys.argv or schema_recovery_only
    ddl_case = scan_case = partition_operation_case = typed_partition_case = auto_layout_case = read_write_case = overwrite_workflow_case = rewrite_workflow_case = None
    if '--case' in sys.argv:
        index = sys.argv.index('--case')
        if index + 1 == len(sys.argv):
            raise SystemExit('--case requires an Iceberg case ID')
        selected = sys.argv[index + 1]
        if partition_key_operations:
            partition_operation_case = selected
        elif '--local-auto-rewrite' in sys.argv:
            auto_layout_case = selected
        elif sql_only and selected in (*SQL_DDL_CASES, 'real_partition_recovery'):
            ddl_case = selected
        elif any(flag in sys.argv for flag in (
            '--local-partition-rewrite-types', '--local-partition-overwrite-types',
            '--local-day-partition-overwrite', '--pg-partition-overwrite-types',
        )):
            typed_partition_case = selected
        elif master_scan and (selected in SCAN_CASES or selected.startswith(('typed_pruning_', 'static_pruning_', 'join_pruning_', 'multi_partition_'))):
            scan_case = selected
        elif (
            ('--rewrite-files' in sys.argv or '--rewrite-partition-files' in sys.argv)
            and selected in (
                'rewrite_concurrent_append_preserves_snapshot',
                'rewrite_replaced_input_conflict',
                'rewrite_receipt_restart',
                'rewrite_cross_partition_explicit',
                'rewrite_cross_partition_implicit',
                'rewrite_preview_stability',
            )
        ):
            rewrite_workflow_case = selected
        elif '--pg-partition-overwrite' in sys.argv and selected in OVERWRITE_CASES:
            overwrite_workflow_case = selected
        elif selected in READ_WRITE_CASES:
            read_write_case = selected
        else:
            raise SystemExit('Case ID does not match the selected Iceberg workflow')
        del sys.argv[index:index + 2]
    tpcds_nightly = '--tpcds-nightly-partition' in sys.argv
    tpcds_partition = '--tpcds-partition' in sys.argv or tpcds_nightly
    pruning_suite = os.environ.get('LEMO_ICEBERG_PRUNING_SF10_SOURCE') if tpcds_nightly else None
    if tpcds_partition:
        os.environ['LEMO_FRONTEND_PG_RPC_TIMEOUT_MS'] = '300000' if tpcds_nightly else '180000'
    typed_rewrite_case = '--local-partition-rewrite-types' in sys.argv
    local_auto_rewrite = '--local-auto-rewrite' in sys.argv
    embedded_auto_rewrite = '--embedded-auto-rewrite' in sys.argv
    if embedded_auto_rewrite:
        assert local_auto_rewrite
        sys.argv.remove('--embedded-auto-rewrite')
    if local_auto_rewrite:
        sys.argv.remove('--local-auto-rewrite')
    local_rewrite_recovery = '--local-auto-rewrite-recovery' in sys.argv
    if local_rewrite_recovery:
        sys.argv.remove('--local-auto-rewrite-recovery')
    local_typed_overwrite = '--local-partition-overwrite-types' in sys.argv
    day_overwrite_case = '--local-day-partition-overwrite' in sys.argv
    if day_overwrite_case:
        sys.argv.remove('--local-day-partition-overwrite')
    local_typed_overwrite = local_typed_overwrite or day_overwrite_case
    typed_overwrite_case = '--pg-partition-overwrite-types' in sys.argv or local_typed_overwrite
    overwrite_case = '--pg-partition-overwrite' in sys.argv
    native_unpartitioned_crash = '--native-unpartitioned-upload-crash' in sys.argv
    native_crash = '--native-upload-crash' in sys.argv or native_unpartitioned_crash
    worker_restart_proof = '--auto-rewrite-worker-proof' in sys.argv
    auto_rewrite_unsealed = '--auto-rewrite-unsealed' in sys.argv
    auto_before_handoff = '--auto-rewrite-before-handoff' in sys.argv
    auto_before_begin = '--auto-rewrite-before-begin' in sys.argv
    auto_begin_recovery = auto_before_handoff or auto_before_begin
    auto_rewrite_case = ('--auto-rewrite-case' in sys.argv or local_rewrite_recovery or
                         auto_rewrite_unsealed or auto_begin_recovery or worker_restart_proof)
    partition_rewrite = '--rewrite-partition-files' in sys.argv
    rewrite_case = '--rewrite-files' in sys.argv or partition_rewrite
    small_case = native_crash or overwrite_case or (typed_overwrite_case and not local_typed_overwrite) or rewrite_case or auto_rewrite_case
    if small_case:
        os.environ['LEMO_FRONTEND_PG_RPC_TIMEOUT_MS'] = '5000'
    simulated_unsealed = (auto_rewrite_unsealed or worker_restart_proof) and '--hdfs' in sys.argv
    real_hdfs = '--real-hdfs' in sys.argv or (small_case and not local_rewrite_recovery and not simulated_unsealed)
    hdfs_cases = '--hdfs' in sys.argv or real_hdfs
    # Named identity cases write only dates.* from business.input. Keep
    # the full schema for unfiltered DDL, recovery and real Hadoop runs.
    identity_only = ddl_case in IDENTITY_DDL_CASES and not (schema_recovery_only or real_hdfs)
    # Independent DDL cases on the shared WebHDFS fixture
    # need neither partition nor search_path fixtures. Keep orders for DROP.
    independent_ddl = ddl_case in LOCAL_DDL_INDEPENDENT_CASES and not (real_hdfs or schema_recovery_only)
    independent_create = independent_ddl and ddl_case in CREATE_TABLE_DDL_CASES
    full_ddl_setup = sql_only and not (identity_only or independent_ddl)
    bind_input_only = identity_only or local_auto_rewrite or independent_create
    local_reads = not hdfs_cases and (
        read_write_case is not None or
        (shared_reads and shared_family in ('cow', 'basic:seeded', 'basic:range')))
    simulated_hdfs_workflow = hdfs_cases and not (real_hdfs or schema_recovery_only) and (
        ddl_case is not None or read_write_case is not None or
        (shared_reads and shared_family in ('basic:empty', 'basic:seeded')))
    overlap_startup = not (master_scan or tpcds_partition) and (
        identity_only or local_reads or independent_ddl or simulated_hdfs_workflow)
    if not overlap_startup:
        from pyiceberg.table import StaticTable
    webhdfs_read = '--webhdfs-read' in sys.argv
    if webhdfs_read:
        assert hdfs_cases
        sys.argv.remove('--webhdfs-read')
    if scan_case in ('independent_dynamic_pruning', 'independent_pruning_cost') and real_hdfs:
        raise SystemExit('Independent dynamic pruning uses the local source fixture')
    if ddl_case == 'real_partition_recovery' and not real_hdfs:
        raise SystemExit('Partition recovery requires --real-hdfs')
    if scan_case and (os.environ.get('LEMO_MASTER_SCAN_Q55_SOURCE') or os.environ.get('LEMO_MASTER_SCAN_DAILY_SOURCE')):
        raise SystemExit('Select the complete master scan workflow for external benchmark fixtures')
    if master_scan and real_hdfs:
        os.environ.setdefault('LEMO_FRONTEND_PG_RPC_TIMEOUT_MS', '5000')
    binary, deps, module, metadata = map(lambda p: Path(p).resolve(), [a for a in sys.argv[1:] if a not in ('--hdfs', '--real-hdfs', '--sql-ddl-only', '--native-upload-crash', '--native-unpartitioned-upload-crash', '--pg-partition-overwrite', '--pg-partition-overwrite-types', '--local-partition-overwrite-types', '--local-partition-rewrite-types', '--rewrite-files', '--rewrite-partition-files', '--auto-rewrite-case', '--auto-rewrite-unsealed', '--auto-rewrite-before-handoff', '--auto-rewrite-before-begin', '--auto-rewrite-worker-proof', '--tpcds-partition', '--tpcds-nightly-partition')])
    root = Path(tempfile.mkdtemp(prefix='pg-iceberg-', dir=ROOT / 'runs'))
    timings = FixtureTimings(root)
    if shared_rejections or shared_reads:
        announce_fixture_root(root)
    sockets = Path(tempfile.mkdtemp(prefix='lemo-ice-', dir='/tmp'))
    frontend, store = root / 'frontend', root / 'store'
    q55_source = os.environ.get('LEMO_MASTER_SCAN_Q55_SOURCE') if master_scan else None
    daily_source = os.environ.get('LEMO_MASTER_SCAN_DAILY_SOURCE') if master_scan else None
    assert not (q55_source and daily_source)
    benchmark_source = daily_source or q55_source
    benchmark_prepare = benchmark_source == 'prepare'
    if benchmark_source:
        benchmark_source = root if benchmark_prepare else Path(benchmark_source).resolve()
        assert benchmark_source.parent == ROOT / 'runs' and benchmark_source.name.startswith('pg-iceberg-')
        store = benchmark_source / 'store'
        benchmark_dataset = Path(os.environ['LEMO_TPCDS_SF10_DATASET']).resolve()
    compact_source = os.environ.get('LEMO_TPCDS_COMPACT_SOURCE') if tpcds_partition and not tpcds_nightly else None
    print('artifacts=' + str(root), flush=True)
    children, logs = [], []
    shared_workers = []
    client, proxy, pg_started = None, None, False
    faults = {'drop': False, 'lost': False, 'fail': None, 'drop_read_begin': False, 'drop_read_end': False, 'block_read_end': False, 'read_end_blocked': False, 'ddl_before': None, 'ddl_after': None, 'ddl_block_ack': False, 'ddl_block_recover': False}
    rewrite_checks = []
    metadata_calls = []
    acknowledged_commits = set()
    abort_requests = []
    fixture = None
    child_env = dict(os.environ, LEMO_METADATA_IO_TRACE_ENABLED='1')
    if real_hdfs:
        from hdfs_real_fixture import RealHdfsFixture as HdfsFixture
    else:
        from hdfs_fixture import HdfsFixture
    fixture = HdfsFixture(root / 'hdfs', ready_timeout=100) if small_case and real_hdfs else HdfsFixture(root / 'hdfs')
    child_env.update(LEMO_METADATA_WAREHOUSE_URI='hdfs://warehouse/tables',
                     LEMO_STORAGE_HDFS_WEB_ENDPOINT=fixture.endpoint, LEMO_STORAGE_HDFS_AUTHORITY='warehouse',
                     LEMO_STORAGE_HDFS_USER='metadata-user')
    if real_hdfs and not webhdfs_read:
        child_env.pop('LEMO_STORAGE_HDFS_READ_BACKEND', None)
        child_env['LEMO_STORAGE_HDFS_RPC_ENDPOINT'] = f'{fixture.host}:{fixture.ports[0]}'
        scan_backend = 'libhdfspp'
    else:
        child_env['LEMO_STORAGE_HDFS_READ_BACKEND'] = 'webhdfs'
        child_env['LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND'] = 'webhdfs'
        scan_backend = 'webhdfs'
    print(f'HDFS backend (Master/Worker scan, TM warehouse): {scan_backend}', flush=True)

    def object_path(uri):
        return fixture.path(uri) if fixture else Path(uri)

    def run(args):
        p = subprocess.run(list(map(str, args)), capture_output=True, text=True, timeout=45)
        assert p.returncode == 0, (args, p.stdout, p.stderr)
        return p.stdout

    def start(args, label, env=None):
        if args[0] == metadata:
            assert args[2].name == 'data'
            args = [*args[:2], args[2].parent]
        log = (root / f'{label}-{len(children)}.log').open('w')
        logs.append(log)
        p = subprocess.Popen(list(map(str, args)), stdout=log, stderr=log, env=env)
        children.append(p)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            assert p.poll() is None, Path(log.name).read_text()
            for line in Path(log.name).read_text().splitlines():
                if line.startswith(label + '='):
                    if shared_reads and label == 'worker':
                        address=line.split()[0].split('=', 1)[1]
                        incarnation=next(token.split('=',1)[1] for token in line.split() if token.startswith('incarnation='))
                        shared_workers.append((address,incarnation))
                    return p, line.split()[0].split('=', 1)[1]
            time.sleep(.02)
        raise AssertionError('startup timed out: ' + str(log.name))

    def location(table='orders', namespace='default'):
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute("SELECT metadata FROM ice_tables WHERE ns=? AND name=?", (namespace, table)).fetchone()[0]

    def oracle():
        return Counter((r['user_id'], r['amount']) for r in
                       StaticTable.from_metadata(location()).scan().to_arrow().to_pylist())

    def current_master_log():
        return Path(next(log.name for log in reversed(logs)
                         if Path(log.name).name.startswith('coordinator-')))

    def query(sql):
        rows, errors, _, _ = client.query(sql)
        assert not errors, (sql, errors)
        return rows

    def failed(sql, state):
        _, errors, _, _ = client.query(sql)
        assert errors and errors[0]['C'] == state, (sql, errors)

    def write_job(operation):
        path = root / 'master/metadata-writes' / operation
        assert not path.exists(), 'cluster write depends on Master disk'
        return 'catalog:' + operation

    def catalog_handoff(operation):
        from grpc_transport import message_class, method_descriptor
        request = message_class(method_descriptor('Metadata', 'LoadWriteHandoff').input_type)
        with channel(endpoint) as peer:
            record = metadata_rpc(peer, 'Metadata', 'LoadWriteHandoff', request(operation=operation))
        assert record.write.operation == operation
        return record

    def selected_paths(job):
        return [f.path for f in catalog_handoff(job.removeprefix('catalog:')).files]

    def check_scope_response_loss(peer):
        faults['lose_scope_response'] = True
        rows, errors, _, _ = peer.query('SELECT COUNT(*) FROM business.orders')
        assert errors and not rows and 'unconfirmed_read' in faults
        reads_drained()
        with sqlite3.connect(store / 'catalog.db') as db:
            assert db.execute('SELECT state FROM ice_read_transactions WHERE transaction_id=?',
                              (faults['unconfirmed_read'],)).fetchone() == ('aborted',)

    def read_journals():
        local = list((root / 'master/metadata-reads').glob('*.read'))
        assert not local, 'cluster read recovery depends on the Master disk'
        return list((store / 'read-scopes').glob('*/*.read'))

    def consumers_drained(diagnostics):
        counts = {line.split()[0]: int(line.split()[2]) for line in diagnostics.splitlines()
                  if line.startswith(('LEMO_QUERIES 1 ', 'LEMO_DETACHED_RESULTS 1 '))}
        return counts['LEMO_QUERIES'] == counts['LEMO_DETACHED_RESULTS']

    def reads_drained(held_ids=()):
        deadline = time.monotonic() + 10
        while True:
            with sqlite3.connect(store / 'catalog.db') as db:
                active = db.execute("SELECT count(*) FROM ice_read_transactions WHERE state='active'" +
                                    (" AND transaction_id NOT IN (" + ','.join('?' for _ in held_ids) + ")" if held_ids else ''), held_ids).fetchone()[0]
            if active == 0 and not read_journals():
                return
            assert time.monotonic() < deadline, ('execution read scopes did not drain', active)
            time.sleep(.05)

    def run_shared_reads():
        nonlocal client, master, workers
        from iceberg_read_environment import shared_read_cases, close_connection, CaseTimeBudget
        from iceberg_shared_cases import SHARED_ICEBERG_READ_GROUPS
        from iceberg_read_cases import prepare_typed_pruning, check_cow_case, check_basic_read_case, check_read_fault_case
        from metadata_master_scan_cases import (exercise_partition_key_operations, seed_partition_cases,
                                               partition_cases, typed_partition_cases, join_partition_cases)
        from metadata_partition_sql_cases import exercise_multi_partition
        from test_worker_resources import rpc as fixture_rpc
        allowed = frozenset(case for case, group in SHARED_ICEBERG_READ_GROUPS.items() if group == shared_family)
        if shared_family == 'join':
            allowed = frozenset(join_cases)
        if shared_family in FULL_PARTITION_CASES:
            allowed = FULL_PARTITION_CASES[shared_family]
            representative = None  # Both preparation helpers select all their tables.
        else:
            representative = min(allowed)
        local_head = None
        retired_join_processes = set()
        join_enabled = True
        join_restarts = 0
        join_heads = {}
        join_log = None
        if shared_family.startswith('ddl:'):
            assert sql_only and not master_scan and not schema_recovery_only
        elif shared_family == 'cow' or shared_family.startswith('basic:'):
            assert not master_scan and not sql_only
            assert shared_family != 'cow' or not hdfs_cases
        else:
            assert master_scan and not benchmark_source and not tpcds_nightly and not sql_only
            assert partition_key_operations == shared_family.startswith('keys:')
        def health():
            assert all(process.poll() is None for process in children
                       if process not in retired_join_processes), 'Shared Iceberg service exited'
            assert len(shared_workers) == len(workers) == 2, 'Shared Iceberg Worker identities missing'
            assert not any(faults.get(name) for name in ('drop','lost','fail','drop_read_begin','drop_read_end',
                'block_read_end','read_end_blocked','ddl_before','ddl_after','ddl_block_ack','ddl_block_recover',
                'legacy_master_read')), 'Fault remains armed'
            assert 'scan_counts' not in faults, 'Scan observation remains armed'
            if master_scan and real_hdfs and not webhdfs_read:
                assert not any(q.get('user.name') == ['metadata-user'] for _, _, q in fixture.requests)
        def drained():
            reads_drained()
            deadline = time.monotonic() + 10
            while True:
                health()
                diagnostic = fixture_rpc(master_ep, 6, 'LEMO_CLUSTER 1 diagnostics')
                capacities = [list(map(int, fixture_rpc(address, 7, json.dumps(incarnation)).split()))
                              for address, incarnation in shared_workers]
                with sqlite3.connect(store/'catalog.db') as db:
                    pins = db.execute('SELECT count(*) FROM ice_reads WHERE released=0').fetchone()[0]
                if pins == 0 and consumers_drained(diagnostic) and all(running == queued == 0 for _, running, queued in capacities):
                    return
                assert time.monotonic() < deadline, (pins, diagnostic, capacities)
                time.sleep(.02)
        def restart_join_mode(enabled):
            nonlocal master, workers, join_enabled, join_restarts, join_log
            drained()
            for process in [*workers, master]:
                process.terminate()
                process.wait(timeout=10)
                retired_join_processes.add(process)
            shared_workers.clear()
            join_restarts += 1
            arguments = list(coordinator_args)
            arguments[2] = master_ep
            options = [] if enabled else ['--query-iceberg-join-partition-pruning-enabled', 'off']
            master, _ = start(arguments + options, 'coordinator', coordinator_env)
            join_log = Path(logs[-1].name)
            workers = [start([binary, 'worker', master_ep, '127.0.0.1:0',
                              root / f'worker-shared-join-{join_restarts}-{n}'], 'worker', worker_env)[0]
                       for n in range(2)]
            deadline = time.monotonic() + 20
            while True:
                members = run([binary, 'cluster-members', master_ep]).splitlines()[1:]
                if len(members) == len(workers) and all(shlex.split(row)[4] == 'alive' for row in members):
                    break
                assert time.monotonic() < deadline, members
                time.sleep(.02)
            assert {name: location(name) for name in join_heads} == join_heads
            join_enabled = enabled
            health()
        def prepare(peer):
            nonlocal client, local_head, join_log
            client = peer
            if shared_family == 'ddl:drop':
                from metadata_drop_sql_cases import exercise as drop_case
                drop_case(binary, endpoint, store, root, schema, run, object_path, query, peer,
                          frontend, reads_drained, new_ddl_client, faults, restart_ddl_frontend,
                          fixture, case='drop_reject_transaction', prepare_only=True)
            elif shared_family in ('ddl:add-reader', 'ddl:add-portal'):
                from metadata_schema_cases import prepare_add_column_environment
                local_head = prepare_add_column_environment(binary, endpoint, store, root, schema,
                    run, query, frontend, reads_drained)
                if shared_family == 'ddl:add-portal':
                    query('INSERT INTO business.schema_orders SELECT user_id,amount FROM business.input')
            elif shared_family in ('ddl:privilege', 'ddl:inherits'):
                query('CREATE SCHEMA created')
                if shared_family == 'ddl:inherits':
                    query('CREATE TABLE created.lifecycle (user_id bigint NOT NULL, amount numeric(38,6))')
            elif shared_family.startswith('basic:'):
                assert query('SELECT COUNT(*) FROM business.orders') == [['0' if shared_family == 'basic:empty' else '3']]
            elif shared_family == 'legacy-read':
                from metadata_master_scan_cases import prepare_master_read_seed
                original = prepare_master_read_seed(query, reads_drained, location)
                assert len({task.file.file_path for task in original.scan().plan_files()}) == 3
            elif shared_family.startswith('keys:'):
                exercise_partition_key_operations(root, query, location, peer, case=representative, prepare_only=True)
            elif shared_family.startswith('typed:'):
                prepare_typed_pruning(query, location, peer, case=representative)
            elif shared_family == 'join':
                seed_partition_cases(query)
                query('CREATE TABLE prune.keys (k BIGINT)')
                query('INSERT INTO prune.keys SELECT user_id FROM business.input')
                join_heads.update({name: location(name) for name in ('events', 'keys')})
                join_log = next(root.glob('coordinator-*.log'))
            elif shared_family == 'static':
                seed_partition_cases(query)
            elif shared_family.startswith('multi:'):
                query('CREATE SCHEMA dates')
                if shared_family != 'multi:invalid':
                    exercise_multi_partition(query, location, next(root.glob('coordinator-*.log')),
                                             peer, case=representative, prepare_only=True)
        def execute(case, peer, case_root):
            nonlocal client
            client = peer
            if shared_family == 'ddl:drop':
                from metadata_drop_sql_cases import exercise as drop_case
                drop_case(binary, endpoint, store, root, schema, run, object_path, query, peer,
                          frontend, reads_drained, new_ddl_client, faults, restart_ddl_frontend,
                          fixture, case=case, prepared=True)
                if case == 'drop_reject_not_owner':
                    query('DROP OWNED BY drop_denied; DROP ROLE drop_denied')
            elif shared_family in ('ddl:add-reader', 'ddl:add-portal'):
                from metadata_schema_cases import check_add_column_session
                check_add_column_session(case, store, query, peer, local_head, new_ddl_client)
                if case == 'add_column_reject_reader':
                    query('DROP OWNED BY ddl_reader; DROP ROLE ddl_reader')
            elif shared_family == 'ddl:privilege':
                from metadata_create_sql_cases import check_create_privileges
                check_create_privileges(case, query, failed)
                query('DROP OWNED BY ddl_owner; DROP ROLE ddl_owner')
            elif shared_family == 'ddl:inherits':
                from metadata_create_sql_cases import check_create_rejections
                def catalog_rows(sql, args=()):
                    with sqlite3.connect(store/'catalog.db') as db:
                        return db.execute(sql, args).fetchall()
                def table(name):
                    return catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created' AND name=?", (name,))
                check_create_rejections(case, query, peer, failed, table, catalog_rows, prepared=True)
            elif shared_family == 'basic:range' or (shared_family == 'basic:seeded' and case in (
                    'read_execution_abort', 'read_begin_response_loss', 'read_end_response_loss')):
                if case == 'read_begin_response_loss':
                    check_scope_response_loss(peer)
                check_read_fault_case(case, client=peer, query=query, reads_drained=reads_drained,
                                      store=store, faults=faults, expected=bag, master_log=current_master_log(),
                                      workers=workers, master_endpoint=master_ep)
            elif shared_family == 'join':
                join_partition_cases(root, join_log, query, reads_drained,
                    join_heads['events'], enabled=join_enabled, case=case)
                (case_root / 'join-pruning-mode.json').write_text(json.dumps({
                    'enabled': join_enabled, 'metadata': join_heads, 'restart_count': join_restarts,
                    'backend_pid': peer.key[0],
                }, indent=2) + '\n')
                if not join_enabled:
                    enabled_receipt = json.loads((case_root.parent/'on/join-pruning-mode.json').read_text())
                    assert enabled_receipt['enabled'] is True and enabled_receipt['metadata'] == join_heads
                    (case_root.parent/'join-pruning-modes.json').write_text(json.dumps({
                        'modes': [True, False], 'metadata': join_heads, 'restart_count': join_restarts,
                        'fresh_session_per_mode': True,
                    }, indent=2) + '\n')
            elif shared_family == 'legacy-read':
                from metadata_master_scan_cases import check_legacy_master_read
                check_legacy_master_read(query, faults)
            elif shared_family.startswith('basic:'):
                check_basic_read_case(case, query=query, failed=failed, location=location,
                                      first=first, faults=faults)
            elif shared_family.startswith('keys:'):
                exercise_partition_key_operations(case_root, query, location, peer, case=case,
                                                  prepared=True, fixture_root=root)
            elif shared_family.startswith('typed:'):
                typed_partition_cases(next(root.glob('coordinator-*.log')), query, case=case)
            elif shared_family == 'static':
                partition_cases(case_root, query, case=case, prepared=True, fixture_root=root)
            elif shared_family.startswith('multi:'):
                exercise_multi_partition(query, location, next(root.glob('coordinator-*.log')),
                                         peer, case=case, prepared=True)
            else:
                check_cow_case(client=peer, failed=failed, json=json, location=location, oracle=oracle,
                               query=query, read_write_case=case, reads_drained=reads_drained)
        initial, client = client, None
        try:
            close_connection(initial)
            timings.switch('shared_environment')
            budget = CaseTimeBudget(float(os.environ.get('LEMO_E2E_CASE_TIMEOUT', '0')))
            def prepare_join_modes(run_case):
                budget.spent[join_cases[0]] = time.monotonic() - float(os.environ.pop('LEMO_E2E_JOIN_STARTED'))
                for case in join_cases:
                    try:
                        run_case(case, evidence_group='on')
                    except BaseException as error:
                        raise RuntimeError(f'Join pruning enabled phase failed for {case}') from error
                budget.run(join_cases[0], lambda: restart_join_mode(False))
            shared_read_cases(root, store, new_ddl_client, prepare, execute, drained, health, object_path, allowed,
                before_cases=prepare_join_modes if shared_family == 'join' else None,
                case_group='off' if shared_family == 'join' else None,
                case_budget=budget if shared_family == 'join' else None)
        finally:
            # The shared host owns all case connections, including failed cases.
            client = None

    def new_ddl_client():
        value = TaggedClient(sockets / '.s.PGSQL.55442')
        value.socket.settimeout(30)
        if master_scan:
            _, errors, _, _ = value.query('SET trace = on')
            if errors:
                value.close()
                raise AssertionError(errors)
        return value

    def restart_ddl_frontend(action):
        nonlocal client, pg_started
        if action in ('stop', 'crash'):
            if action == 'crash':
                config_path = frontend / 'conf/frontend.json'
                install = Path(json.loads(config_path.read_text())['install'])
                run([install / 'bin/pg_ctl', '-D', frontend / 'tmp/data', '-m', 'immediate', '-w', 'stop'])
            else:
                run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'stop', frontend])
            pg_started = False
            client.socket.close()
            client = None
            return None
        run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'start', frontend]);pg_started = True
        client = new_ddl_client()
        return client

    def shared_admission_runner(check):
        from iceberg_ddl_admission_fixture import serve_admission
        serve_admission(int(os.environ["LEMO_DDL_ADMISSION_FD"]), check)

    @lru_cache(maxsize=1)
    def independent_source():
        # The managed input is seeded through SQL. Only the file-based
        # checks need this independent Arrow input, once per fixture.
        import pyarrow as pa
        import pyarrow.parquet as pq
        source = root / 'source.parquet'
        pq.write_table(pa.table({'user_id': pa.array([1, 2, None], pa.int64()),
                                 'amount': pa.array([Decimal('12345678901234567890123456789012.123456'),
                                                     None, Decimal('-0.000001')], pa.decimal128(38, 6))}), source)
        return source

    def schema_case(enable_sql, *, case=None):
        nonlocal service
        from metadata_schema_cases import exercise as exercise_schema
        if case is None:
            independent_source()
        service = exercise_schema(binary, metadata, endpoint, store, root, schema, child_env, service,
                                  start, run, object_path, query, client, frontend, reads_drained,
                                  new_ddl_client, faults, restart_ddl_frontend, enable_sql, case=case,
                                  admission_runner=shared_admission_runner if os.environ.get("LEMO_DDL_ADMISSION_FD") else None)

    try:
        if not overlap_startup:
            configure_hdfs_oracle(fixture.path)
        if tpcds_nightly:
            from tpcds_managed_nightly import execute_nightly, execute_pruning_suite, prepare_nightly, prepare_pruning_suite
            if pruning_suite:
                experiment = prepare_pruning_suite(ROOT, root, pruning_suite)
                if experiment['previous']:
                    store = experiment['previous'] / 'store'
            else:
                experiment = prepare_nightly(ROOT, root)
            faults['tpcds_reads'] = []
        elif tpcds_partition:
            from tpcds_managed_partition import TABLES, prepare, compare, prepare_compaction, compact_and_compare
            if compact_source:
                previous = Path(compact_source).resolve()
                assert previous.parent == ROOT / 'runs' and previous.name.startswith('pg-iceberg-')
                experiment = prepare_compaction(previous)
                store = previous / 'store'
            else:
                experiment = prepare(root)
            faults['tpcds_reads'] = []
        if store.parent == root:
            if fixture:
                wrong = dict(child_env, LEMO_STORAGE_HDFS_AUTHORITY='wrong-authority')
                result = subprocess.run([metadata, 'init', store], env=wrong, capture_output=True, timeout=20)
                assert result.returncode != 0 and not (store / 'data/catalog.db').exists()
            subprocess.run([metadata, 'init', store], env=child_env, check=True, timeout=30)
        store = store / 'data'
        timings.switch('metadata_start')
        service, endpoint = start([metadata, '127.0.0.1:0', store], 'metadata', child_env)
        timings.switch('data_preparation')
        schema = root / 'schema.txt'
        schema.write_text('2 11 "user_id" 0 0 0 1 29 "amount" 1 38 6 1\n')
        if not bind_input_only:
            if not compact_source and (not benchmark_source or benchmark_prepare) and (not pruning_suite or not experiment['previous']):
                run([binary, 'metadata-create', endpoint, 'local.default.orders', 'create-orders', schema])
            first = location()
        bag = Counter([(1, Decimal('12345678901234567890123456789012.123456')),
                       (2, None), (None, Decimal('-0.000001'))])

        if native_unpartitioned_crash:
            run([binary, 'metadata-create', endpoint, 'local.default.native_crash', 'create-native-crash', schema])
            child_env['LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND'] = 'native'
        elif small_case and (not rewrite_case or partition_rewrite):
            from test_iceberg_partition_overwrite_hdfs import create_partitioned_table
            with channel(endpoint) as peer:
                create_partitioned_table(peer, dict(catalog='local', ns='default', name='native_crash'),
                                         create_namespace=False, columns=[
                    dict(id=1, name='user_id', type={}, nullable=True),
                    dict(id=2, name='amount', type=dict(kind=1, precision=38, scale=6), nullable=True),
                ])
        inode_bound, release_bind = Event(), Event()
        interrupted = []
        overwrite_gate = None
        overwrite_commit = None
        rewrite_receipt = None
        rewrite_gate = None
        auto_entered, auto_release = Event(), Event()
        missing_namespace_seen = Event()
        resume_published, resume_release = Event(), Event()
        auto_commit = None
        begin_entered, begin_release = Event(), Event()
        held_begin = None
        worker_proof_write = None

        input_initializing = True

        def handle(request, context, connection):
            nonlocal overwrite_commit, rewrite_receipt, auto_commit, held_begin, worker_proof_write
            if (request.service == 'Metadata' and request.method == 'ProjectFrontend'
                    and request.message.projection.action == request.message.projection.PUBLISH and faults.get('publish_gate')):
                assert faults['publish_gate'][1].wait(5), 'test did not release publication'
            if (request.service == 'Metadata' and request.method in ('ClaimResultJournal', 'ListResultJournal')
                    and 'restore_pages' in faults):
                # Route both generations through the real Catalog with single-name pages.
                request.message.page_size = 1
                reply = forward(connection, request)
                if request.method == 'ListResultJournal' and faults.pop('repeat_cursor', False):
                    reply.names[0] = request.message.start_after
                faults['restore_pages'].append((reply.owner.role, reply.owner.address, list(reply.names)))
                return reply
            if request.service == 'Metadata' and request.method == 'LoadResultJournal' and faults.get('hold_restore'):
                entered, released = faults['hold_restore']
                entered.set()
                assert released.wait(10), 'result restore gate timed out'
            if (request.service == 'Metadata' and request.method == 'ProjectFrontend'
                    and request.message.projection.action == request.message.projection.STAGE and faults.get('stage_offline')):
                context.abort(grpc.StatusCode.UNAVAILABLE, 'Catalog unavailable before PG commit')
            # Bootstrap and immutable fixture reads use the real service without
            # consuming faults aimed at the table under test.
            table = getattr(request.message, 'table', None)
            # A slow bootstrap can overlap the selector's first namespace sweep.
            discovery = ((local_auto_rewrite or local_rewrite_recovery)
                         and request.service == 'Metadata' and request.method == 'ListTables')
            if input_initializing and not discovery:
                return forward(connection, request, timeout=30)
            if table is not None and (table.ns == 'fixture' or
                                      (local_auto_rewrite and table.ns == 'dates' and table.name == 'input')):
                return forward(connection, request, timeout=30)
            if (overwrite_gate and request.service == 'Metadata' and request.method == 'CommitWrite'
                    and (request.message.HasField('partition_set_overwrite') or request.message.HasField('partition_values_overwrite') or request.message.HasField('cow_delete'))):
                entered, release = overwrite_gate
                entered.set()
                assert release.wait(20), 'overwrite commit gate timed out'
            if (rewrite_gate and request.service == 'Metadata' and request.method == 'CommitWrite'
                    and request.message.operation == rewrite_gate[0]):
                _, entered, release = rewrite_gate
                entered.set()
                assert release.wait(30), 'rewrite commit gate timed out'
            if (overwrite_case and request.service == 'Metadata' and request.method == 'CommitWrite'
                    and (request.message.HasField('partition_set_overwrite') or request.message.HasField('partition_values_overwrite'))):
                overwrite_commit = request.message

            if (auto_rewrite_case and not auto_rewrite_unsealed and not auto_begin_recovery and not worker_restart_proof and request.service == 'Metadata' and request.method == 'CommitWrite'
                    and request.message.operation.startswith('auto-rewrite-') and auto_commit is None):
                auto_commit = request.message
                auto_entered.set()
                assert auto_release.wait(40), 'automatic rewrite commit gate timed out'

            if (auto_begin_recovery and held_begin is None and request.service == 'Metadata'
                    and ((auto_before_handoff and request.method == 'BeginReadTransaction'
                          and request.message.table.name == 'native_crash')
                         or (auto_before_begin and request.method == 'BeginWrite'
                             and request.message.operation.startswith('auto-rewrite-')))):
                held_begin = request
                begin_entered.set()
                assert begin_release.wait(60), 'automatic rewrite Begin recovery gate timed out'

            if (worker_restart_proof and request.service == 'Metadata' and request.method == 'BeginWrite'
                    and request.message.operation.startswith('auto-rewrite-') and worker_proof_write is None):
                worker_proof_write = request.message

            read_end = request.service == 'Metadata' and request.method in ('CommitReadTransaction', 'AbortReadTransaction', 'CancelReadAcquisition')
            if read_end and faults['block_read_end']:
                faults['read_end_blocked'] = True
                context.abort(grpc.StatusCode.UNAVAILABLE, 'read end blocked before TM')
            if request.service == 'Metadata' and request.method == faults['fail']:
                if request.method == 'CommitWrite':
                    faults['held_write'] = request.message
                if request.method != 'CommitWrite':
                    faults['fail'] = None
                context.abort(grpc.StatusCode.UNAVAILABLE, 'request did not reach Iceberg TM')
            if request.service == 'Metadata' and request.method == 'SchemaControl' and request.message.action == 'recover' and faults['ddl_block_recover']:
                context.abort(grpc.StatusCode.UNAVAILABLE, 'DDL recovery held for mapping replacement')
            if request.service == 'Metadata' and request.method == 'SchemaControl' and request.message.action == 'ack' and faults['ddl_block_ack']:
                context.abort(grpc.StatusCode.UNAVAILABLE, 'DDL local application acknowledgement held')
            is_ddl = request.service == 'Metadata' and request.method == 'SchemaControl' and request.message.action == 'commit'
            if is_ddl and faults.get('ddl_before_forward'):
                action = faults.pop('ddl_before_forward')
                faults['ddl_before_forward'] = None
                action()
            if is_ddl and faults['ddl_before']:
                action = faults['ddl_before']; faults['ddl_before'] = None; action()
                context.abort(grpc.StatusCode.UNAVAILABLE, 'DDL stopped before metadata publication')
            is_commit = request.service == 'Metadata' and request.method == 'CommitWrite'
            operation = request.message.operation if is_commit else ''
            replay = is_commit and operation in acknowledged_commits
            started = time.monotonic()
            started_ns = time.monotonic_ns()
            request_begin = len(fixture.requests) if fixture else 0
            legacy_read = (master_scan and request.service == 'Metadata'
                           and request.method == 'BeginReadTransaction' and request.message.snapshot_only
                           and faults.pop('legacy_master_read', False))
            if legacy_read:
                request.message.ClearField('snapshot_only')
            try:
                reply = forward(connection, request, timeout=30)
            except grpc.RpcError as error:
                if (request.service == 'Metadata' and request.method == 'ProjectFrontend'
                        and 'PG projection not published' in error.details() and faults.get('publish_gate')):
                    faults['publish_gate'][0].set()
                if (local_rewrite_recovery and discovery and request.message.catalog == 'local'
                        and request.message.ns == 'missing_namespace' and error.code() == grpc.StatusCode.NOT_FOUND):
                    missing_namespace_seen.set()
                raise
            finally:
                metadata_calls.append({'service': request.service, 'method': request.method,
                                       'elapsed_seconds': time.monotonic() - started, 'started_ns': started_ns,
                                       'operation': operation, 'replay': replay,
                                       'http_request_begin': request_begin,
                                       'http_request_end': len(fixture.requests) if fixture else 0})
            if (request.service == 'Metadata' and request.method == 'ProjectFrontend'
                    and request.message.projection.action == request.message.projection.PUBLISH
                    and faults.pop('lose_projection_publish', False)):
                context.abort(grpc.StatusCode.UNAVAILABLE, 'lost PG publish receipt')
            if (request.service == 'Metadata' and request.method == 'SaveReadScope'
                    and faults.pop('lose_scope_response', False)):
                faults['unconfirmed_read'] = request.message.snapshot.sources[0].transaction_id
                context.abort(grpc.StatusCode.UNAVAILABLE, 'lost initial read scope response')
            if (auto_commit and request.service == 'Metadata' and request.method == 'ResumeRewriteOperation'
                    and request.message.operation == auto_commit.operation and reply.state == 'committed'):
                resume_published.set()
                assert resume_release.wait(40), 'automatic rewrite receipt gate timed out'
                context.abort(grpc.StatusCode.UNAVAILABLE, 'lost successful rewrite resume response')
            if (request.service == 'Metadata' and request.method == 'LookupWriteReceipt'
                    and faults.get('duplicate_preflight')):
                assert reply.state == 'unknown', reply
                faults['duplicate_preflight'].wait(timeout=15)
            if (native_crash and request.service == 'Metadata' and request.method == 'BindAttemptUploadInode'
                    and not interrupted):
                interrupted.append(request.message)
                inode_bound.set()
                assert release_bind.wait(20), 'native inode gate timed out'
            if request.service == 'Metadata' and request.method == 'AbortWrite':
                abort_requests.append((request.message.operation, request.message.SerializeToString()))
                if faults.pop('lose_abort_reply', False):
                    context.abort(grpc.StatusCode.UNAVAILABLE, 'lost successful write abort response')
            if is_ddl and faults['ddl_after']:
                action = faults['ddl_after']; faults['ddl_after'] = None; action()
                context.abort(grpc.StatusCode.UNAVAILABLE, 'DDL response lost after metadata publication')
            if (request.service == 'Metadata' and request.method == 'BeginReadTransaction'
                    and request.message.table.name == 'orders'
                    and faults.get('range_read_version_mismatch')):
                # The first acquisition can request latest. Corrupt the fixed
                # table identity while preserving the real TM cleanup identity.
                faults['range_read_version_mismatch'] = False
                reply.table_id += '-wrong-version'
            if request.service == 'Metadata' and request.method == 'BeginReadTransaction' and faults['drop_read_begin']:
                faults['drop_read_begin'] = False
                context.abort(grpc.StatusCode.UNAVAILABLE, 'lost successful read acquisition response')
            if master_scan and request.service == 'Metadata' and request.method == 'BeginReadTransaction':
                if legacy_read:
                    assert not reply.pinned_iceberg_uuid and len(reply.files) == 3
                if request.message.snapshot_only:
                    assert reply.pinned_iceberg_uuid and not reply.files
                    if benchmark_source and request.message.table.ns != 'seed':
                        if daily_source:
                            faults.setdefault('daily_reads', []).append((request.message.table.name, reply))
                        else:
                            faults.setdefault('q55_reads', []).append(reply)
                    if gate := faults.pop('hold_snapshot', None):
                        entered, release = gate
                        faults['pinned_reply'] = reply
                        entered.set()
                        assert release.wait(25), 'fixed snapshot gate timed out'
            if read_end and faults['drop_read_end']:
                faults['drop_read_end'] = False
                context.abort(grpc.StatusCode.UNAVAILABLE, 'lost successful read end response')
            if request.service == 'Metadata' and request.method == 'CommitWrite':
                assert not reply.files, 'write confirmation planned a table scan'
                acknowledged_commits.add(operation)
            if local_auto_rewrite and request.service == 'Metadata':
                if request.method == 'PreviewRewrite':
                    rewrite_checks.append(('preview', request.message.table.name, reply.base.snapshot))
                if request.method == 'FinishDataRewriteCheck':
                    rewrite_checks.append(('finished', request.message.table.name, request.message.metadata))
                if request.method == 'ListDataRewriteChecks':
                    rewrite_checks.append(('poll', request.message.ns, None))
                if request.method == 'ListTables':
                    rewrite_checks.append(('discover', request.message.ns, None))
            if request.service == 'Metadata' and request.method == 'BeginReadTransaction' and 'scan_counts' in faults:
                faults['scan_counts'].append((request.message.HasField('integer_equality'), len(reply.files)))
            if (request.service == 'Metadata' and request.method == 'BeginReadTransaction' and tpcds_partition
                    and request.message.table.ns != 'seed'):
                faults['tpcds_reads'].append({
                    'table': request.message.table.name,
                    'integer_equality': request.message.HasField('integer_equality'),
                    'paths': list(reply.files),
                    'snapshot': reply.snapshot,
                })
            if request.service == 'Metadata' and request.method == 'RegisterAttemptUploads' and 'upload_intents' in faults:
                faults['upload_intents'][request.message.root] = request.message.worker
            if is_commit and faults.get('disconnect_on_commit'):
                disconnect = faults.pop('disconnect_on_commit')
                disconnect()
            if request.service == 'Metadata' and request.method == 'CommitWrite' and faults['drop']:
                faults['drop'] = False
                faults['lost'] = True
                if request.message.rewrite_files:
                    rewrite_receipt = (request.message, reply)
                context.abort(grpc.StatusCode.UNAVAILABLE, 'lost successful Iceberg commit response')
            if (request.service == 'Metadata' and request.method == 'RecordWriteAttempt'
                    and request.message.closed and faults.pop('lose_closed_attempt', False)):
                faults['closed_loser'] = request.message
                if not faults.get('skip_loser_gate'):
                    fixture.pause_delete_path = '/' + request.message.file.path.split('/', 3)[3]
                context.abort(grpc.StatusCode.UNAVAILABLE, 'closed Attempt receipt lost before scheduler selection')
            return reply

        proxy = ProxyServer(endpoint, handle)
        proxy.start()
        coordinator_args = [binary, 'master', '127.0.0.1:0', root / 'master',
                            '--master-metadata-endpoint', proxy.endpoint,
                            '--master-frontend-role', getpass.getuser(), '--master-frontend-role', 'ddl_owner']
        # The selector polls one catalog namespace per turn. Local layout
        # checks use only dates, including their single-file input.
        if local_rewrite_recovery:
            # The recovery target is discovered through auto=local.default.
            # Uncreated tables from other cases would consume selector retries.
            coordinator_args += ['--master-internal-table', 'orders=local.default.orders']
        elif not bind_input_only:
            for name in ('orders', 'gc_orders', 'cancel_orders', 'concurrent_orders', 'schema_orders'):
                coordinator_args += ['--master-internal-table', f'{name}=local.default.{name}']
        use_default_auto_budget = (auto_rewrite_case and not
                                   (worker_restart_proof or auto_begin_recovery or auto_rewrite_unsealed))
        if use_default_auto_budget:
            coordinator_args += ['--master-managed-namespace', 'aaa_missing=local.missing_namespace',
                                 '--master-managed-namespace', 'auto=local.default']
        elif small_case and (not rewrite_case or partition_rewrite):
            coordinator_args += ['--master-internal-table', 'native_crash=local.default.native_crash']
        if auto_rewrite_case:
            coordinator_args += ['--master-auto-rewrite-interval-ms', '1000', '--master-auto-rewrite-min-files', '3']
            if not use_default_auto_budget:
                rewrite_source = 'native_crash,1' if worker_restart_proof else 'native_crash'
                coordinator_args += ['--master-auto-rewrite-target', f'{rewrite_source},{getpass.getuser()}',
                                     '--master-auto-rewrite-resource-percent', '100']
        if not local_auto_rewrite:
            run([binary, 'metadata-namespace', endpoint, 'create', 'local', 'fixture', 'fixture-namespace'])
            coordinator_args += ['--master-managed-namespace', 'fixture=local.fixture']
        if worker_restart_proof:
            coordinator_args += ['--master-worker-lease-ms', '2000']
        if overwrite_case:
            coordinator_args += ['--master-frontend-role', 'overwrite_insert_only']
        if not hdfs_cases and not sql_only:
            coordinator_args += ['--master-frontend-role', 'basic_cow_writer']
        if full_ddl_setup or independent_create:
            run([binary, 'metadata-namespace', endpoint, 'create', 'local', 'sql_created', 'sql-created-namespace'])
            coordinator_args += ['--master-managed-namespace', 'created=local.sql_created']
        if full_ddl_setup:
            run([binary, 'metadata-namespace', endpoint, 'create', 'local', 'sql_created_peer',
                 'sql-created-peer-namespace'])
            coordinator_args += ['--master-managed-namespace', 'created_peer=local.sql_created_peer']
        import_sources={}
        if tpcds_partition:
            if not compact_source and (not pruning_suite or not experiment['previous']):
                run([binary, 'metadata-namespace', endpoint, 'create', 'local', 'tpcds', 'tpcds-namespace'])
            coordinator_args += ['--master-managed-namespace', 'bench=local.tpcds']
            import_sources.update(experiment['sources'])
        if tpcds_nightly:
            coordinator_args += ['--query-aqe-enabled', 'on', '--task-execution-timeout-ms', '300000', '--task-admission-timeout-ms', '300000']
        if pruning_suite:
            coordinator_args += ['--query-iceberg-partition-pruning-enabled', experiment['mode']]
        master_scan_contract = master_scan and not tpcds_nightly and not benchmark_source
        if (full_ddl_setup or identity_only or master_scan_contract or typed_overwrite_case
                or typed_rewrite_case or local_auto_rewrite):
            run([binary, 'metadata-namespace', endpoint, 'create', 'local', 'dates', 'date-partition-namespace'])
            coordinator_args += ['--master-managed-namespace', 'dates=local.dates']
        if local_auto_rewrite:
            coordinator_args += ['--master-auto-rewrite-interval-ms', '1000', '--master-auto-rewrite-min-files', '3',
                                 '--master-auto-rewrite-resource-percent', '100']
            if embedded_auto_rewrite:
                coordinator_args += ['--master-auto-rewrite-mode', 'embedded']
        elif typed_rewrite_case:
            coordinator_args += ['--master-auto-rewrite-enabled', 'off']
        if timestamptz_hash_join_only:
            # Verify native hash bucket routing before adaptive reducer coalescing.
            coordinator_args += ['--query-aqe-rule', 'coalesce=off']
        # Automatic broadcast can make the small self-join a single partition,
        # bypassing the distributed sort preparation these cases exercise.
        range_read = (shared_reads and shared_family == 'basic:range') or read_write_case in (
            *RANGE_READ_CASES, 'read_range_close_journal_restart')
        # Master scan comparisons also isolate static pruning from broadcast pruning.
        if range_read or master_scan_contract:
            coordinator_args += ['--query-join-strategy', 'shuffle']
        if master_scan_contract:
            if not real_hdfs:
                # Keep the matching row and grow only the two eliminated partitions.
                probe_schema = root / 'probe-schema.txt'
                probe_schema.write_text('2 1 "part_key" 0 0 0 1 2 "v" 0 0 0 1\n')
                run([binary, 'metadata-create', endpoint, 'local.fixture.dpp_probe',
                     'create-dpp-probe', probe_schema])
                coordinator_args += ['--master-internal-table', 'dpp_probe=local.fixture.dpp_probe']
        if master_scan:
            coordinator_args += ['--query-iceberg-scan-planner', 'master', '--master-extension-directory', master_scan]
            if not benchmark_source and not tpcds_nightly:
                coordinator_args += ['--master-managed-namespace', 'prune=local.default']
        if benchmark_source:
            from metadata_master_scan_cases import DAILY_QUERIES, prepare_daily, prepare_q55_daily
            daily_case = DAILY_QUERIES[os.environ.get('LEMO_MASTER_SCAN_DAILY_QUERY', 'q56')] if daily_source else None
            dimensions = daily_case.dimensions if daily_case else ('date_dim', 'item')
            if benchmark_prepare:
                run([binary, 'metadata-namespace', endpoint, 'create', 'local', 'tpcds', 'tpcds-namespace'])
                if daily_source:
                    sources = prepare_daily(ROOT, root, benchmark_dataset, daily_case)
                else:
                    prepare_q55_daily(ROOT, root, benchmark_dataset)
                    sources = {'q55_sales': root / 'q55-sales.parquet'}
                import_sources.update({name:[path] for name,path in sources.items()})
            coordinator_args += ['--query-iceberg-partition-pruning-enabled', os.environ['LEMO_ICEBERG_PRUNING_BENCHMARK']]
            coordinator_args += ['--master-managed-namespace', 'bench=local.tpcds', '--query-aqe-enabled', 'on',
                                 '--task-execution-timeout-ms', '300000', '--task-admission-timeout-ms', '300000']
            for dimension in dimensions:
                import_sources[dimension]=sorted((benchmark_dataset / dimension).glob('*.parquet'))
        reuse_seed=bool(compact_source or (benchmark_source and not benchmark_prepare) or
                        (pruning_suite and experiment['previous']))
        if import_sources:
            if not reuse_seed:
                run([binary,'metadata-namespace',endpoint,'create','local','seed','seed-namespace'])
            for name in import_sources:
                coordinator_args += ['--master-internal-table',name+'=local.seed.'+name]
        coordinator_env = dict(child_env, LEMO_QUERY_TRACE_ENABLED='1') if master_scan else child_env
        timings.switch('master_start')
        master, master_ep = start(coordinator_args, 'coordinator', coordinator_env)
        timings.switch('worker_start_frontend_init_oracle' if overlap_startup else 'worker_start')
        workers, worker_endpoints = [], []
        worker_env = dict(child_env, LEMO_WORKER_SLOTS='10' if use_default_auto_budget else '1',
                          LEMO_STORAGE_HDFS_USER='worker-reader')
        if native_crash:
            worker_env.update(LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND='native',
                              LEMO_STORAGE_HDFS_RPC_ENDPOINT=f'{fixture.host}:{fixture.ports[0]}')
        if tpcds_partition:
            worker_env.update(LEMO_WORKER_ENGINE_THREADS='2', LEMO_WORKER_ENGINE_MEMORY_BYTES=str(1024**3))
        if tpcds_nightly or benchmark_source:
            worker_env['LEMO_WORKER_ENGINE_THREADS'] = '2'
            worker_env.update(LEMO_WORKER_SLOTS='2', LEMO_WORKER_ENGINE_MEMORY_BYTES=str(3 * 1024**3))
        if benchmark_source or pruning_suite or master_scan_contract:
            worker_env['LEMO_QUERY_TRACE_ENABLED'] = '1'

        def start_workers():
            for n in range(1 if small_case or (tpcds_partition and not tpcds_nightly) else 2):
                worker, worker_endpoint = start(
                    [binary, 'worker', master_ep, '127.0.0.1:0', root / f'worker-{n}'], 'worker', worker_env)
                workers.append(worker)
                worker_endpoints.append(worker_endpoint)
            if import_sources and not reuse_seed:
                from managed_table_fixture import initialize_parquet_table, parquet_columns
                for name, paths in import_sources.items():
                    initialize_parquet_table(
                        binary, endpoint, master_ep, getpass.getuser(), name,
                        'local.seed.' + name, 'seed-' + name, paths, parquet_columns(paths[0]), root,
                        partitions=max(1, len(paths)), timeout=1800)

        def initialize_frontend():
            password = root / 'password'
            password.write_text('iceberg-test\n')
            password.chmod(0o600)
            init = [sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'init', frontend,
                    '--frontend-pg-dependency-directory', deps, '--frontend-pg-module-path', module,
                    '--frontend-pg-master-endpoint', master_ep, '--frontend-pg-port', '55442',
                    '--frontend-pg-socket-directory', sockets, '--frontend-pg-listen-address', '',
                    '--frontend-pg-password-file', password, '--frontend-pg-local-auth-method', 'trust']
            run(init)

        if overlap_startup:
            # init provisions only the private PG directory. Keep worker
            # registration on the main thread and join init before PG start
            # or cleanup, even if a worker or the oracle import fails.
            with ThreadPoolExecutor(max_workers=1) as executor:
                initialized = executor.submit(initialize_frontend)
                start_workers()
                from pyiceberg.table import StaticTable
                configure_hdfs_oracle(fixture.path)
                initialized.result()
        else:
            start_workers()
            timings.switch('frontend_init')
            initialize_frontend()
        timings.switch('frontend_start_bootstrap')
        run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'start', frontend])
        pg_started = True
        timings.switch('source_binding')
        from test_pg_resident import bind_test_source
        client = new_ddl_client()
        input_schema = 'dates' if local_auto_rewrite else 'fixture'
        query(f'CREATE SCHEMA {input_schema}')
        query(f'CREATE TABLE {input_schema}.input (user_id BIGINT, amount NUMERIC(38,6))')
        first_row = 'SELECT 1::BIGINT,12345678901234567890123456789012.123456::NUMERIC(38,6)'
        remaining_rows = ('SELECT 2::BIGINT,NULL::NUMERIC(38,6) '
                          'UNION ALL SELECT NULL::BIGINT,(-0.000001)::NUMERIC(38,6)')
        if sql_only:
            query('INSERT INTO fixture.input SELECT 0::BIGINT,NULL::NUMERIC(38,6) WHERE FALSE')
            assert query('SELECT count(*) FROM fixture.input') == [['0']]
            query('INSERT INTO fixture.input ' + first_row)
            query('INSERT INTO fixture.input ' + remaining_rows)
        else:
            # Preserve the original single input file for scan/pruning
            # scenarios; empty and incremental seed writes belong to DDL.
            query('SET lemo.query_partitions=1')
            try:
                query(f'INSERT INTO {input_schema}.input SELECT '
                      'CASE WHEN i = 3 THEN NULL ELSE i END::BIGINT,'
                      'CASE i WHEN 1 THEN 12345678901234567890123456789012.123456::NUMERIC(38,6) '
                      'WHEN 3 THEN (-0.000001)::NUMERIC(38,6) END::NUMERIC(38,6) '
                      'FROM generate_series(1::BIGINT,3::BIGINT) AS seed(i)')
            finally:
                query('RESET lemo.query_partitions')
        initialized_rows = Counter((None if key is None else int(key),
                                    None if value is None else Decimal(value))
                                   for key, value in query(f'SELECT user_id,amount FROM {input_schema}.input'))
        assert initialized_rows == bag, (initialized_rows, bag)
        if not sql_only:
            input_head = location('input', input_schema)
            assert len(list(StaticTable.from_metadata(input_head).scan().plan_files())) == 1
        if master_scan_contract and not real_hdfs:
            bind_test_source(sockets / '.s.PGSQL.55442', 'dpp_probe',
                             'managed:fixture:dpp_probe', schema='fixture',
                             retry_metadata_busy=True, timeout=45)
            probe_rows = [(-1, 1)] * 128 + [(2, 2)] + [(None, None)] * 128
            query('SET lemo.query_partitions=1')
            try:
                query('INSERT INTO fixture.dpp_probe SELECT '
                      'CASE WHEN i <= 128 THEN -1 WHEN i = 129 THEN 2 END::BIGINT,'
                      'CASE WHEN i <= 128 THEN 1 WHEN i = 129 THEN 2 END::BIGINT '
                      'FROM generate_series(1::BIGINT,257::BIGINT) AS seed(i)')
            finally:
                query('RESET lemo.query_partitions')
            actual_probe = Counter(tuple(None if value is None else int(value) for value in row)
                                   for row in query('SELECT part_key,v FROM fixture.dpp_probe'))
            assert actual_probe == Counter(probe_rows), (actual_probe, Counter(probe_rows))
        input_initializing = False
        if bind_input_only:
            source_names = ['input']
        elif overwrite_case:
            source_names = ['input', 'native_crash', 'orders']
        elif native_crash or partition_rewrite or auto_rewrite_case:
            source_names = ['input', 'native_crash']
        else:
            source_names = ['orders', 'input']
        for name in source_names:
            bound_source = (f'managed:{input_schema}:input' if name == 'input' else
                            'managed:auto:native_crash' if use_default_auto_budget and name == 'native_crash' else name)
            bind_test_source(sockets / '.s.PGSQL.55442', name, bound_source,
                             retry_metadata_busy=True, timeout=45)
        if client is None:
            client = new_ddl_client()
        timings.switch('scenario_execution')
        if shared_reads and shared_family not in ('cow', 'basic:seeded', 'basic:range', 'ddl:all'):
            run_shared_reads()
            return
        if shared_rejections:
            def check_shared_health():
                assert all(process.poll() is None for process in children), 'Shared service exited'
                assert not any(faults.get(name) for name in ('drop', 'lost', 'fail', 'drop_read_begin',
                    'drop_read_end', 'block_read_end', 'read_end_blocked', 'ddl_before', 'ddl_after',
                    'ddl_block_ack', 'ddl_block_recover')), 'Fault injection remains active'
            timings.switch('shared_environment')
            if shared_family == 'add-column':
                from metadata_schema_cases import prepare_add_column_environment, check_add_column_admission
                from iceberg_shared_cases import SHARED_ADD_COLUMN_ADMISSION
                head = prepare_add_column_environment(binary, endpoint, store, root, schema, run, query, frontend, reads_drained)
                query('ALTER TABLE IF EXISTS business.schema_orders ADD COLUMN extra bigint NULL')
                def execute_admission(case, case_query, peer):
                    check_add_column_admission(case, store, case_query, peer, head)
                rejection_session(root, store, new_ddl_client, reads_drained, check_shared_health,
                                  execute_case=execute_admission, allowed_cases=SHARED_ADD_COLUMN_ADMISSION,
                                  create_schema=False)
            else:
                rejection_session(root, store, new_ddl_client, reads_drained, check_shared_health)
            return
        if sql_only and not schema_recovery_only and not (shared_reads and shared_family == 'ddl:all') and (ddl_case is None or ddl_case in IDENTITY_DDL_CASES):
            from metadata_partition_sql_cases import (exercise_boolean_decimal, exercise_date, exercise_day, exercise_integer,
                                                      exercise_interleaved_append, exercise_temporal_binary_float,
                                                      exercise_text, exercise_time_uuid_smallint)
            if ddl_case and ddl_case != 'identity_date':
                query('CREATE SCHEMA dates')
            if ddl_case in (None, 'identity_date'):
                exercise_date(query, location)
                assert query("SELECT v FROM dates.events WHERE biz_date = DATE '1970-01-02'") == [['2']]
                print('PASS DATE identity partition append and read', flush=True)
            if ddl_case in (None, 'identity_interleaved_append'):
                exercise_interleaved_append(query, location)
                print('PASS interleaved identity append produces one file per key', flush=True)
            if ddl_case in (None, 'identity_integer'):
                exercise_integer(query, location)
                assert query('SELECT v FROM dates.integers WHERE part_key = 2147483647') == [['2']]
                print('PASS INTEGER identity partition append and read', flush=True)
            if ddl_case in (None, 'identity_text'):
                exercise_text(query, location)
                assert query("SELECT v FROM dates.strings WHERE part_key = ''") == [['1']]
                print('PASS TEXT identity partition append and read', flush=True)
            if ddl_case in (None, 'identity_boolean_decimal'):
                exercise_boolean_decimal(query, location)
                print('PASS BOOLEAN and DECIMAL identity partition append and read', flush=True)
            if ddl_case in (None, 'identity_temporal_binary_float'):
                exercise_temporal_binary_float(query, location)
                print('PASS timestamp, binary and floating-point identity partition append and read', flush=True)
            if ddl_case in (None, 'identity_time_uuid_smallint'):
                exercise_time_uuid_smallint(query, location, client)
                print('PASS TIME, UUID and SMALLINT mapped to Iceberg int', flush=True)
            if ddl_case:
                (root / 'result.json').write_text(json.dumps({
                    'status': 'passed', 'case': ddl_case, 'sql_ddl': True, 'real_hadoop': real_hdfs,
                }, indent=2) + '\n')
                return
        if uuid_hash_join_only:
            from metadata_master_scan_cases import exercise_uuid_partition_hash_join
            from metadata_partition_sql_cases import exercise_time_uuid_smallint
            query('CREATE SCHEMA dates')
            exercise_time_uuid_smallint(query, location, client)
            query('SET lemo.query_partitions=3')
            evidence = exercise_uuid_partition_hash_join(root, query, master_ep)
            (root / 'uuid-partition-hash-join.json').write_text(json.dumps(evidence, indent=2) + '\n')
            return
        if timestamptz_hash_join_only:
            from metadata_master_scan_cases import exercise_timestamptz_partition_hash_join
            query('CREATE SCHEMA dates')
            evidence = exercise_timestamptz_partition_hash_join(root, query, location, master_ep)
            (root / 'timestamptz-partition-hash-join.json').write_text(json.dumps(evidence, indent=2) + '\n')
            return
        if partition_key_operations:
            from metadata_master_scan_cases import exercise_partition_key_operations
            exercise_partition_key_operations(root, query, location, client, case=partition_operation_case)
            return
        if master_scan and not tpcds_nightly:
            from metadata_master_scan_cases import (exercise, independent_partition_case, join_partition_cases,
                                                     load_daily, q55, q55_daily, run_daily)
            if daily_source:
                def bind(name, schema_name, source_name):
                    run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                         '--frontend-pg-binding-schema', schema_name, '--frontend-pg-binding-relation', name, '--frontend-pg-binding-source', source_name])
                for dimension in dimensions:
                    bind(dimension, 'business', dimension)
                if benchmark_prepare:
                    for name in sources:
                        bind(name, 'business', name)
                    load_daily(ROOT, root, daily_case, query, reads_drained, location)
                else:
                    for name in daily_case.facts:
                        bind(name, 'bench', f'managed:bench:{name}')
                run_daily(root, benchmark_source, benchmark_dataset, daily_case, client, query, reads_drained, location, faults)
            elif benchmark_source:
                if benchmark_prepare:
                    from metadata_master_scan_cases import load_q55_daily
                    run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                         '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'q55_sales', '--frontend-pg-binding-source', 'q55_sales'])
                    load_q55_daily(ROOT, root, query, reads_drained, location)
                bindings = [('date_dim', 'business', 'date_dim'), ('item', 'business', 'item')]
                if not benchmark_prepare:
                    bindings.append(('store_sales', 'bench', 'managed:bench:store_sales'))
                for name, schema_name, source_name in bindings:
                    run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                         '--frontend-pg-binding-schema', schema_name, '--frontend-pg-binding-relation', name, '--frontend-pg-binding-source', source_name])
                if (benchmark_source / 'q55-daily-fixture.json').is_file():
                    q55_daily(root, benchmark_source, benchmark_dataset, client, query, reads_drained, location, faults)
                else:
                    q55(root, benchmark_source, benchmark_dataset, client, query, reads_drained, location, faults)
            else:
                from metadata_master_scan_cases import partition_cases, seed_partition_cases, typed_partition_cases

                if scan_case in (None, 'legacy_master_read_fallback', 'pinned_snapshot_and_expiration'):
                    exercise(root, endpoint, new_ddl_client, query, reads_drained, location, object_path, faults,
                             case=scan_case)
                if scan_case == 'static_partition_pruning':
                    partition_cases(root, query)
                elif scan_case and scan_case.startswith('static_pruning_'):
                    partition_cases(root, query, case=scan_case)
                if scan_case in (None, 'typed_partition_pruning') or scan_case.startswith('typed_pruning_'):
                    from metadata_partition_sql_cases import (
                        exercise_boolean_decimal, exercise_date, exercise_day, exercise_integer,
                        exercise_temporal_binary_float, exercise_text, exercise_time_uuid_smallint,
                    )
                    typed_case = scan_case if scan_case and scan_case.startswith('typed_pruning_') else None
                    from iceberg_read_cases import prepare_typed_pruning
                    prepare_typed_pruning(query, location, client, case=typed_case)
                    typed_partition_cases(next(root.glob('coordinator-*.log')), query, case=typed_case)
                if scan_case in (None, 'multi_field_partitions') or scan_case.startswith('multi_partition_'):
                    from metadata_partition_sql_cases import exercise_multi_partition

                    if scan_case:
                        query('CREATE SCHEMA dates')
                    exercise_multi_partition(
                        query, location, next(root.glob('coordinator-*.log')), client,
                        case=scan_case if scan_case and scan_case.startswith('multi_partition_') else None,
                    )
                join_case = scan_case if scan_case and scan_case.startswith('join_pruning_') else None
                if scan_case and not join_case and scan_case not in ('independent_dynamic_pruning', 'independent_pruning_cost', 'join_partition_pruning'):
                    if real_hdfs and not webhdfs_read:
                        assert not any(q.get('user.name') == ['metadata-user'] for _, _, q in fixture.requests)
                    return
                if scan_case:
                    seed_partition_cases(query)
                if scan_case not in ('independent_dynamic_pruning', 'independent_pruning_cost'):
                    query('CREATE TABLE prune.keys (k BIGINT)')
                    query('INSERT INTO prune.keys SELECT user_id FROM business.input')
                events_metadata = location('events')
                coordinator_log = next(root.glob('coordinator-*.log'))
                coordinator_args[2] = master_ep

                def restart_scan_master(label, options):
                    nonlocal client, master, workers
                    # This is a normal on/off comparison, not a crash test.
                    # Finish managed source reads before retiring their Workers.
                    reads_drained()
                    client.close()
                    client = None
                    for worker in workers:
                        worker.terminate()
                        worker.wait(timeout=10)
                    master.terminate()
                    master.wait(timeout=10)
                    master, _ = start(coordinator_args + options, 'coordinator', coordinator_env)
                    log = Path(logs[-1].name)
                    workers = [start([binary, 'worker', master_ep, '127.0.0.1:0',
                                      root / f'worker-{label}-{n}'], 'worker', worker_env)[0]
                               for n in range(len(workers))]
                    deadline = time.monotonic() + 20
                    while True:
                        members = run([binary, 'cluster-members', master_ep]).splitlines()[1:]
                        if len(members) == len(workers) and all(shlex.split(row)[4] == 'alive' for row in members):
                            break
                        assert time.monotonic() < deadline, members
                        time.sleep(.02)
                    client = new_ddl_client()
                    assert location('events') == events_metadata
                    return log

                if scan_case == 'independent_pruning_cost':
                    from metadata_master_scan_cases import independent_pruning_cost
                    independent_pruning_cost(root, query, location, reads_drained, restart_scan_master)
                    return
                if not real_hdfs and scan_case in (None, 'independent_dynamic_pruning'):
                    run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                         '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'dpp_probe', '--frontend-pg-binding-source', 'dpp_probe'])
                    query("CREATE TABLE prune.dpp_events (part_key BIGINT, v BIGINT) WITH (lemo_partition_by = 'part_key')")
                    query('INSERT INTO prune.dpp_events SELECT part_key, v FROM business.dpp_probe')
                    dpp_metadata = location('dpp_events')
                    query('CREATE TABLE prune.dpp_keys (k BIGINT, keep BIGINT)')
                    query('INSERT INTO prune.dpp_keys SELECT user_id, '
                          'CASE WHEN user_id = 2 THEN 1::bigint ELSE 0::bigint END FROM business.input')
                    results = {}
                    # Keep both input snapshots fixed across all four static/Join combinations
                    # and change only reuseBroadcastOnly in the last comparison.
                    keys_metadata = location('dpp_keys')
                    for label, static, join, reuse_only, expect_job in (
                            ('both-off', 'off', 'off', 'off', False),
                            ('static-off', 'off', 'on', 'off', False),
                            ('off', 'on', 'off', 'off', False),
                            ('on', 'on', 'on', 'off', True),
                            ('broadcast-only', 'on', 'on', 'on', False)):
                        coordinator_log = restart_scan_master('independent-dpp-' + label,
                            ['--query-aqe-enabled', 'on', '--query-exchange-reuse-enabled', 'off',
                             '--query-auto-broadcast-enabled', 'off', '--query-dpp-reuse-broadcast-only', reuse_only,
                             '--query-iceberg-partition-pruning-enabled', static,
                             '--query-iceberg-join-partition-pruning-enabled', join])
                        assert location('dpp_events') == dpp_metadata and location('dpp_keys') == keys_metadata
                        results[label] = independent_partition_case(
                            root, coordinator_log, query, reads_drained, dpp_metadata, expect_job,
                            static=static, join=join, reuse_only=reuse_only)
                    (root / 'independent-dpp-result.json').write_text(json.dumps({
                        'metadata': dpp_metadata, 'keys_metadata': keys_metadata, **results,
                    }, indent=2) + '\n')
                    if scan_case == 'independent_dynamic_pruning':
                        return
                    coordinator_log = restart_scan_master('pruning-on', [])

                join_partition_cases(root, coordinator_log, query, reads_drained, events_metadata, enabled=True, case=join_case)
                coordinator_log = restart_scan_master('pruning-off', ['--query-iceberg-join-partition-pruning-enabled', 'off'])
                join_partition_cases(root, coordinator_log, query, reads_drained, events_metadata, enabled=False, case=join_case)
                if real_hdfs and not webhdfs_read:
                    assert not any(q.get('user.name') == ['metadata-user'] for _, _, q in fixture.requests), (
                        'native TM issued WebHDFS requests')
            return
        if tpcds_nightly:
            client.socket.settimeout(360)
            if pruning_suite:
                execute_pruning_suite(root, experiment, client, query, reads_drained, faults['tpcds_reads'], location)
            else:
                execute_nightly(root, experiment, client, query, reads_drained, faults['tpcds_reads'], location)
            return
        if tpcds_partition:
            client.socket.settimeout(180)
            for name in experiment['sources']:
                run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                     '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', name, '--frontend-pg-binding-source', name])
            if compact_source:
                for name in TABLES:
                    run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                         '--frontend-pg-binding-schema', 'bench', '--frontend-pg-binding-relation', name, '--frontend-pg-binding-source', 'managed:bench:' + name])
                compact_and_compare(root, experiment, query, reads_drained, faults['tpcds_reads'],
                                    location, run, binary, master_ep, getpass.getuser())
            else:
                compare(root, experiment, query, reads_drained, faults['tpcds_reads'], location)
            return
        if auto_rewrite_case:
            from test_iceberg_partition_overwrite_hdfs import rpc as tm
            worker, = workers
            worker_endpoint, = worker_endpoints
            table = dict(catalog='local', ns='default', name='native_crash')
            insert = 'INSERT INTO business.native_crash SELECT user_id,amount FROM business.input WHERE '
            other_partition_insert = insert + 'user_id = 2'
            insert += 'user_id IS NULL' if use_default_auto_budget else 'user_id = 1'
            journal = store / 'read-scopes' / hashlib.sha256(master_ep.encode()).hexdigest() / 'auto-rewrite.pending'

            def pending_operation():
                from grpc_transport import message_class, method_descriptor
                cls = message_class(method_descriptor('Metadata', 'LoadPendingRewrite').output_type)
                return cls.FromString(journal.read_bytes().split(b'\n', 2)[2]).operation

            def current():
                return location('native_crash')

            def files_at(uri):
                return {task.file.file_path for task in StaticTable.from_metadata(uri).scan().plan_files()}

            def rows_at(uri):
                return Counter((row['user_id'], row['amount']) for row in
                               StaticTable.from_metadata(uri).scan().to_arrow().to_pylist())

            def state(peer):
                return tm(peer, 'GetRewriteOperation', table=table, operation=auto_commit.operation)

            query(insert)
            query(insert)
            below = current()
            assert len(files_at(below)) == 2
            assert not auto_entered.wait(3) and not journal.exists() and current() == below
            def operations():
                with sqlite3.connect(store / 'catalog.db') as db:
                    return db.execute("SELECT operation,state FROM ice_operations "
                                      "WHERE operation LIKE 'auto-rewrite-%' ORDER BY rowid").fetchall()

            if worker_restart_proof:
                def identity(log):
                    line = next(line for line in Path(log.name).read_text().splitlines() if line.startswith('worker='))
                    values = dict(part.split('=', 1) for part in line.split())
                    return values['id'], values['incarnation']

                def lock_is_held(directory):
                    with (directory / 'tmp/worker.lock').open('rb') as lock:
                        try:
                            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            return True
                        fcntl.flock(lock, fcntl.LOCK_UN)
                        return False

                def file_identity(path):
                    stat = path.stat()
                    return stat.st_dev, stat.st_ino

                def restart_worker(directory, listen):
                    process, reported = start([binary, 'worker', master_ep, listen, directory,
                                               '--worker-heartbeat-interval-ms', '500'], 'worker', worker_env)
                    return process, reported, identity(logs[-1])

                def old_instance_rejected(address):
                    from grpc_transport import message_class, method_descriptor
                    cls = message_class(method_descriptor('Worker', 'CloseQuery').input_type)
                    with grpc.insecure_channel(address, options=(*OPTIONS, ('grpc.use_local_subchannel_pool', 1))) as peer:
                        try:
                            metadata_rpc(peer, 'Worker', 'CloseQuery',
                                         cls(incarnation=old_incarnation, query_id=worker_proof_write.query))
                        except grpc.RpcError as error:
                            assert error.code() == grpc.StatusCode.FAILED_PRECONDITION, error
                        else:
                            raise AssertionError('replacement answered for the old Worker incarnation')

                def inventory(address, incarnation):
                    from grpc_transport import message_class, method_descriptor
                    cls = message_class(method_descriptor('Worker', 'Inventory').input_type)
                    with grpc.insecure_channel(address, options=(*OPTIONS, ('grpc.use_local_subchannel_pool', 1))) as peer:
                        return metadata_rpc(peer, 'Worker', 'Inventory', cls(incarnation=incarnation))

                worker_root = root / 'worker-0'
                old_id, old_incarnation = identity(logs[-1])
                original_inventory = inventory(worker_endpoint,old_incarnation)
                assert len(original_inventory.root_lock_identity) == 64 and not original_inventory.previous_incarnation
                assert len(original_inventory.boot_sequence_id) == 32 and original_inventory.boot_generation == 1
                root_identity = file_identity(worker_root)
                lock_identity = file_identity(worker_root / 'tmp/worker.lock')
                assert not (worker_root / 'worker.id').exists() and lock_is_held(worker_root)
                from grpc_transport import message_class, method_descriptor
                owner_cls = message_class(method_descriptor('Metadata', 'ResultJournalStatus').input_type)
                ledger, = (store / 'result-journals').glob('worker-*/owner')
                owner = owner_cls.FromString(ledger.read_bytes().split(b'\n', 2)[2])
                assert owner.worker_id == old_id and owner.guard_port and owner.boot_generation == 1
                fixture.pause_create_path_fragment = '/auto-rewrite-'
                fixture.pause_create = True
                try:
                    query(insert)
                    base = current()
                    assert fixture.create_entered.wait(30), 'old Worker did not reach HDFS CREATE'
                    write = worker_proof_write
                    assert write and operations() == [(write.operation, 'preparing')]
                    master.kill()
                    master.wait(timeout=10)
                    worker.kill()
                    worker.wait(timeout=10)
                finally:
                    fixture.pause_create = False
                    fixture.create_release.set()
                assert not lock_is_held(worker_root)
                restart_args = list(coordinator_args)
                restart_args[2] = master_ep
                master, restarted_ep = start(restart_args, 'coordinator', coordinator_env)
                assert restarted_ep == master_ep

                # An exclusive service address alone cannot prove that the
                # stopped process drained all its local execution threads.
                with socket.socket() as blocked:
                    blocked.bind(('127.0.0.1', owner.guard_port))
                    refused = subprocess.run([str(binary), 'worker', master_ep, worker_endpoint,
                                              str(root / 'blocked-worker')], env=worker_env,
                                             capture_output=True, text=True, timeout=15)
                    assert refused.returncode and 'Worker process guard unavailable' in refused.stderr, refused
                    assert operations() == [(write.operation, 'preparing')]

                # A stale local identity must not override the Catalog at a new endpoint.
                other_root = root / 'different-worker-root'
                other_root.mkdir()
                (other_root / 'worker.id').write_text(old_id + '\n')
                other_worker, other_endpoint, (other_id, other_incarnation) = restart_worker(other_root, '127.0.0.1:0')
                assert other_endpoint != worker_endpoint and other_id != old_id and other_incarnation != old_incarnation
                other_inventory = inventory(other_endpoint, other_incarnation)
                assert len(other_inventory.root_lock_identity) == 64
                assert other_inventory.root_lock_identity != original_inventory.root_lock_identity
                assert not other_inventory.previous_incarnation
                assert other_inventory.boot_sequence_id != original_inventory.boot_sequence_id
                assert other_inventory.boot_generation == 1
                assert lock_is_held(other_root) and not lock_is_held(worker_root)
                old_instance_rejected(other_endpoint)
                time.sleep(4)
                assert operations() == [(write.operation, 'preparing')] and current() == base
                other_worker.terminate()
                other_worker.wait(timeout=10)
                time.sleep(3)

                # B claims a guard but cannot register with the Master.
                def deny_registration(request, context, connection):
                    if request.service == 'Cluster' and request.method == 'ResultCatalog':
                        return forward(connection, request)
                    context.abort(grpc.StatusCode.UNAVAILABLE, 'registration blocked')
                isolated = ProxyServer(master_ep, deny_registration)
                isolated.start()
                try:
                    middle_root = root / 'middle-worker'
                    middle, middle_endpoint = start([binary, 'worker', isolated.endpoint, worker_endpoint,
                                                    middle_root, '--worker-heartbeat-interval-ms', '500'], 'worker', worker_env)
                    middle_id, middle_incarnation = identity(logs[-1])
                    middle_inventory = inventory(middle_endpoint, middle_incarnation)
                    assert middle_id == old_id and lock_is_held(middle_root)
                    assert middle_inventory.root_lock_identity == original_inventory.root_lock_identity
                    assert middle_inventory.previous_incarnation == old_incarnation
                    assert middle_inventory.boot_sequence_id == original_inventory.boot_sequence_id
                    assert middle_inventory.boot_generation == original_inventory.boot_generation + 1
                    middle.kill()
                    middle.wait(timeout=10)
                finally:
                    isolated.close()
                assert not lock_is_held(middle_root)
                assert operations() == [(write.operation, 'preparing')]
                fresh = root / 'fresh-worker'
                successor, next_endpoint, (next_id, next_incarnation) = restart_worker(fresh, worker_endpoint)
                assert next_endpoint == worker_endpoint
                assert successor.poll() is None and next_id == old_id and next_incarnation != old_incarnation
                assert file_identity(fresh) != root_identity
                assert file_identity(fresh / 'tmp/worker.lock') != lock_identity and lock_is_held(fresh)
                successor_inventory = inventory(next_endpoint,next_incarnation)
                assert successor_inventory.root_lock_identity == original_inventory.root_lock_identity
                assert successor_inventory.previous_incarnation == middle_incarnation
                assert successor_inventory.boot_sequence_id == original_inventory.boot_sequence_id
                assert successor_inventory.boot_generation == original_inventory.boot_generation + 2
                old_instance_rejected(next_endpoint)
                deadline = time.monotonic() + 45
                while True:
                    records = operations()
                    if len(records) == 2 and records[-1][1] == 'committed' and not journal.exists():
                        break
                    assert time.monotonic() < deadline, records
                    time.sleep(.1)
                assert records[0] == (write.operation, 'aborted') and records[-1][0] != write.operation
                committed = current()
                assert len(files_at(base)) == 3 and len(files_at(committed)) == 1
                assert rows_at(committed) == rows_at(base)
                before = StaticTable.from_metadata(base).metadata.current_snapshot_id
                assert StaticTable.from_metadata(committed).current_snapshot().parent_snapshot_id == before
                time.sleep(3)
                assert current() == committed and operations() == records
                (root / 'result.json').write_text(json.dumps(dict(
                    status='passed', fresh_disk_guard_proof=True, stable_worker_id=old_id,
                    original_incarnation=old_incarnation, intermediate_incarnation=middle_incarnation,
                    successor_incarnation=next_incarnation,
                    boot_generations=[original_inventory.boot_generation, middle_inventory.boot_generation,
                                      successor_inventory.boot_generation],
                    different_endpoint_cannot_confirm=True, registry_consumes_proof=True,
                    adjudication_initiated_by='automatic scheduler', original_operation=write.operation,
                    replacement_operation=records[-1][0], single_publication=True, rows_preserved=True,
                    old_files=3, new_files=1),indent=2))
                return
            if auto_begin_recovery:
                def original_state(peer):
                    return tm(peer, 'GetRewriteOperation', table=table, operation=operation).state

                def pending_operation_is_original():
                    try:
                        return operation == pending_operation()
                    except FileNotFoundError:
                        return False

                def rejected_begin(peer):
                    try:
                        metadata_rpc(peer, 'Metadata', 'BeginWrite', held_begin.message)
                    except grpc.RpcError as error:
                        assert error.code() == grpc.StatusCode.ALREADY_EXISTS, error
                    else:
                        raise AssertionError('late BeginWrite resurrected aborted operation')

                try:
                    query(insert)
                    base = current()
                    assert begin_entered.wait(30), 'automatic operation did not reach the Begin recovery gate'
                    operation = pending_operation()
                    handoff = store / 'write-handoffs' / (operation + '.pb')
                    assert handoff.exists() == auto_before_begin
                    if auto_before_begin:
                        assert held_begin.message.operation == operation
                    with channel(endpoint) as peer:
                        assert original_state(peer) == 'unknown' and not operations()
                        master.kill()
                        master.wait(timeout=10)
                        restart_args = list(coordinator_args)
                        restart_args[2] = master_ep
                        master, restarted_ep = start(restart_args, 'coordinator', coordinator_env)
                        assert restarted_ep == master_ep
                        deadline = time.monotonic() + 45
                        while True:
                            if auto_before_begin and original_state(peer) == 'aborted':
                                rejected_begin(peer)
                                break
                            if auto_before_handoff and not pending_operation_is_original():
                                assert original_state(peer) == 'unknown'
                                break
                            assert time.monotonic() < deadline, operations()
                            time.sleep(.05)
                        begin_release.set()
                        while True:
                            records = operations()
                            if records and records[-1][1] == 'committed' and not journal.exists():
                                break
                            assert time.monotonic() < deadline, records
                            time.sleep(.1)
                        if auto_before_begin:
                            assert records[0] == (operation, 'aborted') and len(records) == 2
                            rejected_begin(peer)
                            assert original_state(peer) == 'aborted'
                        else:
                            assert len(records) == 1 and original_state(peer) == 'unknown'
                        assert records[-1][0] != operation
                        committed = current()
                        assert len(files_at(base)) == 3 and len(files_at(committed)) == 1
                        assert rows_at(committed) == rows_at(base)
                        before = StaticTable.from_metadata(base).metadata.current_snapshot_id
                        assert StaticTable.from_metadata(committed).current_snapshot().parent_snapshot_id == before
                        time.sleep(3)
                        assert current() == committed and operations() == records and not journal.exists()
                finally:
                    begin_release.set()
                (root / 'result.json').write_text(json.dumps(dict(
                    status='passed', handoff_present=auto_before_begin, original_operation=operation,
                    replacement_operation=records[-1][0], late_begin_rejected=auto_before_begin,
                    single_publication=True, rows_preserved=True, old_files=3, new_files=1),indent=2))
                return
            if auto_rewrite_unsealed:
                fixture.pause_create_path_fragment = '/auto-rewrite-'
                fixture.pause_create = True
                try:
                    query(insert)
                    base = current()
                    assert fixture.create_entered.wait(30), 'automatic Worker did not reach HDFS CREATE'
                    assert len(operations()) == 1 and operations()[0][1] == 'preparing'
                    operation = operations()[0][0]
                    worker.send_signal(signal.SIGSTOP)
                    master.kill()
                    master.wait(timeout=10)
                    if simulated_unsealed:
                        (root / 'master').rename(root / 'retired-unsealed-master')
                        from grpc_transport import message_class, method_descriptor
                        cls = message_class(method_descriptor('Metadata', 'LoadPendingRewrite').output_type)
                        record = cls.FromString(journal.read_bytes().split(b'\n', 2)[2])
                        record.preview.files.sort(key=lambda f: f.path, reverse=True)
                        data = record.SerializeToString()
                        journal.write_bytes(b'LEMO_RESULT_METADATA 1\n' + hashlib.sha256(data).hexdigest().encode() + b'\n' + data)
                    old_pending = journal.read_bytes()
                    restart_args = list(coordinator_args)
                    restart_args[2] = master_ep
                    master, restarted_ep = start(restart_args, 'coordinator', coordinator_env)
                    assert restarted_ep == master_ep
                    time.sleep(4)
                    assert operations() == [(operation, 'preparing')] and journal.read_bytes() == old_pending
                    assert current() == base
                finally:
                    if worker.poll() is None:
                        worker.send_signal(signal.SIGCONT)
                    fixture.pause_create = False
                    fixture.create_release.set()

                deadline = time.monotonic() + 60
                while True:
                    records = operations()
                    if len(records) == 2 and records[1][1] == 'committed' and not journal.exists():
                        break
                    assert time.monotonic() < deadline, records
                    time.sleep(.1)
                assert records[0] == (operation, 'aborted') and records[1][0] != operation
                committed = current()
                assert len(files_at(base)) == 3 and len(files_at(committed)) == 1
                assert rows_at(committed) == rows_at(base)
                before = StaticTable.from_metadata(base).metadata.current_snapshot_id
                assert StaticTable.from_metadata(committed).current_snapshot().parent_snapshot_id == before
                time.sleep(3)
                assert current() == committed and operations() == records and not journal.exists()
                (root / 'result.json').write_text(json.dumps(dict(
                    status='passed', original_operation=operation, replacement_operation=records[1][0],
                    held_until_worker_drain=True, unsealed_operation_aborted=True, rows_preserved=True,
                    single_publication=True, old_files=3, new_files=1),indent=2))
                return
            query(other_partition_insert)
            unrelated = files_at(current()) - files_at(below)
            assert len(unrelated) == 1
            commit_budget = 35
            if local_rewrite_recovery:
                # Observe the intentional missing mapping before the third
                # matching append can trigger a rewrite and stop the selector.
                started = time.monotonic()
                assert missing_namespace_seen.wait(commit_budget), 'missing namespace was not probed'
                commit_budget -= time.monotonic() - started
            query(insert)
            base = current()
            try:
                assert auto_entered.wait(commit_budget), 'automatic rewrite did not reach commit'
                assert journal.exists() and auto_commit.base_metadata == base
                assert pending_operation() == auto_commit.operation
                assert set(auto_commit.rewrite_files) == files_at(base) - unrelated and len(auto_commit.rewrite_files) == 3
                with channel(endpoint) as peer:
                    assert state(peer).state == 'ready'
                    assert metadata_rpc(peer, 'Metadata', 'AbortUnsealedRewrite', auto_commit).state == 'ready'
                query(insert)
                appended = current()
                new_file = files_at(appended) - files_at(base)
                assert len(new_file) == 1
                # Lose the Master after Seal but before forwarding CommitWrite.
                faults['fail'] = 'CommitWrite'
                master.kill()
                master.wait(timeout=10)
            finally:
                auto_release.set()
            worker.terminate()
            worker.wait(timeout=10)
            assert current() == appended
            with channel(endpoint) as peer:
                assert state(peer).state == 'ready'
                options = ['--master-auto-rewrite-enabled', 'off']
                if local_rewrite_recovery:
                    options += ['--master-auto-rewrite-mode', 'embedded']
                coordinator_args[2] = master_ep
                (root / 'master').rename(root / 'retired-rewrite-master')
                master, restarted_master_ep = start(coordinator_args + options, 'coordinator', coordinator_env)
                assert (restarted_master_ep == master_ep)
                try:
                    assert resume_published.wait(35), 'restart did not publish the original rewrite'
                    assert state(peer).state == 'committed' and journal.exists()
                    master.kill()
                    master.wait(timeout=10)
                finally:
                    resume_release.set()
                master, final_master_ep = start(coordinator_args + ['--master-auto-rewrite-enabled', 'off'], 'coordinator', coordinator_env)
                assert (final_master_ep == restarted_master_ep)
                deadline = time.monotonic() + 40
                while True:
                    receipt = state(peer)
                    if receipt.state == 'committed' and not journal.exists():
                        break
                    assert time.monotonic() < deadline, receipt
                    time.sleep(.1)
                committed = current()
                assert receipt.receipt.metadata == committed and receipt.receipt.rows == 3
                assert len(files_at(committed)) == 3 and new_file | unrelated <= files_at(committed)
                assert rows_at(committed) == rows_at(appended)
                assert files_at(base) & files_at(committed) == unrelated
                time.sleep(4)
                assert current() == committed and state(peer) == receipt and not journal.exists()
            (root / 'result.json').write_text(json.dumps(dict(
                status='passed', threshold_respected=True, original_operation_resumed=True,
                concurrent_append_preserved=True, rows_preserved=True, repeated_checks_no_publish=True,
                default_enabled=True, mapped_namespace_discovered=True, missing_namespace_isolated=True,
                disabled_master_published=True, disabled_master_replayed_receipt=True,
                resume_receipt_lost=True, null_partition=True, unrelated_partition_preserved=True,
                deployment_mode_switch=local_rewrite_recovery, old_files=5, new_files=3),indent=2))
            return
        if rewrite_case:
            from test_iceberg_partition_overwrite_hdfs import rpc as tm
            name = 'native_crash' if partition_rewrite else 'orders'
            table = dict(catalog='local', ns='default', name=name)
            load = f'INSERT INTO business.{name} SELECT user_id,amount FROM business.input'
            rewrite_options = ['--partition', '1'] if partition_rewrite else []

            def head():
                return location(name)

            def files_at(metadata_uri, key=None):
                return {task.file.file_path for task in StaticTable.from_metadata(metadata_uri).scan().plan_files()
                        if key is None or task.file.partition[0] == key}

            def rewrite_args(operation, paths, options=rewrite_options):
                return [binary, 'cluster-rewrite-files', master_ep, getpass.getuser(),
                        name, operation, *options, *sorted(paths)]

            def rows_at(head):
                return Counter((row['user_id'], row['amount']) for row in
                               StaticTable.from_metadata(head).scan().to_arrow().to_pylist())

            def operation_state(operation, method='GetRewriteOperation', ep=endpoint):
                with channel(ep) as peer:
                    return tm(peer, method, table=table, operation=operation)

            def rewrite_with_concurrent_write(operation, paths, concurrent_sql, lose_reply=False, options=rewrite_options):
                nonlocal rewrite_gate
                entered, release = Event(), Event()
                rewrite_gate = operation, entered, release
                args = rewrite_args(operation, [] if options and options[0] == '--preview' else paths, options)
                disconnect = partition_rewrite and lose_reply
                duplicate = None
                try:
                    with subprocess.Popen(list(map(str, args)), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
                        try:
                            assert entered.wait(40), ('rewrite did not reach commit', operation)
                            if disconnect:
                                assert operation_state(operation).state == 'ready'
                                duplicate = subprocess.Popen(list(map(str, args)), stdout=subprocess.PIPE,
                                                             stderr=subprocess.PIPE, text=True)
                                assert duplicate.stdout.readline().startswith('accepted query_id=')
                            query(concurrent_sql)
                            after_concurrent = head()
                            faults['drop'] = lose_reply
                            if disconnect:
                                process.kill()
                        finally:
                            rewrite_gate = None
                            release.set()
                        stdout, stderr = process.communicate(timeout=90)
                        result = subprocess.CompletedProcess(args, process.returncode, stdout, stderr)
                    if disconnect:
                        _, duplicate_error = duplicate.communicate(timeout=30)
                        assert duplicate.returncode != 0 and 'operation reused' in duplicate_error, duplicate_error
                        deadline = time.monotonic() + 30
                        while True:
                            status = operation_state(operation)
                            if status.state == 'committed' and faults['lost']:
                                break
                            assert time.monotonic() < deadline, status
                            time.sleep(.05)
                        different_paths = sorted(files_at(head(), 1))[:2]
                        different = subprocess.run(list(map(str, rewrite_args(operation, different_paths))),
                                                   capture_output=True, text=True, timeout=30)
                        assert different.returncode != 0 and any(reason in different.stderr for reason in
                            ('operation reused', 'metadata handoff record changed')), different
                finally:
                    if duplicate is not None and duplicate.poll() is None:
                        duplicate.kill()
                        duplicate.communicate()
                return result, after_concurrent

            query(load + ' WHERE user_id = 1' if partition_rewrite else load)
            query(load + ' WHERE user_id = 1')
            if partition_rewrite:
                query(load + ' WHERE user_id = 2')
            original = head()
            inputs = files_at(original, 1 if partition_rewrite else None)
            original_rows = rows_at(original)
            assert len(inputs) == 2 and max(original_rows.values()) == 2
            if partition_rewrite:
                mixed = {next(iter(inputs)), next(iter(files_at(original, 2)))}
                if rewrite_workflow_case in (None, 'rewrite_cross_partition_explicit'):
                    rejected = subprocess.run(list(map(str, rewrite_args('compact-cross-partition', mixed))),
                                              capture_output=True, text=True, timeout=45)
                    assert rejected.returncode != 0 and 'rewrite input is outside the selected partition' in rejected.stderr, rejected
                    assert head() == original
                    if rewrite_workflow_case is not None:
                        return
                if rewrite_workflow_case in (None, 'rewrite_cross_partition_implicit'):
                    implicit_mixed = subprocess.run(list(map(str, rewrite_args('compact-cross-partition-no-selector', mixed, []))),
                                                    capture_output=True, text=True, timeout=45)
                    assert implicit_mixed.returncode != 0 and 'cross partitions' in implicit_mixed.stderr, implicit_mixed
                    assert head() == original
                    if rewrite_workflow_case is not None:
                        return

                def preview(destination):
                    with channel(endpoint) as peer:
                        info = tm(peer, 'PreviewRewrite', table=table, partition=1)
                        assert tm(peer, 'PreviewRewrite', table=table, partition=1) == info
                        assert not tm(peer, 'PreviewRewrite', table=table, partition=99).files
                    args = [binary, 'metadata-preview-rewrite', endpoint, f'local.default.{name}', '1']
                    encoded = run(args)
                    assert run(args) == encoded
                    destination.write_text(encoded)
                    return info

                plan_path = root / 'rewrite-preview.txt'
                planned = preview(plan_path)
                assert planned.base.metadata == original and planned.partition == 1
                assert {file.path for file in planned.files} == inputs
                assert [(file.bytes, file.path) for file in planned.files] == sorted(
                    (file.bytes, file.path) for file in planned.files)
                assert sum(file.bytes for file in planned.files) <= 64 * 1024 * 1024
                for file in planned.files:
                    assert file.rows == 1 and file.bytes > 0
                assert head() == original
                if rewrite_workflow_case == 'rewrite_preview_stability':
                    return
                query(load + ' WHERE user_id = 1')
                pre_submit = head()
                assert len(files_at(pre_submit) - files_at(original)) == 1
            with channel(endpoint) as peer:
                definition = tm(peer, 'DescribeTable', **table).table
                pinned = tm(peer, 'BeginReadTransaction', table=table, transaction_id='rewrite-old-reader',
                            revision=planned.base.revision if partition_rewrite else 0,
                            expected_table_id=definition.table_id)
                try:
                    assert pinned.metadata == original and set(pinned.files) == files_at(original)
                    result, appended = rewrite_with_concurrent_write(
                        'compact-with-append', inputs, load +
                        (' WHERE user_id IS NOT NULL' if partition_rewrite else ' WHERE user_id = 2'),
                        lose_reply=True, options=['--preview', plan_path] if partition_rewrite else rewrite_options)
                    assert faults['lost'] and rewrite_receipt, result
                    if partition_rewrite:
                        assert result.returncode < 0, result
                        original_status = operation_state('compact-with-append')
                        assert original_status.state == 'committed' and original_status.receipt.rows == 2
                    else:
                        assert result.returncode == 0 and 'rows=4' in result.stdout, result
                    committed = head()
                    appended_paths = files_at(appended) - files_at(pre_submit if partition_rewrite else original)
                    assert len(appended_paths) == (2 if partition_rewrite else 1)
                    final_paths = files_at(committed)
                    assert len(final_paths) == len(files_at(appended)) - 1
                    assert (files_at(appended) - inputs) < final_paths and not inputs & final_paths
                    if partition_rewrite:
                        assert len(appended_paths & files_at(committed, 1)) == 1
                        assert len(appended_paths & files_at(committed, 2)) == 1
                        assert len(files_at(committed, 1)) == 3
                        request, _ = rewrite_receipt
                        assert request.base_metadata == original and set(request.rewrite_files) == inputs
                    assert rows_at(committed) == rows_at(appended)
                    assert rows_at(pinned.metadata) == original_rows
                finally:
                    tm(peer, 'CommitReadTransaction', table=table, transaction_id='rewrite-old-reader')

            if rewrite_workflow_case == 'rewrite_concurrent_append_preserves_snapshot':
                return

            if partition_rewrite:
                stale_path = root / 'stale-rewrite-preview.txt'
                assert preview(stale_path).base.metadata == committed
            conflict_paths = files_at(committed, 1) if partition_rewrite else final_paths
            replacement = ('WITH lemo_overwrite_partitions AS (VALUES (1)) ' + load + ' WHERE user_id = 1'
                           if partition_rewrite else 'UPDATE business.orders SET amount = 0.00 WHERE user_id = 1')
            conflict, after_update = rewrite_with_concurrent_write('compact-replaced-input', conflict_paths, replacement)
            assert conflict.returncode != 0 and '40001' in conflict.stderr, conflict
            assert head() == after_update and conflict_paths - files_at(after_update)
            if partition_rewrite:
                stale_args = rewrite_args('compact-stale-preview', [], ['--preview', stale_path])
                stale = subprocess.run(list(map(str, stale_args)), capture_output=True, text=True, timeout=45)
                assert stale.returncode != 0 and '40001' in stale.stderr and 'no longer live' in stale.stderr, stale
                assert head() == after_update
                with channel(endpoint) as peer:
                    from grpc_transport import message_class, method_descriptor
                    key = message_class(method_descriptor('Metadata', 'LoadWriteHandoff').input_type)
                    assert not metadata_rpc(peer, 'Metadata', 'LoadWriteHandoff', key(operation='compact-stale-preview')).files
                for operation in ('compact-replaced-input', 'compact-stale-preview'):
                    status = operation_state(operation)
                    assert status.state == 'conflict' and status.conflict, status
                assert operation_state('compact-never-submitted').state == 'unknown'
                if rewrite_workflow_case == 'rewrite_replaced_input_conflict':
                    return
                query(load + ' WHERE user_id = 1')
                after_update = head()
                recovery_inputs = files_at(after_update, 1)
                assert len(recovery_inputs) == 2
                faults['fail'] = 'CommitWrite'
                try:
                    pending_args = rewrite_args('compact-ready-to-resume', recovery_inputs)
                    pending = subprocess.run(list(map(str, pending_args)), capture_output=True, text=True, timeout=45)
                    assert pending.returncode != 0 and '08007' in pending.stderr, pending
                finally:
                    faults['fail'] = None
                assert operation_state('compact-ready-to-resume').state == 'ready' and head() == after_update

            if rewrite_workflow_case == 'rewrite_replaced_input_conflict':
                return
            service.kill()
            service.wait(timeout=10)
            service, recovered_endpoint = start([metadata, '127.0.0.1:0', store], 'metadata', child_env)
            assert recovered_endpoint != endpoint
            request, receipt = rewrite_receipt
            with channel(recovered_endpoint) as restarted:
                replay = metadata_rpc(restarted, 'Metadata', 'CommitWrite', request, timeout=20)
            assert replay == receipt and replay.metadata == committed and head() == after_update
            journal = write_job(request.operation)
            assert run([binary, 'metadata-resume-job', recovered_endpoint, journal]).strip() == 'committed metadata=' + committed
            assert head() == after_update
            if partition_rewrite:
                assert operation_state(request.operation, ep=recovered_endpoint) == original_status
                assert operation_state(request.operation, 'ResumeRewriteOperation', recovered_endpoint) == original_status
                assert operation_state('compact-replaced-input', ep=recovered_endpoint).state == 'conflict'
                resumed = operation_state('compact-ready-to-resume', 'ResumeRewriteOperation', recovered_endpoint)
                assert resumed.state == 'committed' and resumed.receipt.rows == 2, resumed
                assert resumed.receipt.metadata == head() and head() != after_update
                assert rows_at(head()) == rows_at(after_update)
                assert not recovery_inputs & files_at(head())
                assert operation_state('compact-ready-to-resume', 'ResumeRewriteOperation', recovered_endpoint) == resumed
                assert head() == resumed.receipt.metadata
                for command in ('metadata-rewrite-status', 'metadata-resume-rewrite'):
                    output = run([binary, command, recovered_endpoint, f'local.default.{name}', request.operation])
                    assert 'state=committed' in output and original_status.receipt.metadata in output

            result = dict(status='passed', old_files=len(files_at(appended)), new_files=len(final_paths),
                          rows_preserved=True, duplicate_preserved=True, concurrent_append_preserved=True,
                          replaced_input_conflict=True, old_snapshot_readable=True, original_receipt_replayed=True)
            if partition_rewrite:
                result.update(cross_partition_rejected=True, implicit_cross_partition_rejected=True,
                              same_partition_append_preserved=True, other_partition_append_preserved=True,
                              preview_stable=True, preview_base_preserved=True, stale_preview_rejected=True,
                              duplicate_operation_rejected=True, different_selection_rejected=True,
                              disconnected_client_receipt=True, conflict_status_persisted=True,
                              sealed_rewrite_resumed_by_id=True)
            (root / 'result.json').write_text(json.dumps(result, indent=2))
            return
        if local_auto_rewrite:
            from metadata_partition_overwrite_cases import exercise_automatic_rewrites
            coordinator_log = next(log for log in logs if Path(log.name).name.startswith('coordinator-'))

            def selector_pids():
                events = (json.loads(line) for line in Path(coordinator_log.name).read_text().splitlines()
                          if line.startswith('{') and 'auto_rewrite_process_started' in line)
                return [int(event['pid']) for event in events if event.get('event') == 'auto_rewrite_process_started']

            def restart_selector():
                old = selector_pids()
                assert len(old) == 1, old
                assert int(run(['ps', '-o', 'ppid=', '-p', old[0]])) == master.pid, old
                os.kill(old[0], signal.SIGKILL)
                deadline = time.monotonic() + 15
                while selector_pids() == old:
                    assert time.monotonic() < deadline, 'Master did not restart the selector'
                    time.sleep(.1)

            restart_expected = not embedded_auto_rewrite and auto_layout_case in (None, 'auto_unpartitioned')
            evidence = exercise_automatic_rewrites(
                query, location, root / 'master' / 'auto-rewrite-checked', rewrite_checks,
                restart_selector if restart_expected else None, case=auto_layout_case,
            )
            assert location('input', input_schema) == input_head, 'automatic rewrite changed the seed table'
            expected_processes = int(not embedded_auto_rewrite) + int(restart_expected)
            assert len(selector_pids()) == expected_processes, 'unexpected compaction process lifecycle'
            # Queue-driven rewrites can finish before the selector reaches its
            # subsequent namespace sweep. Observe that asynchronous boundary.
            discovery_deadline = time.monotonic() + 10
            while not rewrite_checks.count(('discover', 'dates', None)):
                assert time.monotonic() < discovery_deadline, 'namespace discovery did not run'
                time.sleep(.02)
            discoveries = rewrite_checks.count(('discover', 'dates', None))
            assert 1 <= discoveries <= (2 if restart_expected else 1), discoveries
            mode = 'embedded' if embedded_auto_rewrite else 'independent'
            (root / 'result.json').write_text(json.dumps(dict(status='passed', automatic_rewrite=evidence,
                                                             compaction_mode=mode), indent=2) + '\n')
            return
        if typed_rewrite_case:
            from metadata_partition_overwrite_cases import exercise_rewrites
            def compact_type(name, index, paths, mode):
                args = [binary, 'cluster-rewrite-files', master_ep, getpass.getuser(),
                        'managed:dates:' + name, f'typed-rewrite-{index}-{mode or "manual"}']
                if mode == 'preview':
                    preview = root / f'typed-rewrite-{index}.preview'
                    preview.write_text(run([binary, 'metadata-preview-rewrite', endpoint,
                                            'local.dates.' + name, '--automatic']))
                    return run(args + ['--preview', preview])
                if mode == 'cross-partition':
                    result = subprocess.run(list(map(str,args + paths)),capture_output=True,text=True,timeout=45)
                    assert result.returncode and 'cross partitions' in result.stderr, result
                    return
                return run(args + paths)
            evidence = exercise_rewrites(query, location, compact_type, case=typed_partition_case)
            (root / 'result.json').write_text(json.dumps(dict(status='passed',typed_rewrite=evidence),indent=2) + '\n')
            return
        if typed_overwrite_case:
            from metadata_partition_overwrite_cases import exercise_day_overwrite, exercise_types
            def restart_typed_metadata():
                nonlocal service
                service.kill()
                service.wait(timeout=10)
                service, restarted = start([metadata, endpoint, store], 'metadata', child_env)
                assert restarted == endpoint
                grpc.channel_ready_future(proxy.connection).result(timeout=10)
            def typed_concurrent(overwrite_sql, append_sql, expected_error):
                nonlocal overwrite_gate
                entered, release = Event(), Event()
                overwrite_gate = (entered, release)
                other = new_ddl_client()
                try:
                    with ThreadPoolExecutor(max_workers=1) as executor:
                        future = executor.submit(client.query, overwrite_sql)
                        try:
                            assert entered.wait(20), 'typed overwrite never reached TM commit'
                            assert not other.query(append_sql)[1]
                        finally:
                            overwrite_gate = None
                            release.set()
                        _, errors, _, _ = future.result(timeout=30)
                    assert [error['C'] for error in errors] == ([expected_error] if expected_error else []), errors
                finally:
                    other.close()
            exercise = exercise_day_overwrite if day_overwrite_case else exercise_types
            evidence = exercise(query, failed, location, typed_concurrent, restart_typed_metadata, case=typed_partition_case)
            (root / 'result.json').write_text(json.dumps(dict(status='passed', typed_overwrite=evidence), indent=2) + '\n')
            return
        if overwrite_case:
            insert = 'INSERT INTO business.native_crash SELECT user_id,amount FROM business.input WHERE '
            def overwrite(keys, predicate):
                return f'WITH lemo_overwrite_partitions AS (VALUES {keys}) ' + insert + predicate

            def table():
                return StaticTable.from_metadata(location('native_crash'))

            def keys():
                return sorted(row['user_id'] for row in table().scan().to_arrow().to_pylist())

            def concurrent_append(key, expected_error=None):
                nonlocal overwrite_gate
                entered, release = Event(), Event()
                overwrite_gate = (entered, release)
                other = new_ddl_client()
                try:
                    with ThreadPoolExecutor(max_workers=1) as executor:
                        future = executor.submit(client.query, overwrite('(1)', 'user_id=1'))
                        try:
                            assert entered.wait(20), 'PG overwrite never reached TM CommitWrite'
                            _, errors, _, _ = other.query(insert + f'user_id={key}')
                            assert not errors, errors
                        finally:
                            overwrite_gate = None
                            release.set()
                        _, errors, _, _ = future.result(timeout=30)
                    assert [error['C'] for error in errors] == ([expected_error] if expected_error else []), errors
                finally:
                    other.close()

            if overwrite_workflow_case in (None, 'overwrite_same_partition_conflict', 'overwrite_disjoint_append', 'overwrite_reply_loss_and_empty_scope'):
                query(insert + 'user_id=1')
            if overwrite_workflow_case in (None, 'overwrite_same_partition_conflict'):
                concurrent_append(1, '40001')
                assert keys() == [1, 1]
            if overwrite_workflow_case == 'overwrite_same_partition_conflict':
                return
            if overwrite_workflow_case == 'overwrite_disjoint_append':
                query(insert + 'user_id=1')
            if overwrite_workflow_case in (None, 'overwrite_disjoint_append'):
                concurrent_append(2)
                assert keys() == [1, 2]
            if overwrite_workflow_case == 'overwrite_disjoint_append':
                return
            if overwrite_workflow_case == 'overwrite_reply_loss_and_empty_scope':
                query(insert + 'user_id=2')
            if overwrite_workflow_case in (None, 'overwrite_reply_loss_and_empty_scope'):
                faults['drop'] = True
                query(overwrite('(1),(2)', 'user_id=1'))
                assert faults['lost'] and keys() == [1]
                committed = location('native_crash')
                journal = write_job(overwrite_commit.operation)
                assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, journal])
                assert location('native_crash') == committed
                query(overwrite('(1)', 'false'))
                assert keys() == []
                cleared = location('native_crash')
                query(overwrite('(1),(-9223372036854775808)', 'false'))
                assert location('native_crash') == cleared and client.tags == ['INSERT 0 0']
                failed(overwrite('(1)', 'user_id=2'), '22023')
                query(overwrite('(NULL)', 'false'))
                assert location('native_crash') == cleared
            if overwrite_workflow_case == 'overwrite_reply_loss_and_empty_scope':
                return
            if overwrite_workflow_case == 'overwrite_admission_and_permissions':
                cleared = location('native_crash')
            if overwrite_workflow_case in (None, 'overwrite_admission_and_permissions'):
                failed('WITH lemo_overwrite_partitions AS '
                       '(SELECT v FROM (VALUES (1)) AS scope(v) WHERE false) ' + insert + 'false', '0A000')
                query('BEGIN')
                failed(overwrite('(1)', 'false'), '25006')
                query('ROLLBACK')
            if overwrite_workflow_case in (None, 'overwrite_admission_and_permissions', 'overwrite_disconnected_receipt'):
                query('CREATE ROLE overwrite_insert_only')
                query('GRANT USAGE ON SCHEMA business TO overwrite_insert_only')
                query('GRANT SELECT ON business.input TO overwrite_insert_only')
                query('GRANT INSERT ON business.native_crash TO overwrite_insert_only')
                query('SET ROLE overwrite_insert_only')
                failed(overwrite('(1)', 'false'), '42501')
                query('RESET ROLE')
            if overwrite_workflow_case in (None, 'overwrite_admission_and_permissions'):
                # Bind before the pipeline flag is set, then execute after another
                # statement in the same extended-protocol batch.
                def bind_command(name, sql):
                    return (packet(b'P', name + b'\0' + sql.encode() + b'\0' + struct.pack('!H', 0)) +
                            packet(b'B', name + b'\0' + name + b'\0' + struct.pack('!HHH', 0, 0, 0)))
                def execute_command(name):
                    return packet(b'E', name + b'\0' + struct.pack('!I', 0))
                client.socket.sendall(bind_command(b'overwrite', overwrite('(1)', 'false')) +
                                      bind_command(b'local', 'SELECT 1') +
                                      execute_command(b'local') + execute_command(b'overwrite') + packet(b'S'))
                _, errors, _, _ = client.read_until(b'Z')
                assert [error['C'] for error in errors] == ['25006'], errors
                assert location('native_crash') == cleared
            if overwrite_workflow_case in (None, 'overwrite_admission_and_permissions'):
                failed("SET lemo.query_write_operation_id = ''", '22023')
                failed("SET lemo.query_write_operation_id = 'invalid'", '22023')
            if overwrite_workflow_case == 'overwrite_admission_and_permissions':
                return
            if overwrite_workflow_case in (None, 'overwrite_disconnected_receipt'):
                operation = 'f61207ecdff040c8a243d570152d91ee'
                lookup = f"SELECT pg_catalog.lemo_write_receipt('{operation}')"
                assert query("SELECT pg_catalog.lemo_write_receipt(NULL::text) IS NULL") == [['t']]
                for invalid in ('', operation[:-1], operation + '0', operation.upper(), operation[:-1] + 'g'):
                    failed(f"SELECT pg_catalog.lemo_write_receipt('{invalid}')", '22023')
                assert json.loads(query(lookup)[0][0]) == {'state': 'unknown'}
                query(f"SET lemo.query_write_operation_id = '{operation}'")
                disconnected = Event()
                def disconnect():
                    client.socket.shutdown(socket.SHUT_RDWR)
                    disconnected.set()
                faults['disconnect_on_commit'] = disconnect
                entered, release = Event(), Event()
                overwrite_gate = (entered, release)
                observer = new_ddl_client()
                try:
                    client.socket.sendall(packet(b'Q', overwrite('(1)', 'user_id=1').encode() + b'\0'))
                    assert entered.wait(20), 'PG write did not reach TM CommitWrite'
                    pending, errors, _, _ = observer.query(lookup)
                    assert not errors and json.loads(pending[0][0]) == {'state': 'ready'}, (pending, errors)
                    assert location('native_crash') == cleared
                finally:
                    overwrite_gate = None
                    release.set()
                    observer.close()
                assert disconnected.wait(30), 'PG client did not disconnect after TM publication'
                client.socket.close()
                client = new_ddl_client()
                committed = location('native_crash')
                receipt = json.loads(query(lookup)[0][0])
                assert receipt['state'] == 'committed' and receipt['receipt']['operation'] == operation, receipt
                assert receipt['receipt']['metadata'] == committed and receipt['receipt']['rows'] == '1', receipt
                assert int(receipt['receipt']['revision']) > 0 and keys() == [1], receipt
                query('SET ROLE overwrite_insert_only')
                assert json.loads(query(lookup)[0][0]) == {'state': 'unknown'}
                query('RESET ROLE')
                assert json.loads(query(lookup)[0][0]) == receipt
                assert location('native_crash') == committed
                query(f"SET lemo.query_write_operation_id = '{operation}'")
                failed(insert + 'user_id=2', '23505')
                query('RESET lemo.query_write_operation_id')
                assert location('native_crash') == committed and keys() == [1]
                noop_id = 'f61207ecdff040c8a243d570152d91ef'
                query(f"SET lemo.query_write_operation_id = '{noop_id}'")
                query(overwrite('(2)', 'false'))
                query('RESET lemo.query_write_operation_id')
                noop = json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{noop_id}')")[0][0])
                assert noop == {'state': 'committed', 'receipt': dict(receipt['receipt'], operation=noop_id, rows='0')}, noop
                assert location('native_crash') == committed and keys() == [1]
                append_id = 'f61207ecdff040c8a243d570152d91f0'
                query(f"SET lemo.query_write_operation_id = '{append_id}'")
                query(insert + 'user_id=2')
                query('RESET lemo.query_write_operation_id')
                appended = json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{append_id}')")[0][0])
                assert appended['state'] == 'committed' and appended['receipt']['rows'] == '1', appended
                assert appended['receipt']['metadata'] == location('native_crash') != committed and keys() == [1, 2]
                assert json.loads(query(lookup)[0][0]) == receipt

            if overwrite_workflow_case == 'overwrite_disconnected_receipt':
                return
            if overwrite_workflow_case == 'overwrite_duplicate_operation_restart':
                query(insert + 'user_id=1')
                append_id = 'f61207ecdff040c8a243d570152d91f0'
                query(f"SET lemo.query_write_operation_id = '{append_id}'")
                query(insert + 'user_id=2')
                query('RESET lemo.query_write_operation_id')
                appended = json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{append_id}')")[0][0])
            if overwrite_workflow_case in (None, 'overwrite_duplicate_operation_restart'):
                # Hold both successful preflight reads until both submissions have
                # passed lookup without seeing a registered operation.
                duplicate_id = 'f61207ecdff040c8a243d570152d91f1'
                duplicate_lookup = f"SELECT pg_catalog.lemo_write_receipt('{duplicate_id}')"
                second = new_ddl_client()
                try:
                    set_duplicate = f"SET lemo.query_write_operation_id = '{duplicate_id}'"
                    query(set_duplicate)
                    assert not second.query(set_duplicate)[1]
                    faults['duplicate_preflight'] = Barrier(2)
                    with ThreadPoolExecutor(max_workers=2) as executor:
                        first_write = executor.submit(client.query, insert + 'user_id=1')
                        second_write = executor.submit(second.query, insert + 'user_id=1')
                        outcomes = [future.result(timeout=40) for future in (first_write, second_write)]
                    assert sorted(tuple(error['C'] for error in outcome[1]) for outcome in outcomes) == [(), ('08007',)], outcomes
                    winner = client if not outcomes[0][1] else second
                    assert winner.tags == ['INSERT 0 1'], winner.tags
                finally:
                    faults.pop('duplicate_preflight', None)
                    second.close()
                query('RESET lemo.query_write_operation_id')
                duplicate = json.loads(query(duplicate_lookup)[0][0])
                before_restart = location('native_crash')
                assert duplicate['state'] == 'committed' and duplicate['receipt']['rows'] == '1', duplicate
                assert duplicate['receipt']['metadata'] == before_restart and keys() == [1, 1, 2]
                assert int(duplicate['receipt']['revision']) == int(appended['receipt']['revision']) + 1, duplicate

                previous_pid = service.pid
                service.kill()
                service.wait(timeout=10)
                service, restarted_endpoint = start([metadata, endpoint, store], 'metadata', child_env)
                assert service.pid != previous_pid and restarted_endpoint == endpoint
                grpc.channel_ready_future(proxy.connection).result(timeout=10)
                if overwrite_workflow_case is None:
                    assert json.loads(query(lookup)[0][0]) == receipt
                assert json.loads(query(duplicate_lookup)[0][0]) == duplicate
                assert location('native_crash') == before_restart and keys() == [1, 1, 2]
            if overwrite_workflow_case == 'overwrite_duplicate_operation_restart':
                return
            if overwrite_workflow_case in (None, 'cow_delete_publication_and_restart'):
                delete = 'DELETE FROM business.orders WHERE user_id = '
                load = 'INSERT INTO business.orders SELECT user_id,amount FROM business.input'
                query(load)
                old = location('orders')
                old_rows = Counter(r['user_id'] for r in StaticTable.from_metadata(old).scan().to_arrow().to_pylist())
                assert old_rows == Counter([1, 2, None])
                def order_keys():
                    return Counter(r['user_id'] for r in StaticTable.from_metadata(location('orders')).scan().to_arrow().to_pylist())
                def append_during_delete(key, expected_error):
                    nonlocal overwrite_gate
                    entered, release = Event(), Event()
                    overwrite_gate = (entered, release)
                    other = new_ddl_client()
                    try:
                        with ThreadPoolExecutor(max_workers=1) as executor:
                            pending = executor.submit(client.query, delete + '1')
                            try:
                                assert entered.wait(20), 'DELETE did not reach TM commit'
                                assert not other.query(load + f' WHERE user_id={key}')[1]
                            finally:
                                overwrite_gate = None
                                release.set()
                            _, errors, _, _ = pending.result(timeout=30)
                        assert [error['C'] for error in errors] == expected_error, errors
                    finally:
                        other.close()
                append_during_delete(1, ['40001'])
                assert order_keys() == Counter([1, 1, 2, None])
                append_during_delete(2, [])
                assert client.tags == ['DELETE 2'], client.tags
                assert order_keys() == Counter([2, 2, None])
                assert Counter(r['user_id'] for r in StaticTable.from_metadata(old).scan().to_arrow().to_pylist()) == old_rows
                unchanged = location('orders')
                query(delete + '99')
                assert client.tags == ['DELETE 0'] and location('orders') == unchanged
                failed('DELETE FROM business.orders WHERE user_id > 0', '0A000')
                failed('DELETE FROM business.native_crash WHERE user_id = 1', '0A000')

                delete_id = 'f61207ecdff040c8a243d570152d91f2'
                query(f"SET lemo.query_write_operation_id = '{delete_id}'")
                faults['drop'] = True
                faults['lost'] = False
                query(delete + '2')
                assert faults['lost'] and client.tags == ['DELETE 2'] and order_keys() == Counter([None])
                deleted_head = location('orders')
                delete_lookup = f"SELECT pg_catalog.lemo_write_receipt('{delete_id}')"
                deleted_receipt = json.loads(query(delete_lookup)[0][0])
                assert deleted_receipt['state'] == 'committed' and deleted_receipt['receipt']['rows'] == '2'
                service.kill()
                service.wait(timeout=10)
                service, _ = start([metadata, endpoint, store], 'metadata', child_env)
                # The proxy may still hold the channel to the killed process.
                # Wait for that same transport to reconnect before querying PG.
                grpc.channel_ready_future(proxy.connection).result(timeout=10)
                assert json.loads(query(delete_lookup)[0][0]) == deleted_receipt
                assert location('orders') == deleted_head and order_keys() == Counter([None])
                query('RESET lemo.query_write_operation_id')
            if overwrite_workflow_case == 'cow_delete_publication_and_restart':
                return
            if overwrite_workflow_case == 'cow_update_publication_and_restart':
                load = 'INSERT INTO business.orders SELECT user_id,amount FROM business.input'
                query(load + ' WHERE user_id IS NULL')
            if overwrite_workflow_case in (None, 'cow_update_publication_and_restart'):
                update = 'UPDATE business.orders SET amount = 0.00 WHERE user_id = '
                query(load)
                original = location('orders')
                query(update + '99')
                assert client.tags == ['UPDATE 0'] and location('orders') == original
                entered, release = Event(), Event()
                overwrite_gate = (entered, release)
                other = new_ddl_client()
                try:
                    with ThreadPoolExecutor(max_workers=1) as executor:
                        pending = executor.submit(client.query, update + '1')
                        try:
                            assert entered.wait(20), 'UPDATE did not reach TM commit'
                            assert not other.query(load + ' WHERE user_id=1')[1]
                        finally:
                            overwrite_gate = None
                            release.set()
                        _, errors, _, _ = pending.result(timeout=30)
                    assert [error['C'] for error in errors] == ['40001'], errors
                finally:
                    other.close()
                update_id = 'f61207ecdff040c8a243d570152d91f3'
                query(f"SET lemo.query_write_operation_id = '{update_id}'")
                faults['drop'] = True
                faults['lost'] = False
                query(update + '1')
                assert faults['lost'] and client.tags == ['UPDATE 2'], client.tags
                updated_head = location('orders')
                rows = StaticTable.from_metadata(updated_head).scan().to_arrow().to_pylist()
                assert Counter((r['user_id'], r['amount']) for r in rows) == Counter(
                    [(1, Decimal('0')), (1, Decimal('0')), (2, None),
                     (None, Decimal('-0.000001')), (None, Decimal('-0.000001'))])
                update_lookup = f"SELECT pg_catalog.lemo_write_receipt('{update_id}')"
                updated_receipt = json.loads(query(update_lookup)[0][0])
                assert updated_receipt['state'] == 'committed' and updated_receipt['receipt']['rows'] == '2'
                service.kill()
                service.wait(timeout=10)
                service, _ = start([metadata, endpoint, store], 'metadata', child_env)
                grpc.channel_ready_future(proxy.connection).result(timeout=10)
                assert json.loads(query(update_lookup)[0][0]) == updated_receipt
                assert location('orders') == updated_head
                query('RESET lemo.query_write_operation_id')
            if overwrite_workflow_case == 'cow_update_publication_and_restart':
                return
            (root / 'result.json').write_text(json.dumps(dict(
                cow_update_receipt=updated_receipt,
                cow_delete_receipt=deleted_receipt,
                status='passed', same_partition_conflict=True, disjoint_append_preserved=True,
                reply_loss_replayed=True, empty_target_cleared=True, empty_noop=True,
                disconnected_pg_receipt=receipt, receipt_after_tm_restart=True,
                concurrent_duplicate_receipt=duplicate), indent=2) + '\n')
            return
        if native_crash:
            from urllib.parse import quote, urlsplit
            from test_iceberg_partition_overwrite_hdfs import http
            with ThreadPoolExecutor(max_workers=1) as executor:
                result = executor.submit(query, "INSERT INTO business.native_crash "
                                         "SELECT user_id,amount FROM business.input WHERE user_id=1")
                try:
                    assert inode_bound.wait(20), 'Worker never registered a native CREATE inode'
                    dead = interrupted[0]
                    assert shlex.split(dead.worker)[0] == worker_endpoints[0]
                    workers[0].kill()
                    workers[0].wait(timeout=10)
                finally:
                    release_bind.set()
                _, address = start([binary, 'worker', master_ep, worker_endpoints[0],
                                              root / 'worker-0'], 'worker', worker_env)
                assert address == worker_endpoints[0]
                result.result(timeout=30)
            def database(statement, args=()):
                with sqlite3.connect(store / 'catalog.db') as db:
                    return db.execute(statement, args).fetchall()

            assert database("SELECT discarded,closed FROM ice_write_attempts WHERE path=?",
                            (dead.root,)) == [(1, 0)]
            active = StaticTable.from_metadata(database(
                "SELECT metadata FROM ice_tables WHERE ns='default' AND name='native_crash'")[0][0])
            files = [task.file.file_path for task in active.scan().plan_files()]
            assert len(files) == 1 and files[0] != dead.path, files
            assert database("SELECT winner.closed,winner.discarded,winner.worker!=loser.worker "
                            "FROM ice_write_attempts winner JOIN ice_write_attempts loser "
                            "ON winner.catalog=loser.catalog AND winner.operation=loser.operation "
                            "WHERE winner.path=? AND loser.path=?", (files[0], dead.root)) == [(1, 0, 1)]
            assert len(active.metadata.snapshots) == 1
            assert Counter((row['user_id'], row['amount']) for row in active.scan().to_arrow().to_pylist()) == Counter(
                (key, amount) for key, amount in bag if key == 1)
            path = urlsplit(dead.path).path
            alias = f'/.reserved/.inodes/{dead.file_id}'
            def status(path):
                return http('GET', fixture.upstream + '/webhdfs/v1' + quote(path, safe='/') +
                            '?op=GETFILESTATUS&user.name=worker-reader')[0]

            assert status(alias) == 200
            fixture.remote.run(['docker', 'exec', '-e', 'HADOOP_USER_NAME=worker-reader', fixture.nn,
                                '/hadoop/bin/hdfs', 'debug', 'recoverLease', '-path', path, '-retries', '1'],
                               timeout=30, check=False)
            deadline = time.monotonic() + 20
            while database('SELECT done FROM ice_partition_uploads WHERE path=?', (dead.path,)) != [(1,)]:
                assert time.monotonic() < deadline, 'old inode was not reclaimed'
                time.sleep(.15)
            assert status(alias) == 404 and status(path) == 404
            if native_unpartitioned_crash:
                assert dead.path == dead.root and '-file-' not in path.rsplit('/', 1)[-1]
                assert database("SELECT done FROM ice_partition_uploads WHERE path=?", (files[0],)) == [(1,)]
                query('UPDATE business.native_crash SET amount = 0.00 WHERE user_id = 1')
                assert client.tags == ['UPDATE 1'], client.tags
                assert query('SELECT count(*) FROM business.native_crash WHERE user_id=1 AND amount=0') == [['1']]
                assert not any(method == 'PUT' and request.get('user.name') == ['worker-reader']
                               for method, path, request in fixture.requests if path.startswith('/tables/')), 'Worker fell back to WebHDFS'
            (root / 'result.json').write_text(json.dumps(
                dict(status='passed', discarded_attempt=dead.root, old_inode=dead.file_id,
                     winner=files[0], snapshot=active.current_snapshot().snapshot_id,
                     reclaimed=True), indent=2) + '\n')
            return
        if sql_only:
            def restart_metadata(hard=False):
                nonlocal service
                service.kill() if hard else service.terminate()
                service.wait(timeout=10)
                service, _ = start([metadata, endpoint, store], 'metadata', child_env)
            def restart_master():
                nonlocal master
                for worker in workers:
                    worker.terminate()
                    worker.wait(timeout=10)
                master.terminate()
                master.wait(timeout=10)
                coordinator_args[2] = master_ep
                master, restarted = start(coordinator_args, 'coordinator', coordinator_env)
                assert restarted == master_ep
                workers.clear()
                worker_endpoints.clear()
                for n in range(2):
                    worker, worker_endpoint = start([binary, 'worker', master_ep, '127.0.0.1:0', root / f'restarted-worker-{n}'],
                          'worker', dict(child_env, LEMO_WORKER_SLOTS='1', LEMO_STORAGE_HDFS_USER='worker-reader'))
                    workers.append(worker)
                    worker_endpoints.append(worker_endpoint)
            def replace_worker(worker_endpoint):
                index=worker_endpoints.index(worker_endpoint)
                assert workers[index].poll() is not None, 'old Worker is still running'
                worker, reported = start([binary, 'worker', master_ep, worker_endpoint,
                                          root / f'restarted-worker-{index}'], 'worker',
                                         dict(child_env, LEMO_WORKER_SLOTS='1', LEMO_STORAGE_HDFS_USER='worker-reader'))
                assert reported == worker_endpoint, (reported, worker_endpoint)
                workers[index]=worker
            if shared_reads and shared_family == 'ddl:all':
                from iceberg_ddl_environment import serve_ddl_cases
                from iceberg_read_environment import close_connection
                close_connection(client)
                client = None
                def activate(peer):
                    nonlocal client
                    client = peer
                try:
                    serve_ddl_cases(root=root, store=store, binary=binary, endpoint=endpoint,
                        schema=schema, frontend=frontend, run=run, query=query,
                        new_client=new_ddl_client, activate=activate, reads_drained=reads_drained,
                        faults=faults, children=children, workers=workers,
                        shared_workers=shared_workers, master_endpoint=master_ep, object_path=object_path,
                        restart_frontend=restart_ddl_frontend, restart_metadata=restart_metadata,
                        restart_master=restart_master, fixture=fixture)
                finally:
                    client = None
                return
            if os.environ.get('LEMO_DDL_ADMISSION_FD'):
                from iceberg_ddl_admission_cases import shared_case_group
                from iceberg_ddl_admission_fixture import serve_admission
                group = shared_case_group(ddl_case)
                if group == 'add':
                    schema_case(True, case=ddl_case)
                elif group == 'create':
                    from metadata_create_sql_cases import exercise as exercise_create
                    query('CREATE SCHEMA created')
                    original_user = query('SELECT current_user')
                    original_search_path = query('SHOW search_path')
                    def check_create(selected):
                        exercise_create(binary, endpoint, store, root, schema, run, query, client,
                                        new_ddl_client, faults, restart_ddl_frontend, restart_metadata,
                                        restart_master, reads_drained, case=selected, schema_ready=True)
                        if selected == 'create_reject_inherits':
                            query('DROP TABLE created.lifecycle')
                        if selected == 'create_concurrent_same_name':
                            query('DROP TABLE created.competing')
                        if selected in ('create_without_schema_privilege', 'create_status_without_privilege',
                                        'create_recover_without_privilege', 'create_initialize_without_privilege'):
                            query('DROP ROLE ddl_owner')
                        assert query('SELECT current_user') == original_user
                        assert query('SHOW search_path') == original_search_path
                        assert query("SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname='ddl_owner'") == [['0']]
                        reads_drained()
                        with sqlite3.connect(store / 'catalog.db') as db:
                            assert db.execute("SELECT name FROM ice_tables WHERE ns IN ('sql_created','sql_created_peer')").fetchall() == []
                        assert query("SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='created'") == [['0']]
                    serve_admission(int(os.environ['LEMO_DDL_ADMISSION_FD']), check_create)
                elif group == 'drop':
                    from metadata_drop_sql_cases import exercise as exercise_drop
                    prepared = {}
                    def check_drop(selected):
                        exercise_drop(binary, endpoint, store, root, schema, run, object_path, query,
                                      client, frontend, reads_drained, new_ddl_client, faults,
                                      restart_ddl_frontend, fixture, case=selected, prepared=prepared)
                        if selected == 'drop_reject_not_owner':
                            query('DROP OWNED BY drop_denied')
                            query('DROP ROLE drop_denied')
                        reads_drained()
                        assert query('EXECUTE drop_plan') == [['3']]
                        with sqlite3.connect(store / 'catalog.db') as db:
                            assert db.execute("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'").fetchall() == [prepared['table']]
                    serve_admission(int(os.environ['LEMO_DDL_ADMISSION_FD']), check_drop)
                else:
                    raise AssertionError(('unsupported shared DDL case', ddl_case))
                return
            if not create_recovery_only and ddl_case in (None, 'optional_column_schema_change'):
                query('ALTER TABLE business.orders ADD COLUMN empty_note text')
                assert query('SELECT COUNT(*),COUNT(empty_note) FROM business.orders') == [['0', '0']]
                # Local recovery has its own registered workflow. HDFS and the
                # unfiltered workflow still exercise the entire fault sequence.
                if ddl_case == 'optional_column_schema_change' and not hdfs_cases and not schema_recovery_only:
                    from metadata_schema_cases import check_optional_column_values
                    check_optional_column_values(query, client, location, reads_drained, root)
                else:
                    schema_case(True)
            if ddl_case in ADD_COLUMN_DDL_CASES:
                schema_case(True, case=ddl_case)
            if not schema_recovery_only and ddl_case in (None, *DROP_TABLE_DDL_CASES):
                from metadata_drop_sql_cases import exercise as exercise_drop
                exercise_drop(binary, endpoint, store, root, schema, run, object_path, query, client,
                              frontend, reads_drained, new_ddl_client, faults, restart_ddl_frontend,
                              fixture, case=ddl_case)
            if (not schema_recovery_only or create_recovery_only) and ddl_case in (None, *CREATE_TABLE_DDL_CASES):
                from metadata_create_sql_cases import exercise as exercise_create
                exercise_create(binary, endpoint, store, root, schema, run, query, client, new_ddl_client,
                                faults, restart_ddl_frontend, restart_metadata, restart_master, reads_drained,
                                case=ddl_case, recovery_only=create_recovery_only)
            partition = None
            if real_hdfs and ddl_case in (None, 'real_partition_recovery'):
                from metadata_partition_sql_cases import exercise as exercise_partition
                independent_source()
                partition = exercise_partition(binary, endpoint, store, root, fixture, run, query, client,
                                               new_ddl_client, faults, restart_metadata,
                                               dict(zip(worker_endpoints, workers)), replace_worker)
            (root / 'result.json').write_text(json.dumps({'status': 'passed', 'sql_ddl': True, 'case': ddl_case,
                'schema_recovery_only': schema_recovery_only, 'create_recovery_only': create_recovery_only,
                'real_hadoop': real_hdfs, 'identity_partition': partition}, indent=2) + '\n')
            print('PASS SQL DDL', ddl_case or ('CREATE recovery' if create_recovery_only else
                                             'Schema recovery' if schema_recovery_only else 'full workflow'))
            return
        insert = 'INSERT INTO business.orders SELECT user_id,amount FROM business.input'
        assert query('SELECT COUNT(*) FROM business.orders') == [['0']]
        if read_write_case in (None, 'insert_explain_admission'):
            from iceberg_read_cases import check_basic_read_case
            check_basic_read_case('insert_explain_admission', query=query, failed=failed, location=location,
                                  first=first, faults=faults)
            if read_write_case is not None:
                return
        losing_attempt = not shared_reads and real_hdfs and read_write_case in (
            None, 'losing_attempt_cleanup_after_restart',
        )
        if read_write_case == 'losing_attempt_cleanup_after_restart' and not real_hdfs:
            raise ValueError('Losing-attempt restart requires the real HDFS workflow')
        loser_path = None
        if losing_attempt:
            faults['lose_closed_attempt'] = True
        if read_write_case == 'hdfs_result_disk_replacement':
            write_id = 'a104725958554e2cb6315acc2f5d280d'
            query(f"SET lemo.query_write_operation_id = '{write_id}'")
        query(insert)
        assert client.tags == ['INSERT 0 3'] and oracle() == bag
        if read_write_case == 'hdfs_result_disk_replacement':
            query('RESET lemo.query_write_operation_id')
            lookup = f"SELECT pg_catalog.lemo_write_receipt('{write_id}')"
            inserted = query(lookup)
            assert json.loads(inserted[0][0])['state'] == 'committed'
        assert_native_table_handoff(root / 'master')
        if losing_attempt:
            loser = faults.pop('closed_loser')
            try:
                assert fixture.delete_entered.wait(10), 'closed losing Attempt was not reclaimed'
                with sqlite3.connect(store / 'catalog.db') as db:
                    assert db.execute('SELECT closed,discarded FROM ice_write_attempts WHERE path=?',
                                      (loser.file.path,)).fetchone() == (1, 1)
                    assert db.execute('SELECT done FROM ice_aborted_gc WHERE path=?',
                                      (loser.file.path,)).fetchone() == (0,)
                    assert db.execute("SELECT state FROM ice_operations WHERE operation=?",
                                      (loser.write.operation,)).fetchone() == ('committed',)
                    winner = db.execute('SELECT path FROM ice_write_attempts WHERE operation=? AND discarded=0 AND closed=1',
                                        (loser.write.operation,)).fetchone()[0]
                    assert winner.rsplit('-attempt-', 1)[0] == loser.file.path.rsplit('-attempt-', 1)[0]
                service.kill()
                service.wait(timeout=10)
                master.kill()
                master.wait(timeout=10)
                coordinator_args[2] = master_ep
                master, _ = start(coordinator_args, 'coordinator', coordinator_env)
            finally:
                fixture.pause_delete_path = None
                fixture.delete_release.set()
            service, _ = start([metadata, endpoint, store], 'metadata', child_env)
            deadline = time.monotonic() + 10
            while True:
                with sqlite3.connect(store / 'catalog.db') as db:
                    done = db.execute('SELECT done FROM ice_aborted_gc WHERE path=?', (loser.file.path,)).fetchone()
                if done == (1,):
                    break
                assert time.monotonic() < deadline, 'restarted TM did not finish losing Attempt cleanup'
                time.sleep(.05)
            fixture.delete_entered.clear()
            fixture.delete_release.clear()
            loser_path = '/' + loser.file.path.split('/', 3)[3]
            assert any(entry['path'] == loser_path and entry['operation'] == ['GETFILESTATUS']
                       and entry['delivered_status'] == 404 for entry in fixture.access)
            assert [task.file.file_path for task in StaticTable.from_metadata(location()).scan().plan_files()] == [winner]
            assert oracle() == bag
            if read_write_case == 'losing_attempt_cleanup_after_restart':
                return
        reads_drained()
        after_first = location()
        if shared_reads:
            assert shared_family in ('cow', 'basic:seeded', 'basic:range')
            run_shared_reads()
            return
        if read_write_case in (None, 'initial_append_and_snapshot'):
            md = json.loads(object_path(after_first).read_text())
            assert md['format-version'] == 2 and md['current-snapshot-id'] > 0
            assert md['current-snapshot-id'] != 2  # Native snapshot identity is not Catalog revision.
            assert md['snapshots'][-1]['manifest-list'].endswith('.avro')
            assert query('SELECT COUNT(*) FROM business.orders') == [['3']]
            if read_write_case is not None:
                return
        if read_write_case in (None, 'out_of_range_pruning'):
            from iceberg_read_cases import check_basic_read_case
            check_basic_read_case('out_of_range_pruning', query=query, failed=failed, location=location,
                                  first=first, faults=faults)
            if read_write_case is not None:
                return
        if read_write_case in (None, 'matching_key_read'):
            from iceberg_read_cases import check_basic_read_case
            check_basic_read_case('matching_key_read', query=query, failed=failed, location=location,
                                  first=first, faults=faults)
            if read_write_case is not None:
                return
        expected = bag.copy()
        if read_write_case in (None, 'prepared_filtered_append', 'prepared_empty_append'):
            query('PREPARE filtered(bigint) AS ' + insert + ' WHERE user_id>$1')
            sql = 'EXECUTE filtered(1)'
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description is None, (sql, rows, errors, description)
            expected = bag + Counter([(2, None)])
            assert client.tags == ['INSERT 0 1'] and oracle() == expected
            if read_write_case == 'prepared_filtered_append':
                return
            before_empty_insert = location()
            rows, errors, description, _ = client.query('EXECUTE filtered(100)')
            assert not errors and rows == [] and description is None, (rows, errors, description)
            assert client.tags == ['INSERT 0 0'] and location() == before_empty_insert and oracle() == expected
            if read_write_case == 'prepared_empty_append':
                return
        if read_write_case in (None, 'publication_receipt_replay', 'publication_receipt_without_manifest',
                               'hdfs_metadata_footer_reads'):
            faults['drop'] = True
            query(insert)
            expected += bag
            assert faults['lost'] and client.tags == ['INSERT 0 3'] and oracle() == expected
            op = query('SHOW lemo.session_last_write_operation')[0][0]
            journal = write_job(op)
            paths = selected_paths(journal)
            assert paths and all(object_path(path).is_file() for path in paths), 'closed candidate is not durable'
            assert not list((root / 'master/metadata-writes').rglob('*.parquet')), 'Master staged table payload'
            assert not list((root / 'master').glob('**/final-input/**/*.parquet')), 'Master downloaded table payload'
            before = location()
            assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, journal])
            assert location() == before and oracle() == expected
            if read_write_case == 'publication_receipt_replay':
                return
        if real_hdfs and read_write_case in (None, 'parallel_publication_restart'):
            # Hold A after the DataNode closed its new metadata JSON, before its
            # SQLite publication. B must publish while that HDFS reply is held.
            run([binary, 'metadata-create', endpoint, 'local.default.concurrent_orders',
                 'create-concurrent-orders', schema])
            run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                 '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'concurrent_orders', '--frontend-pg-binding-source', 'concurrent_orders'])
            pending = []
            for statement in (insert, insert.replace('business.orders', 'business.concurrent_orders')):
                faults['fail'] = 'CommitWrite'
                failed(statement, '08007')
                faults['fail'] = None
                pending.append(faults.pop('held_write'))
            write_a, write_b = pending
            before_a = location()
            with sqlite3.connect(store / 'catalog.db') as db:
                before_b = db.execute("SELECT metadata FROM ice_tables WHERE name='concurrent_orders'").fetchone()[0]
            fixture.pause_metadata_prefix = '/' + before_a.split('/', 3)[3].rsplit('/', 1)[0] + '/'
            with channel(endpoint) as connection, ThreadPoolExecutor(max_workers=1) as executor:
                held = executor.submit(metadata_rpc, connection, 'Metadata', 'CommitWrite', write_a)
                try:
                    assert fixture.metadata_create_entered.wait(5), 'A did not reach the publication gate'
                    assert location() == before_a
                    result_b = metadata_rpc(connection, 'Metadata', 'CommitWrite', write_b)
                    assert result_b.metadata != before_b and not fixture.metadata_create_release.is_set()
                    assert location() == before_a
                    service.kill()
                    service.wait(timeout=10)
                    try:
                        held.result()
                    except grpc.RpcError:
                        pass
                    else:
                        raise AssertionError('pre-publication crash returned a successful commit')
                finally:
                    fixture.pause_metadata_prefix = None
                    fixture.metadata_create_release.set()
            service, _ = start([metadata, endpoint, store], 'metadata', child_env)
            assert location() == before_a
            # A hard restart must not reuse a gRPC subchannel from the killed server.
            with grpc.insecure_channel(endpoint, options=(*OPTIONS, ('grpc.use_local_subchannel_pool', 1))) as connection:
                assert metadata_rpc(connection, 'Metadata', 'WriteStatus', write_a).state == 'ready'
                result_a = metadata_rpc(connection, 'Metadata', 'CommitWrite', write_a)
                assert metadata_rpc(connection, 'Metadata', 'CommitWrite', write_a).metadata == result_a.metadata
                assert metadata_rpc(connection, 'Metadata', 'CommitWrite', write_b).metadata == result_b.metadata
            expected += bag
            assert location() == result_a.metadata and oracle() == expected
            assert query('SELECT COUNT(*) FROM business.concurrent_orders') == [['3']]
            if read_write_case is not None:
                return
        if not real_hdfs and read_write_case in (None, 'publication_receipt_without_manifest'):
            handoff = store/'write-handoffs'/(op+'.pb')
            saved = catalog_handoff(op)
            assert saved.files and handoff.is_file()
            service.kill()
            service.wait(timeout=10)
            os.utime(handoff, (1, 1))
            proxy.connection.close()
            service, _ = start([metadata, endpoint, store], 'metadata', child_env)
            # Drop the test proxy's subchannel for the killed service.
            proxy.connection = grpc.insecure_channel(endpoint, options=(*OPTIONS, ('grpc.use_local_subchannel_pool', 1)))
            deadline = time.monotonic()+10
            while handoff.exists():
                assert time.monotonic()<deadline, 'terminal handoff not collected'
                time.sleep(.05)
            compacted = catalog_handoff(op)
            assert compacted.write == saved.write and not compacted.files
            with channel(endpoint) as peer:
                metadata_rpc(peer,'Metadata','SaveWriteHandoff',saved)
                assert not handoff.exists(), 'late request recreated a terminal handoff'
                saved.files[0].path += '.changed'
                try:
                    metadata_rpc(peer,'Metadata','SaveWriteHandoff',saved)
                except grpc.RpcError as error:
                    assert 'compacted write handoff changed' in error.details(), error
                else:
                    raise AssertionError('compacted selection was mutable')
            # Receipt confirmation must not read an unrelated manifest list.
            # Restore the owned fixture bytes before doing a real table read.
            current_md = json.loads(object_path(before).read_text())
            manifest = object_path(current_md['snapshots'][-1]['manifest-list'])
            hidden = manifest.with_name(manifest.name + '.receipt-test-held')
            manifest.rename(hidden)
            try:
                assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, journal])
                assert location() == before
            finally:
                hidden.rename(manifest)
            assert oracle() == expected
            if read_write_case is not None:
                return
        for failure_case, method in (
            ('begin_write_interruption', 'BeginWrite'),
            ('seal_write_interruption', 'SealWrite'),
            ('commit_write_interruption', 'CommitWrite'),
        ):
            if read_write_case not in (None, failure_case):
                continue
            faults['fail'] = method
            before = location()
            failed(insert, '08007')
            if method == 'CommitWrite':
                assert faults['fail'] == method, 'Commit gate did not remain armed through retry'
                faults['fail'] = None
            assert faults['fail'] is None and location() == before
            op = query('SHOW lemo.session_last_write_operation')[0][0]
            pending = write_job(op)
            deadline = time.monotonic() + 10
            while not consumers_drained(rpc(master_ep, 6, 'LEMO_CLUSTER 1 diagnostics')):
                assert time.monotonic() < deadline, 'failed Query was not released'
                time.sleep(.02)
            if read_write_case is not None:
                reads_drained()
                master.kill()
                master.wait(timeout=10)
                (root / 'master').rename(root / 'retired-write-master')
                handoff = store/'write-handoffs'/(op+'.pb')
                service.kill()
                service.wait(timeout=10)
                os.utime(handoff, (1, 1))
                proxy.connection.close()
                service, _ = start([metadata, endpoint, store], 'metadata', child_env)
                # Drop the test proxy's subchannel for the killed service.
                proxy.connection = grpc.insecure_channel(endpoint, options=(*OPTIONS, ('grpc.use_local_subchannel_pool', 1)))
                assert handoff.exists(), 'expired age alone removed an unresolved operation'
                coordinator_args[2] = master_ep
                master, _ = start(coordinator_args, 'coordinator', coordinator_env)
            if method == 'BeginWrite':
                assert not catalog_handoff(op).files, 'tasks ran before durable begin'
                result = subprocess.run([str(binary), 'metadata-resume-job', endpoint, str(pending)], capture_output=True, timeout=40)
                assert result.returncode != 0, 'resume recomputed missing selection'
                # The rejected begin did not create a server-side operation.
                with channel(endpoint) as peer:
                    metadata_rpc(peer, 'Metadata', 'BeginWrite', catalog_handoff(op).write)
                run([binary, 'metadata-abort-job', endpoint, pending])
                continue
            selected = selected_paths(pending)
            assert selected and all(object_path(path).is_file() for path in selected), 'candidate depends on released Query'
            reuse = child_env.get('LEMO_METADATA_VALIDATION_REUSE_ENABLED') != '0'
            if method == 'CommitWrite' and reuse:
                # Ready survives service restart; damaged proof and changed immutable
                # objects must reject before any table-head publication.
                records = list((store / 'validated-writes').glob('*.txt'))
                proof = next(p for p in records if shlex.split(p.read_text().splitlines()[1])[0] == selected[0])
                artifact = proof.parent / shlex.split(proof.read_text().splitlines()[0])[3]
                original = artifact.read_bytes()
                artifact.chmod(0o600)
                artifact.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
                result = subprocess.run([str(binary), 'metadata-resume-job', endpoint, str(pending)], capture_output=True, timeout=40)
                assert result.returncode != 0 and location() == before, 'corrupt validation material was accepted'
                artifact.write_bytes(original)
                artifact.chmod(0o444)
                if not real_hdfs:
                    candidate = object_path(selected[0])
                    stat = candidate.stat()
                    os.utime(candidate, ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
                    result = subprocess.run([str(binary), 'metadata-resume-job', endpoint, str(pending)], capture_output=True, timeout=40)
                    assert result.returncode != 0 and location() == before, 'changed sealed file was accepted'
                    os.utime(candidate, ns=(stat.st_atime_ns, stat.st_mtime_ns))
                service.terminate()
                service.wait(timeout=10)
                service, _ = start([metadata, endpoint, store], 'metadata', child_env)
                assert proof.is_file() and artifact.is_file(), 'startup removed Ready recovery material'
                with sqlite3.connect(store / 'catalog.db') as db:
                    payload, = db.execute('SELECT payload FROM ice_operations WHERE operation=?', (op,)).fetchone()
                seal_log = store / 'sealed-writes' / (hashlib.sha256(payload.encode()).hexdigest() + '.txt')
                assert seal_log.is_file(), 'startup removed the Ready seal log'
                # A directory at the operation's private temporary path makes the
                # first cleanup fail while the valid Avro remains usable for Commit.
                blocked = artifact.with_suffix('.avro.tmp')
                blocked.mkdir()
            request_begin = len(fixture.requests) if fixture else 0
            assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, pending])
            if method == 'CommitWrite' and reuse:
                reads = [q for verb, path, q in fixture.requests[request_begin:]
                         if verb == 'GET' and '/data/' in path and q.get('op') == ['OPEN']
                         and q.get('user.name') == ['metadata-user']]
                assert not reads, 'Ready recovery downloaded already verified data footers'
                assert seal_log.is_file() and blocked.is_dir(), 'first cleanup left no pending seal record'
                committed_head = location()
                assert committed_head != before
                assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, pending])
                assert seal_log.is_file() and location() == committed_head
                with sqlite3.connect(store / 'catalog.db') as db:
                    state, record = db.execute('SELECT state,selected FROM ice_operations WHERE operation=?', (op,)).fetchone()
                assert state == 'committed' and record.startswith('seal_log_v1 '), (state, record)
                blocked.rmdir()
                if os.geteuid() != 0:  # root bypasses Unix directory permissions.
                    # An inaccessible optional cache cannot prevent serving a committed
                    # table. The original cleanup record remains available for retry.
                    service.terminate()
                    service.wait(timeout=10)
                    directory = artifact.parent
                    mode = directory.stat().st_mode & 0o777
                    directory.chmod(0)
                    try:
                        service, _ = start([metadata, endpoint, store], 'metadata', child_env)
                        run([binary, 'metadata-describe', endpoint, 'local.default.orders'])
                    finally:
                        directory.chmod(mode)
                    assert seal_log.is_file(), 'startup discarded the pending cleanup with an unreadable cache'
                service.terminate()
                service.wait(timeout=10)
                service, _ = start([metadata, endpoint, store], 'metadata', child_env)
                assert not any(path.exists() for path in (seal_log, proof, artifact)), 'startup did not finish cleanup'
                with sqlite3.connect(store / 'catalog.db') as db:
                    state, record = db.execute('SELECT state,selected FROM ice_operations WHERE operation=?', (op,)).fetchone()
                assert state == 'committed' and record.startswith('seal_summary_v1 '), (state, record)
                assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, pending])
                assert location() == committed_head
            expected += bag
            assert oracle() == expected
            if method == 'CommitWrite' and reuse:
                # Reconnect the Master's cached read channel after the deliberate
                # service restart. Never retry an unknown INSERT as a new SQL.
                deadline = time.monotonic() + 10
                while True:
                    rows, errors, _, _ = client.query('SELECT COUNT(*) FROM business.orders')
                    if not errors:
                        assert rows == [[str(sum(expected.values()))]]
                        break
                    assert errors[0]['C'] == '08006' and time.monotonic() < deadline, errors
                    time.sleep(.05)
        if read_write_case in ('begin_write_interruption', 'seal_write_interruption', 'commit_write_interruption'):
            return
        if read_write_case in (None, 'historical_snapshot_after_self_append'):
            query('INSERT INTO business.orders SELECT user_id,amount FROM business.orders WHERE user_id=2')
            expected += Counter({row: n for row, n in expected.items() if row[0] == 2})
            assert oracle() == expected
            # Historical metadata remains independently readable after later commits.
            assert Counter((r['user_id'], r['amount']) for r in
                           StaticTable.from_metadata(after_first).scan().to_arrow().to_pylist()) == bag
            if read_write_case == 'historical_snapshot_after_self_append':
                return
        if read_write_case in (None, 'read_write_transaction_rejection'):
            from iceberg_read_cases import check_basic_read_case
            check_basic_read_case('read_write_transaction_rejection', query=query, failed=failed, location=location,
                                  first=first, faults=faults)
            if read_write_case == 'read_write_transaction_rejection':
                return
        if read_write_case in (None, 'repeat_portal_execute'):
            # The same Portal confirms one operation on repeated Execute.
            client.socket.sendall(packet(b'P', b'once\0' + insert.encode() + b'\0' + struct.pack('!H', 0)) +
                                  packet(b'B', b'once_portal\0once\0' + struct.pack('!HHH', 0, 0, 0)) +
                                  packet(b'E', b'once_portal\0' + struct.pack('!I', 1)) + packet(b'H'))
            _, errors, _, kind = client.read_until(b's')
            assert not errors and kind == b'C' and client.tags == ['INSERT 0 3']
            before = location()
            client.socket.sendall(packet(b'E', b'once_portal\0' + struct.pack('!I', 0)) + packet(b'H'))
            _, errors, _, kind = client.read_until(b's')
            assert not errors and kind == b'C' and location() == before
            client.socket.sendall(packet(b'S'))
            client.read_until(b'Z')
            expected += bag
            assert oracle() == expected
            if read_write_case == 'repeat_portal_execute':
                return
        rewrite = None
        if fixture and read_write_case == 'hdfs_result_disk_replacement':
            import pyarrow.parquet as parquet
            faults['stage_offline'] = True
            _, errors, _, _ = client.query('CREATE ROLE not_committed')
            assert errors and 'Catalog unavailable before PG commit' in errors[0]['M'], errors
            faults['stage_offline'] = False
            faults['lose_projection_publish'] = True
            query("SET DateStyle='SQL, DMY'")
            query("CREATE ROLE ddl_owner LOGIN VALID UNTIL '2037-01-31 12:00:00+00'")
            expiry = query("SELECT extract(epoch FROM rolvaliduntil) FROM pg_roles WHERE rolname='ddl_owner'")
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.lemo_write_receipt(text) FROM PUBLIC')
            query('CREATE VIEW business.v_first AS SELECT user_id FROM business.orders')
            query('CREATE VIEW business.v_base AS SELECT user_id FROM business.orders')
            query('CREATE OR REPLACE VIEW business.v_first AS SELECT user_id FROM business.v_base')
            _, cycle_errors, _, _ = client.query('CREATE OR REPLACE VIEW business.v_first AS SELECT user_id FROM business.v_first')
            assert cycle_errors and cycle_errors[0]['C']=='0A000' and 'cyclic view' in cycle_errors[0]['M'], cycle_errors
            assert 'lose_projection_publish' not in faults
            query('CREATE ROLE warehouse_readers')
            query('GRANT warehouse_readers TO ddl_owner')
            query('GRANT USAGE ON SCHEMA business TO warehouse_readers')
            query('GRANT SELECT ON business.orders TO warehouse_readers')
            query('REVOKE SELECT ON business.orders FROM warehouse_readers')
            query('CREATE ROLE grantor_role')
            query('GRANT USAGE ON SCHEMA business TO grantor_role')
            query('GRANT SELECT ON business.orders TO grantor_role WITH GRANT OPTION')
            query('SET ROLE grantor_role')
            query('GRANT SELECT(user_id) ON business.orders TO warehouse_readers')
            query('RESET ROLE')
            query('REVOKE USAGE ON SCHEMA business FROM grantor_role')
            query('ALTER DEFAULT PRIVILEGES IN SCHEMA business GRANT SELECT ON TABLES TO warehouse_readers')
            query('BEGIN')
            query('CREATE ROLE rolled_back')
            query('ROLLBACK')
            blocked, resume = faults['publish_gate'] = Event(), Event()
            with ThreadPoolExecutor(max_workers=1) as executor:
                alteration = executor.submit(query,'ALTER TABLE business.orders ADD COLUMN replacement_note text')
                try:
                    assert blocked.wait(4), 'background DDL acknowledgment did not check Catalog visibility'
                    with sqlite3.connect(store/'catalog.db') as db:
                        assert db.execute('SELECT count(*) FROM ice_schema_clients WHERE acknowledged=0').fetchone()[0]
                finally:
                    resume.set()
                alteration.result()
            del faults['publish_gate']
            receipts = query('SELECT pg_catalog.lemo_ddl_status()')
            assert json.loads(receipts[0][0])[0]['outcome'] == 'applied'
            assert (store/'frontend/current').is_file()
            journals = store / 'result-journals'
            prior = set(journals.glob('master-*/q-*.pb'))
            query('SET lemo.query_partitions=3')
            rows = query('SELECT user_id,amount FROM business.orders')
            assert Counter((None if key is None else int(key), None if amount is None else Decimal(amount))
                           for key, amount in rows) == expected
            reads_drained()
            history, = set(journals.glob('master-*/q-*.pb')) - prior
            query_id = history.stem[2:]
            repeated = query('SELECT user_id,amount FROM business.orders')
            assert Counter(map(tuple, repeated)) == Counter(map(tuple, rows))
            reads_drained()
            assert list(journals.glob('worker-*/a-*.pb'))
            assert not (root / 'master/result-history').exists()
            for directory in (root/'master',root/'worker-0',root/'worker-1'):
                assert {p.name for p in directory.iterdir()} == {'logs','tmp'}, directory
                assert len(list((directory/'tmp').glob('lemo-io-*'))) == 1
            assert {p.name for p in store.parent.iterdir()} == {'data','tmp'}
            assert (store.parent/'tmp/endpoint').is_file()
            restart_ddl_frontend('crash')
            frontend.rename(root / 'retired-frontend')
            for n in range(len(workers)):
                assert not (root / f'worker-{n}/retained-results').exists()
            for process in [master, *workers]:
                process.kill()
                process.wait(timeout=10)
            for folder in ['master', *(f'worker-{n}' for n in range(len(workers)))]:
                (root / folder).rename(root / ('retired-' + folder))
            # Stop the last owner before discarding all disposable directories.
            proxy.connection.close()
            service.kill()
            service.wait(timeout=10)
            (store.parent / 'tmp').rename(root / 'retired-metadata-tmp')
            service, recovered = start([metadata, endpoint, store], 'metadata', child_env)
            assert recovered == endpoint and (store.parent / 'tmp/endpoint').is_file()
            proxy.connection = channel(endpoint)
            grpc.channel_ready_future(proxy.connection).result(timeout=5)
            coordinator_args[2] = master_ep
            from grpc_transport import message_class, method_descriptor
            faults['restore_pages'] = []
            faults['repeat_cursor'] = True
            failed_restore = subprocess.run(list(map(str, coordinator_args)), env=coordinator_env,
                                            capture_output=True, text=True, timeout=20)
            assert failed_restore.returncode != 0 and 'unordered Catalog result page' in (
                failed_restore.stdout + failed_restore.stderr), failed_restore
            assert 'repeat_cursor' not in faults
            faults['restore_pages'].clear()
            expected_keys = sorted(path.stem for path in journals.glob('*/*.pb'))
            entered, released = faults['hold_restore'] = Event(), Event()
            with ThreadPoolExecutor(max_workers=1) as executor:
                restart = executor.submit(start,coordinator_args,'coordinator',coordinator_env)
                try:
                    assert entered.wait(12), 'Master never reached result recovery'
                    with channel(master_ep) as connection:
                        for method in ('Members','QueryStatus','WaitQuery','ReleaseQuery','FetchBatch'):
                            request = message_class(method_descriptor('Cluster', method).input_type)()
                            if method != 'Members':
                                request.request_id = query_id
                            try:
                                metadata_rpc(connection,'Cluster',method,request,timeout=2)
                            except grpc.RpcError as error:
                                assert error.code()==grpc.StatusCode.UNAVAILABLE and 'restoring result' in error.details(), error
                            else:
                                raise AssertionError('premature '+method)
                finally:
                    released.set()
                master, address = restart.result()
            assert address == master_ep
            for n, endpoint_before in enumerate(worker_endpoints):
                workers[n], address = start([binary, 'worker', master_ep, endpoint_before,
                    root / f'worker-{n}'], 'worker', worker_env)
                assert address == endpoint_before
            deadline = time.monotonic() + 15
            while run([binary, 'cluster-members', master_ep]).count(' alive ') != len(workers):
                assert time.monotonic() < deadline
                time.sleep(.05)
            pages = faults.pop('restore_pages')
            assert all(len(names) <= 1 for _, _, names in pages), pages
            assert sorted(key for _, _, names in pages for key in names) == expected_keys, pages
            for role in ('master', 'worker'):
                counts = Counter(address for kind, address, names in pages if kind == role and names)
                assert counts and max(counts.values()) > 1, pages
            path = root / 'reopened.parquet'
            run([binary, 'cluster-result', master_ep, query_id, path])
            table = parquet.read_table(path)
            assert Counter(zip(table.column(0).to_pylist(), table.column(1).to_pylist())) == expected
            # A replacement PG disk gets only its own configuration.
            frontend.mkdir(mode=0o700)
            shutil.copytree(root/'retired-frontend/conf',frontend/'conf')
            saved_revision = (store/'frontend/current').read_bytes()
            password = frontend/'conf/pg-password'
            original = password.read_bytes()
            password.chmod(0o644)
            insecure = subprocess.run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py',
                                       'start', frontend], capture_output=True, text=True, timeout=10)
            assert insecure.returncode and '0600' in insecure.stderr and not (frontend / 'tmp').exists()
            password.chmod(0o600)
            password.write_bytes(b'wrong-cluster-key\n')
            failed_start = subprocess.run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py',
                                           'start', frontend], capture_output=True, text=True, timeout=45)
            assert failed_start.returncode and 'PG projection authentication failed' in failed_start.stderr, failed_start.stderr
            assert (store/'frontend/current').read_bytes() == saved_revision
            password.write_bytes(original)
            pg_logs = frontend/'logs'
            assert {p.name for p in frontend.iterdir()} == {'conf','tmp','logs'}
            for i in range(27):
                old = pg_logs/f'pg-20250101-0000{i:02d}.log'
                old.write_text('prior rotation')
                os.utime(old,(time.time()-300,time.time()-300))
            stale = pg_logs/'pg-20240101-000000.log'
            stale.write_text('expired')
            os.utime(stale,(1,1))
            (pg_logs/'user.log').write_text('keep')
            (pg_logs/'pg-20240101-000001.log').symlink_to('user.log')
            # initdb or retirement killed before completing the private tree.
            partial = frontend/'tmp/.lemo-pg-staging/data'
            partial.mkdir()
            (partial/'PG_VERSION').write_text('17')
            with (frontend/'tmp/frontend.lock').open('a') as guard:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                concurrent = subprocess.run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py',
                                             'start', frontend], capture_output=True, text=True, timeout=45)
                assert concurrent.returncode and 'BlockingIOError' in concurrent.stderr, concurrent.stderr
                assert (partial/'PG_VERSION').is_file()
            restart_ddl_frontend('start')
            assert not partial.exists()
            deadline = time.monotonic()+12
            while stale.exists() or len(list(pg_logs.glob('pg-20250101-*.log')))>23:
                assert time.monotonic()<deadline, list(pg_logs.iterdir())
                time.sleep(.05)
            assert (pg_logs/'pg-20240101-000001.log').is_symlink() and (pg_logs/'user.log').read_text()=='keep'
            assert query("SHOW log_rotation_size")==[['8MB']]
            assert (frontend/'tmp/data/PG_VERSION').is_file()
            # Interrupted startup after installing the HBA but before reload.
            client.close()
            (frontend/'tmp/data/.lemo-ready').unlink()
            restart_ddl_frontend('start')
            assert (frontend/'tmp/data/.lemo-ready').exists() and not (frontend/'tmp/data/pg_hba.ready').exists()
            assert query('SELECT pg_catalog.lemo_ddl_status()') == receipts
            assert query(lookup) == inserted
            assert query("SELECT extract(epoch FROM rolvaliduntil) FROM pg_roles WHERE rolname='ddl_owner'") == expiry
            assert len(query('SELECT * FROM business.v_first')) == sum(expected.values())
            assert query("SELECT rolname FROM pg_roles WHERE rolname IN ('rolled_back','not_committed')") == []
            query('SET ROLE grantor_role')
            failed('SELECT user_id FROM business.orders','42501')
            query('RESET ROLE')
            assert query("SELECT grantor FROM information_schema.column_privileges WHERE table_schema='business' "
                         "AND table_name='orders' AND column_name='user_id' AND grantee='warehouse_readers' "
                         "AND privilege_type='SELECT'") == [['grantor_role']]
            query('CREATE VIEW business.after_rebuild AS SELECT user_id FROM business.orders')
            query('SET ROLE ddl_owner')
            assert len(query('SELECT * FROM business.after_rebuild')) == sum(expected.values())
            failed(lookup,'42501')
            assert len(query('SELECT user_id FROM business.orders')) == sum(expected.values())
            failed('SELECT amount FROM business.orders','42501')
            query('RESET ROLE')
            assert query('SELECT COUNT(*) FROM business.orders') == [[str(sum(expected.values()))]]
            return

        if fixture and read_write_case in (None, 'hdfs_direct_io'):
            # A separately selected direct-I/O case must perform a nonempty
            # production read before checking the Worker's HDFS request identity.
            request_begin = len(fixture.requests)
            observed = query('SELECT user_id,amount FROM business.orders')
            assert Counter((None if key is None else int(key), None if amount is None else Decimal(amount))
                           for key, amount in observed) == expected, observed
            assert location().startswith('hdfs://warehouse/tables/')
            if not real_hdfs:
                writes = [q for method, path, q in fixture.requests[request_begin:]
                          if method == 'PUT' and path.startswith('/tables-query-results/') and path.endswith('.parquet')]
                assert writes and all(q.get('user.name') == ['worker-reader'] for q in writes), 'missing Worker result upload'
            assert any(method == 'GET' and path.startswith('/tables/') and path.endswith('.parquet')
                       and q.get('user.name') == ['worker-reader'] for method, path, q in fixture.requests), 'Worker did not read HDFS directly'
            data_writes = [(path, q) for method, path, q in fixture.requests if method == 'PUT' and '/data/' in path]
            assert data_writes and all(q.get('user.name') == ['worker-reader'] for _, q in data_writes), 'table payload was uploaded by TM/Master'
            assert all(q.get('user.name') == ['metadata-user'] for method, path, q in fixture.requests
                       if method == 'PUT' and path.startswith('/tables/') and '/data/' not in path), 'Worker wrote format metadata'
            if read_write_case is not None:
                return

        if fixture and read_write_case in (None, 'hdfs_upload_cancel'):
            # Cancel while the actual data file is closed but CREATE's reply is
            # still held. Worker execution must drain before the gate is opened.
            run([binary, 'metadata-create', endpoint, 'local.default.cancel_orders', 'create-cancel-orders', schema])
            run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                 '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'cancel_orders', '--frontend-pg-binding-source', 'cancel_orders'])
            cancel_insert = insert.replace('business.orders', 'business.cancel_orders')
            faults['lose_abort_reply'] = True
            fixture.pause_create = True
            fixture.create_entered.clear(); fixture.create_release.clear()
            before_cancel = location('cancel_orders')
            try:
                client.socket.sendall(packet(b'Q', cancel_insert.encode() + b'\0'))
                assert fixture.create_entered.wait(10), 'Worker never entered CREATE gate'
                client.cancel()
                rows, errors, _, _ = client.read_until(b'Z')
                # PG deliberately reports interrupted writes as outcome unknown; Query cancellation is checked separately.
                assert errors and errors[0]['C'] == '08007' and 'operation=' in errors[0]['M'] and not rows, errors
                deadline = time.monotonic() + 10
                while True:
                    capacities = [json.loads(run([binary.parent / 'worker_server_fixture', 'capacity', ep]))
                                  for ep in worker_endpoints]
                    if all(c['running'] == 0 and c['queued'] == 0 for c in capacities):
                        break
                    assert time.monotonic() < deadline, ('cancel did not drain Worker upload', capacities)
                    time.sleep(.02)
                assert not fixture.create_release.is_set() and location('cancel_orders') == before_cancel
            finally:
                fixture.pause_create = False
                fixture.create_release.set()
            cancelled_op = query('SHOW lemo.session_last_write_operation')[0][0]
            deadline = time.monotonic() + 10
            while True:
                replays = [payload for op, payload in abort_requests if op == cancelled_op]
                if len(replays) >= 2:
                    break
                assert time.monotonic() < deadline, ('write abort was not replayed', abort_requests)
                time.sleep(.02)
            assert len(replays) == 2 and replays[0] == replays[1], 'write abort changed operation identity'
            with sqlite3.connect(store / 'catalog.db') as db:
                assert db.execute('SELECT state FROM ice_operations WHERE operation=?', (cancelled_op,)).fetchone() == ('aborted',)
                table_id, = db.execute("SELECT table_id FROM ice_tables WHERE name='cancel_orders'").fetchone()
            assert 'retained' in run([binary, 'metadata-drop', endpoint, 'local.default.cancel_orders',
                                      'drop-cancel-orders', table_id, before_cancel, 'retain'])
            if read_write_case is not None:
                return

        if fixture and read_write_case in (None, 'hdfs_metadata_footer_reads'):
            # TM may read header/footer only, even for tiny files. It must never
            # use ParquetFileReader tail-prefetch to accidentally download row data.
            with sqlite3.connect(store / 'catalog.db') as db:
                reaped_files = dict(db.execute(
                    'SELECT o.path, o.bytes FROM ice_aborted_gc g JOIN ice_objects o '
                    'ON o.catalog=g.catalog AND o.path=g.path WHERE g.done=1'
                ))
            metadata_ranges = 0
            for method, path, q in fixture.requests:
                if method != 'GET' or q.get('op') != ['OPEN'] or q.get('user.name') != ['metadata-user'] or '/data/' not in path:
                    continue
                if path == loser_path:
                    continue  # The proven losing object was read by digest verification during GC.
                uri = 'hdfs://warehouse' + path
                offset, length = int(q['offset'][0]), int(q['length'][0])
                if offset == 0 and reaped_files.get(uri) == length:
                    # GC verifies one full digest before deleting an acknowledged object.
                    del reaped_files[uri]
                    continue
                if real_hdfs:
                    data = object_path(uri).read_bytes()
                    footer_begin = len(data) - 8 - int.from_bytes(data[-8:-4], 'little')
                else:
                    footer_begin = fixture.metadata_parquet_footer_offsets.get(path)
                    assert footer_begin is not None, ('missing footer evidence', path, offset, length)
                assert (offset == 0 and length == 4) or offset >= footer_begin, ('TM read payload', path, offset, length)
                metadata_ranges += 1
            assert metadata_ranges > 0
            if real_hdfs:
                replays = [c for c in metadata_calls if c['replay']]
                assert replays
                for call in replays:
                    rpc_started_ns = call['started_ns']
                    rpc_finished_ns = rpc_started_ns + int(call['elapsed_seconds'] * 1e9)
                    avro_reads = [a for a in fixture.access if rpc_started_ns <= a['started_ns'] < rpc_finished_ns
                                  and a['user'] == ['metadata-user'] and a['path'].endswith('.avro')]
                    assert not avro_reads, 'committed receipt read historical manifests'

            if read_write_case is not None:
                return

        if fixture and read_write_case in (None, 'hdfs_unknown_data_close'):
            fixture.fail_after_create = True
            before = location()
            query(insert)
            expected += bag
            assert oracle() == expected and location() != before
            op = query('SHOW lemo.session_last_write_operation')[0][0]
            assert fixture.uncertain_path and '/data/' + op + '/' in fixture.uncertain_path, 'lost reply belongs to another operation'
            uncertain_uri = 'hdfs://warehouse' + fixture.uncertain_path
            checksum = fixture.path(uncertain_uri).read_bytes()
            current = StaticTable.from_metadata(location())
            visible = {task.file.file_path for task in current.scan().plan_files()}
            assert uncertain_uri not in visible, 'unknown failed Attempt became visible'
            assert fixture.path(uncertain_uri).read_bytes() == checksum
            before = location()
            if real_hdfs:
                fixture.stop_data_node()
                rows, errors, _, _ = client.query('SELECT COUNT(*) FROM business.orders')
                assert errors and not rows and location() == before, 'unavailable HDFS returned a successful read'
                fixture.restart_data_node()
            service.terminate()
            service.wait(timeout=10)
            wrong = dict(child_env, LEMO_METADATA_WAREHOUSE_URI='hdfs://warehouse/other')
            result = subprocess.run([str(metadata), endpoint, str(store.parent)], env=wrong, capture_output=True, timeout=20)
            assert result.returncode != 0 and b'warehouse configuration changed' in result.stderr
            service, _ = start([metadata, endpoint, store], 'metadata', child_env)
            # Restart may invalidate the cached transport's first request. The
            # caller explicitly retries a READ, never an unknown INSERT.
            deadline = time.monotonic() + 10
            while True:
                rows, errors, _, _ = client.query('SELECT COUNT(*) FROM business.orders')
                if not errors:
                    assert rows == [[str(sum(expected.values()))]]
                    break
                assert errors[0]['C'] == '08006' and time.monotonic() < deadline, errors
                time.sleep(.05)
            if read_write_case is not None:
                return

        if fixture and read_write_case in (None, 'hdfs_metadata_output_close'):
            # Native OutputFile closes an exclusive stream. A normal Commit must
            # not preflight or reopen the metadata objects it just published.
            with sqlite3.connect(store / 'catalog.db') as db:
                unchanged = {operation for operation, in db.execute('SELECT operation FROM ice_unchanged_writes')}
            normal_commits = [c for c in metadata_calls if c['method'] == 'CommitWrite' and not c['replay']]
            assert any(call['operation'] not in unchanged for call in normal_commits)
            for call in normal_commits:
                requests = fixture.requests[call['http_request_begin']:call['http_request_end']]
                created = {path for verb, path, q in requests if verb == 'PUT' and '/metadata/' in path
                           and q.get('op') == ['CREATE']}
                if call['operation'] in unchanged:
                    assert not created, ('unchanged receipt created metadata objects', call, created)
                    continue
                assert created, call
                for path in created:
                    operations = [q['op'][0] for verb, p, q in requests if p == path]
                    if child_env.get('LEMO_METADATA_IO_REUSE_ENABLED') != '0':
                        assert operations == ['CREATE', 'CREATE'], ('redundant publication roundtrip', path, operations)
            if read_write_case is not None:
                return

        if fixture and (read_write_case is None or read_write_case.startswith('hdfs_metadata_publish_')):
            # Fault assertions follow HadoopStreams.close error propagation and
            # HdfsWriter's close-before-201. No receipt or object acknowledgement
            # may be inferred from bytes existing after a failed/unknown close.
            faults_to_inject = ('lost',) if real_hdfs else ('close', 'exists', 'lost')
            if read_write_case is not None and read_write_case not in {
                f'hdfs_metadata_publish_{fault}' for fault in faults_to_inject
            }:
                raise ValueError(f'Unavailable HDFS publication fault: {read_write_case}')
            for fault in faults_to_inject:
                if read_write_case not in (None, f'hdfs_metadata_publish_{fault}'):
                    continue
                before = location()
                fixture.metadata_fault_paths.clear()
                fixture.metadata_fault = fault
                try:
                    failed(insert, '08007')
                finally:
                    fixture.metadata_fault = None
                assert location() == before and fixture.metadata_fault_paths
                assert len(fixture.metadata_fault_paths) == len(set(fixture.metadata_fault_paths)), 'unknown metadata CREATE was retried'
                op = query('SHOW lemo.session_last_write_operation')[0][0]
                pending = write_job(op)
                held = {}
                with sqlite3.connect(store / 'catalog.db') as db:
                    for path in fixture.metadata_fault_paths:
                        uri = 'hdfs://warehouse' + path
                        obj = db.execute('SELECT bytes,sha256 FROM ice_objects WHERE operation=? AND path=?', (op, uri)).fetchone()
                        assert obj == (-1, ''), ('failed/unknown close was acknowledged', fault, obj)
                        held[uri] = object_path(uri).read_bytes()
                if fault == 'close' and child_env.get('LEMO_METADATA_VALIDATION_REUSE_ENABLED') != '0':
                    selected = selected_paths(pending)
                    proof = next(p for p in (store / 'validated-writes').glob('*.txt')
                                 if shlex.split(p.read_text().splitlines()[1])[0] == selected[0])
                    artifact = proof.parent / shlex.split(proof.read_text().splitlines()[0])[3]
                    run([binary, 'metadata-abort-job', endpoint, pending])
                    assert not proof.exists() and not artifact.exists(), 'aborted validation material retained'
                    paths = [object_path(path) for path in selected]
                    deadline = time.monotonic() + 10
                    while any(path.exists() for path in paths):
                        assert time.monotonic() < deadline, 'confirmed aborted data not automatically reclaimed'
                        time.sleep(.05)
                    run([binary, 'metadata-reclaim-job', endpoint, pending])
                    for uri, content in held.items():
                        assert object_path(uri).read_bytes() == content, 'unknown metadata was reclaimed'
                    assert location() == before and oracle() == expected
                    continue
                assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, pending])
                expected += bag
                assert oracle() == expected
                visible_md = json.loads(object_path(location()).read_text())
                visible_paths = {location()} | {s['manifest-list'] for s in visible_md.get('snapshots', [])}
                visible_paths |= {m.manifest_path for m in StaticTable.from_metadata(location()).current_snapshot().manifests(StaticTable.from_metadata(location()).io)}
                for uri, content in held.items():
                    assert uri not in visible_paths and object_path(uri).read_bytes() == content
                    requests = [q for verb, path, q in fixture.requests
                                if verb == 'PUT' and path == uri.removeprefix('hdfs://warehouse')]
                    assert len(requests) == 2, 'recovery retried an unknown object URI'
            if read_write_case is not None:
                return

        if fixture and not real_hdfs and read_write_case in (None, 'hdfs_immutable_metadata_validation'):
            # Independent reads retain remote content validation, even though
            # successful writer close does not reopen its own immutable output.
            current_path = object_path(location())
            content = current_path.read_bytes()
            uuid = json.loads(content)['table-uuid']
            changed_uuid = ('1' if uuid[0] != '1' else '2') + uuid[1:]
            modified = content.replace(uuid.encode(), changed_uuid.encode(), 1)
            assert len(modified) == len(content) and json.loads(modified)['table-uuid'] == changed_uuid
            current_path.write_bytes(modified)
            try:
                result = subprocess.run([str(binary), 'metadata-describe', endpoint, 'local.default.orders'],
                                        capture_output=True, timeout=40)
                assert result.returncode != 0 and b'cached immutable HDFS object changed' in result.stderr, result.stderr
            finally:
                current_path.write_bytes(content)
            assert oracle() == expected
            if read_write_case is not None:
                return

        if read_write_case in RANGE_READ_CASES:
            from iceberg_read_cases import check_read_fault_case
            check_read_fault_case(read_write_case, client=client, query=query, reads_drained=reads_drained,
                                  store=store, faults=faults, expected=expected, master_log=current_master_log(),
                                  workers=workers, master_endpoint=master_ep)
            return

        if read_write_case in (None, 'read_execution_abort'):
            from iceberg_read_cases import check_read_fault_case
            check_read_fault_case('read_execution_abort', client=client, query=query, reads_drained=reads_drained,
                                  store=store, faults=faults, expected=expected)
            if read_write_case is not None:
                return

        if read_write_case in (None, 'read_begin_response_loss'):
            from iceberg_read_cases import check_read_fault_case
            check_scope_response_loss(client)
            check_read_fault_case('read_begin_response_loss', client=client, query=query, reads_drained=reads_drained,
                                  store=store, faults=faults, expected=expected)
            if read_write_case is not None:
                return

        if read_write_case in (None, 'read_end_response_loss'):
            from iceberg_read_cases import check_read_fault_case
            check_read_fault_case('read_end_response_loss', client=client, query=query, reads_drained=reads_drained,
                                  store=store, faults=faults, expected=expected)

            if read_write_case is not None:
                return

        if read_write_case in (None, 'read_close_journal_restart', 'read_range_close_journal_restart'):
            faults['block_read_end'] = True
            if read_write_case == 'read_range_close_journal_restart':
                query('SET lemo.query_partitions=3')
                from iceberg_read_cases import RANGE_READ_SQL, range_read_rows
                assert query(RANGE_READ_SQL) == range_read_rows(expected)
            else:
                assert query('SELECT COUNT(*) FROM business.orders') == [[str(sum(expected.values()))]]
            deadline = time.monotonic() + 10
            while not faults['read_end_blocked']:
                assert time.monotonic() < deadline, 'read end never reached fault gate'
                time.sleep(.02)
            pending_reads = read_journals()
            assert pending_reads, 'unknown read end lost recovery journal'
            if read_write_case == 'read_range_close_journal_restart':
                assert len(pending_reads) == 1, 'shared scope must survive unknown cleanup'
                with sqlite3.connect(store / 'catalog.db') as db:
                    active = db.execute("SELECT count(*) FROM ice_read_transactions WHERE state='active'").fetchone()[0]
                assert active == 1, 'shared read must remain active before recovery'
            master.terminate()
            master.wait(timeout=10)
            # Model a crash just before persisting a Worker-close acknowledgement.
            # The real Worker/query identities were registered before dispatch.
            recovered_ids = []
            for path in pending_reads:
                from metadata_read_gc_case import read_record
                old_request = read_record(path)
                scope = old_request.snapshot
                assert scope.desired == 1 and scope.local_drained and scope.participants[0].closed
                recovered_ids.extend(r.transaction_id for r in scope.sources)
                scope.participants[0].closed = False
                payload = old_request.SerializeToString()
                path.write_bytes(b'LEMO_RESULT_METADATA 1\n' + hashlib.sha256(payload).hexdigest().encode() + b'\n' + payload)
            (root / 'master').rename(root / 'retired-read-master')
            faults['block_read_end'] = False
            coordinator_args[2] = master_ep
            master, _ = start(coordinator_args, 'coordinator', coordinator_env)
            reads_drained()
            with channel(endpoint) as connection:
                try:
                    metadata_rpc(connection, 'Metadata', 'SaveReadScope', old_request)
                except grpc.RpcError as error:
                    assert 'stale Master generation' in error.details(), error
                else:
                    raise AssertionError('retired Master restored a completed scope')
            assert not read_journals()
            with sqlite3.connect(store / 'catalog.db') as db:
                for identity in recovered_ids:
                    assert db.execute('SELECT state FROM ice_read_transactions WHERE transaction_id=?', (identity,)).fetchone() == ('committed',), 'recovery changed desired read outcome'
            if read_write_case is not None:
                return

        if read_write_case in (None, 'snapshot_expiration_gc', 'table_drop_and_recreate', 'read_restart_gc'):
            from metadata_gc_cases import exercise
            read_gc_restart = (
                real_hdfs and webhdfs_read and not master_scan
                and read_write_case in (None, 'read_restart_gc')
            )
            def bind_gc_orders():
                run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                     '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'gc_orders', '--frontend-pg-binding-source', 'gc_orders'])
            def read_recovery(**scenario):
                from metadata_read_gc_case import exercise as exercise_read_recovery

                def crash_and_restart_master():
                    nonlocal master
                    master.kill()
                    master.wait(timeout=10)
                    coordinator_args[2] = master_ep
                    master, restarted = start(coordinator_args, 'coordinator', coordinator_env)
                    assert restarted == master_ep

                bind_gc_orders()
                reads_drained()
                reader = new_ddl_client()
                try:
                    return exercise_read_recovery(root=root, store=store, fixture=fixture, workers=workers,
                        reader=reader, master_endpoint=master_ep, restart_master=crash_and_restart_master, **scenario)
                finally:
                    reader.socket.close()

            def before_drop():
                if not read_gc_restart:
                    bind_gc_orders()
                assert query('SELECT COUNT(*) FROM business.gc_orders') == [['3']]
                query('PREPARE drop_prepared AS SELECT COUNT(*) FROM business.gc_orders')
                reads_drained()
            def after_recreate(new_id):
                for sql in ('EXECUTE drop_prepared', 'SELECT COUNT(*) FROM business.gc_orders'):
                    _, errors, _, _ = client.query(sql)
                    assert errors, ('old PG binding followed same-name replacement', sql)
                # Explicitly update only the local PG mapping; this is not SQL DROP TABLE.
                assert new_id.replace('-', '').replace('_', '').isalnum(), new_id
                query("ALTER FOREIGN TABLE business.gc_orders OPTIONS (SET table_id '" + new_id + "')")
                assert query('SELECT COUNT(*) FROM business.gc_orders') == [['0']]
                reads_drained(('drop-held', 'drop-new-reader'))
            service = exercise(binary, metadata, endpoint, store, root, independent_source(), schema, fixture, child_env,
                               service, start, run, object_path, bag, before_drop, after_recreate,
                               read_recovery=read_recovery if read_gc_restart else None, case=read_write_case)
            if read_write_case is not None:
                return

        if read_write_case in (None, 'schema_mapping'):
            schema_case(False)
            if read_write_case is not None:
                return

        if real_hdfs and (read_write_case is None or read_write_case.startswith('manifest_rewrite_')):
            from metadata_manifest_rewrite_cases import exercise as exercise_rewrite
            rewrite = exercise_rewrite(
                binary, metadata, root, schema, independent_source(), fixture, child_env, start, run, case=read_write_case,
            )
            if read_write_case is not None:
                return

        if hdfs_cases and not real_hdfs and read_write_case in (None, 'hdfs_unconfirmed_worker_exit'):
            # Lose the exact Worker incarnations while the CREATE reply is held.
            # Missing Workers must never turn into proof that the query drained.
            fixture.pause_create = True
            fixture.create_entered.clear()
            fixture.create_release.clear()
            try:
                client.socket.sendall(packet(b'Q', insert.encode() + b'\0'))
                assert fixture.create_entered.wait(10), 'Worker never entered unknown-exit gate'
                before = location()
                for worker in workers:
                    worker.kill()
                    worker.wait(timeout=10)
                client.cancel()
                _, errors, _, _ = client.read_until(b'Z')
                assert errors, 'write succeeded after losing its Workers'
                unknown_op = query('SHOW lemo.session_last_write_operation')[0][0]
                deadline = time.monotonic() + 10
                master_log = next(log for log in reversed(logs) if Path(log.name).name.startswith('coordinator-'))
                while True:
                    events = [json.loads(line) for line in Path(master_log.name).read_text().splitlines()
                              if line.startswith('{') and line.endswith('}') and unknown_op in line]
                    if any(event.get('event') == 'query_state' and event.get('state') == 'cancelled'
                           and event.get('operation_id') == unknown_op for event in events):
                        break
                    assert time.monotonic() < deadline, 'unconfirmed write Query did not reach cancelled state'
                    time.sleep(.02)
                assert any(event.get('event') == 'write_abort_pending' and event.get('operation') == unknown_op
                           for event in events), 'missing Worker exit was not reported'
                with sqlite3.connect(store / 'catalog.db') as db:
                    assert db.execute('SELECT state FROM ice_operations WHERE operation=?', (unknown_op,)).fetchone() == ('preparing',)
                    paths = db.execute('SELECT path FROM ice_write_attempts WHERE operation=?', (unknown_op,)).fetchall()
                assert any(object_path(uri).is_file() for (uri,) in paths)
                assert not any(op == unknown_op for op, _ in abort_requests) and location() == before
            finally:
                fixture.pause_create = False
                fixture.create_release.set()
            if read_write_case is not None:
                return

        if not hdfs_cases and (read_write_case is None or read_write_case.startswith('cow_')):
            from iceberg_read_cases import check_cow_case
            check_cow_case(client=client, failed=failed, json=json, location=location, oracle=oracle, query=query, read_write_case=read_write_case, reads_drained=reads_drained)
            if read_write_case is not None:
                return

        if read_write_case is not None:
            raise ValueError(f'Iceberg case {read_write_case} is unavailable for this backend')
        (root / 'result.json').write_text(json.dumps({'status': 'passed', 'independent_reader': 'PyIceberg',
            'decimal': '38,6', 'snapshot_not_revision': True, 'lost_commit_response': True,
            'historical_read': True, 'portal_replay': True, 'real_hadoop': real_hdfs,
            'cross_table_publication': real_hdfs, 'prepublication_crash_recovered': real_hdfs,
            'worker_direct_write': True, 'master_payload_handoff': False,
            'metadata_footer_only': hdfs_cases, 'cancel_upload_drained': hdfs_cases,
            'metadata_publish_native_close': hdfs_cases,
            'read_scope_drained': True, 'read_scope_response_loss_and_restart': True,
            'metadata_publish_faults': (['lost'] if real_hdfs else ['close', 'exists', 'lost']) if hdfs_cases else [],
            'manifest_rewrite': rewrite, 'spark_cow_update_delete': not hdfs_cases,
            'rows': sum(expected.values())}, indent=2) + '\n')
        print('PASS PG Iceberg append/NULL/DECIMAL/empty/self-read, standard oracle, durable replay and response loss')
    finally:
        succeeded = sys.exc_info()[0] is None
        timings.switch('environment_cleanup')
        cleanup_errors = []
        def attempt(action):
            try:
                action()
            except Exception as error:
                cleanup_errors.append(error)
        attempt(lambda: (root / 'metadata-rpc.json').write_text(json.dumps(metadata_calls, indent=2) + '\n'))
        if client:
            attempt(client.close)
        if pg_started:
            attempt(lambda: run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'stop', frontend]))
        def stop_child(process):
            if process.poll() is not None:
                return
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        for process in reversed(children):
            attempt(lambda process=process: stop_child(process))
        if proxy:
            release_bind.set()
            attempt(proxy.close)
        if fixture:
            attempt(fixture.close)
        for log in logs:
            attempt(log.close)
        if (frontend/'conf/frontend.json').exists() and succeeded and not cleanup_errors:
            assert not (frontend/'tmp/data').exists() and not (frontend/'tmp/modules').exists()
        else:
            attempt(lambda: cleanup_frontend(root, frontend, succeeded=succeeded and not cleanup_errors))
        if read_write_case == 'hdfs_result_disk_replacement' and (root/'retired-frontend').exists():
            attempt(lambda: cleanup_frontend(root/'retired-frontend', root/'retired-frontend/tmp', succeeded=succeeded and not cleanup_errors))
        if shared_rejections or shared_reads:
            (root / 'environment-cleanup.json').write_text(json.dumps({
                'cleanup_confirmed': not cleanup_errors, 'body_passed': succeeded,
            }) + '\n')
        timings.finish('passed' if succeeded and not cleanup_errors else 'failed')
        if cleanup_errors:
            (root / 'cleanup-errors.json').write_text(json.dumps([str(e) for e in cleanup_errors], indent=2) + '\n')
            raise RuntimeError('test cleanup failed; see cleanup-errors.json') from cleanup_errors[0]


if __name__ == '__main__':
    main()
