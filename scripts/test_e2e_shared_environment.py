"""Fixture ownership and isolation contracts; no PG, engine or external services."""
import json
import os
from pathlib import Path
import sqlite3
import socket
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import e2e_shared_environment as shared

ROOT = Path(__file__).resolve().parents[1]


def command(case, *, hdfs=False):
    return [sys.executable, str(ROOT / 'scripts/test_pg_iceberg.py'), '/bin/lemo', '/deps',
            '/module', '/metadata', '--sql-ddl-only', *(['--hdfs'] if hdfs else []), '--case', case]


class SharedSelection(unittest.TestCase):
    def test_hdfs_ddl_registration_keeps_each_admission_group_contiguous(self):
        from itertools import groupby
        from iceberg_ddl_admission_cases import (
            LOCAL_DDL_INDEPENDENT_CASES, LOCAL_DDL_SHARED_CASES, shared_case_group,
        )
        text = (ROOT / 'modules/storage/tests/registration/main.cmake').read_text()
        body = text.split('lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl --cases', 1)[1]
        cases = body.split('-- "${LEMO_S3_TEST_PYTHON}"', 1)[0].split()
        self.assertCountEqual(cases, LOCAL_DDL_SHARED_CASES | LOCAL_DDL_INDEPENDENT_CASES)
        groups = [(key, len(list(block))) for key, block in groupby(cases, shared_case_group) if key]
        self.assertCountEqual(groups, [('add', 29), ('drop', 9), ('create', 55)])
        self.assertEqual(sum(shared_case_group(case) is None for case in cases), 18)
        # The portal test owns a named statement until the DROP host closes.
        drop_cases = [case for case in cases if shared_case_group(case) == 'drop']
        self.assertEqual(drop_cases[-1], 'drop_suspended_portal_lock')

    def test_retired_assignment_policy_uses_unchanged_catalog_fence(self):
        from resident_shared_cases import SHARED_SPARK_REJECTIONS, SHARED_SPARK_SUCCESSES
        self.assertIn('retired_assignment_policy', SHARED_SPARK_REJECTIONS)
        self.assertNotIn('retired_assignment_policy', SHARED_SPARK_SUCCESSES)

    def test_hdfs_ddl_independent_cases_do_not_enter_generic_pool(self):
        import e2e_workflow_cases as workflows
        item = SimpleNamespace()
        request = SimpleNamespace(node=item, session=SimpleNamespace(items=[item]))
        pool, admission = Mock(), Mock()
        entry = command('add_column_reject_reader', hdfs=True)
        with patch.dict(os.environ, LEMO_E2E_CASE_TIMEOUT='9'), \
             patch.object(workflows.signal, 'signal'), \
             patch.object(workflows.signal, 'setitimer'), \
             patch.object(workflows, 'run_workflow') as standalone:
            workflows.test_workflow(entry, pool, admission, Mock(), request)
        pool.run_if_supported.assert_not_called()
        admission.run.assert_not_called()
        standalone.assert_called_once()

    def test_local_ddl_uses_one_process_identity_and_preserves_other_topologies(self):
        from iceberg_ddl_admission_fixture import shared_admission_command
        from iceberg_ddl_admission_cases import LOCAL_DDL_SHARED_CASES, local_ddl_entry
        identities = set()
        for case in LOCAL_DDL_SHARED_CASES:
            self.assertFalse(shared_admission_command(command(case)))
            identity, selected = shared.shared_command(command(case))
            self.assertEqual(selected, case)
            self.assertEqual(identity[-2:], ('--shared-family', 'ddl:all'))
            identities.add(identity)
        self.assertEqual(len(identities), 1)
        # The host receives four positional paths followed by the entry flags.
        self.assertTrue(local_ddl_entry(next(iter(identities))[6:-2]))
        for extra in ('--hdfs', '--real-hdfs', '--webhdfs-read', '--sql-ddl-only', '--unexpected'):
            self.assertFalse(local_ddl_entry(['--sql-ddl-only', extra]))
        self.assertFalse(local_ddl_entry([]))
        for case in ('optional_column_schema_change', 'create_managed_table_lifecycle',
                     'create_crash_before_publication', 'add_column_recover_after_frontend_restart'):
            self.assertIsNone(shared.shared_command(command(case)))
        self.assertTrue(shared_admission_command(command('create_basic_column_lifecycle', hdfs=True)))
        self.assertNotEqual(shared.shared_command(command('create_reject_default', hdfs=True))[0],
                            next(iter(identities)))
        changed = command('create_basic_column_lifecycle')
        changed[-2:-2] = ['--unexpected']
        self.assertIsNone(shared.shared_command(changed))
        with patch.dict(os.environ, LEMO_E2E_SHARED_ENVIRONMENTS='0'):
            self.assertIsNone(shared.shared_command(command('create_basic_column_lifecycle')))
            self.assertFalse(shared_admission_command(command('create_basic_column_lifecycle', hdfs=True)))

    def test_only_reviewed_non_mutating_cases_share(self):
        self.assertIsNotNone(shared.shared_command(command('create_reject_default')))
        for case in ('create_managed_table_lifecycle', 'create_crash_before_publication'):
            with self.subTest(case=case):
                self.assertIsNone(shared.shared_command(command(case)))
        real = command('create_reject_default')
        real[-2:-2] = ['--real-hdfs', '--webhdfs-read']
        self.assertIsNotNone(shared.shared_command(real))
        self.assertIsNotNone(shared.shared_command(command('create_reject_transaction')))
        self.assertIsNotNone(shared.shared_command(command('add_column_reject_default')))
        with patch.dict(os.environ, LEMO_E2E_SHARED_ENVIRONMENTS='0'):
            self.assertIsNone(shared.shared_command(command('create_reject_default')))

    def test_basic_iceberg_groups_preserve_seed_and_topology_boundaries(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_iceberg.py'), '/bin/lemo',
                '/deps', '/module', '/metadata']
        identities = []
        for flags in ([], ['--hdfs'], ['--real-hdfs', '--webhdfs-read']):
            seeded = []
            for case in ('out_of_range_pruning', 'matching_key_read', 'read_write_transaction_rejection',
                         'read_execution_abort', 'read_begin_response_loss', 'read_end_response_loss'):
                identity, selected = shared.shared_command([*base, *flags, '--case', case])
                self.assertEqual(selected, case)
                self.assertEqual(identity, tuple([*base, *flags, '--shared-family', 'basic:seeded']))
                seeded.append(identity)
            self.assertEqual(len(set(seeded)), 1)
            for case in ('read_range_preparation_holds', 'read_range_end_response_loss',
                         'read_range_preparation_cancel', 'read_range_version_mismatch'):
                identity, selected = shared.shared_command([*base, *flags, '--case', case])
                self.assertEqual(selected, case)
                self.assertEqual(identity, (*base, *flags, '--shared-family', 'basic:range'))
            self.assertIsNone(shared.shared_command([*base, *flags, '--case', 'read_range_close_journal_restart']))
            empty, _ = shared.shared_command([*base, *flags, '--case', 'insert_explain_admission'])
            self.assertNotEqual(empty, seeded[0])
            identities.append(seeded[0])
        self.assertEqual(len(set(identities)), 3)
        for case in ('initial_append_and_snapshot', 'prepared_empty_append',
                     'read_restart_gc', 'read_close_journal_restart'):
            self.assertIsNone(shared.shared_command([*base, '--case', case]))
        for flags in (['--sql-ddl-only'], ['--master-scan', '/extension'], ['--hdfs', '--hdfs'],
                      ['--webhdfs-read'], ['--rewrite-files']):
            self.assertIsNone(shared.shared_command([*base, *flags, '--case', 'matching_key_read']))
        with patch.dict(os.environ, LEMO_E2E_SHARED_ENVIRONMENTS='0'):
            self.assertIsNone(shared.shared_command([*base, '--case', 'matching_key_read']))

    def test_legacy_iceberg_read_keeps_its_own_seed_and_extension_identity(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_iceberg.py'), '/bin/lemo',
                '/deps', '/module', '/metadata']
        local = [*base, '--master-scan', '/extension']
        real = [*base, '--real-hdfs', '--master-scan', '/extension']
        identities = []
        for command in (local, real):
            identity, case = shared.shared_command([*command, '--case', 'legacy_master_read_fallback'])
            self.assertEqual(identity, tuple([*command, '--shared-family', 'legacy-read']))
            self.assertEqual(case, 'legacy_master_read_fallback')
            identities.append(identity)
            self.assertIsNone(shared.shared_command([*command, '--case', 'pinned_snapshot_and_expiration']))
        self.assertNotEqual(*identities)
        other, _ = shared.shared_command([*base, '--master-scan', '/other-extension',
                                          '--case', 'legacy_master_read_fallback'])
        self.assertNotEqual(other, identities[0])
        self.assertIsNone(shared.shared_command([*base, '--case', 'legacy_master_read_fallback']))
        self.assertIsNone(shared.shared_command([*local, '--sql-ddl-only', '--case', 'legacy_master_read_fallback']))

    def test_local_ddl_admission_has_exact_seed_and_topology_boundaries(self):
        from iceberg_shared_cases import SHARED_LOCAL_DDL_GROUPS
        self.assertEqual(len(SHARED_LOCAL_DDL_GROUPS), 16)
        for case, group in SHARED_LOCAL_DDL_GROUPS.items():
            for flags in ([], ['--hdfs'], ['--real-hdfs', '--webhdfs-read']):
                cmd=command(case)
                cmd[-2:-2]=flags
                identity, selected=shared.shared_command(cmd)
                self.assertEqual(identity, tuple([*cmd[:-2], '--shared-family', group if flags else 'ddl:all']))
                self.assertEqual(selected, case)
            missing=command(case);missing.remove('--sql-ddl-only')
            self.assertIsNone(shared.shared_command(missing))
        for case in ('drop_abort_before_publication','create_managed_table_lifecycle','create_published_restart_recovery'):
            self.assertIsNone(shared.shared_command(command(case)))

    def test_pg_snapshot_observes_owned_ddl_residue(self):
        from resident_fixture_state import snapshot
        for table in ('pg_event_trigger','pg_foreign_data_wrapper','pg_foreign_server','pg_constraint','pg_trigger'):
            def state(value):
                peer=Mock()
                peer.query.side_effect=lambda sql: ([[value]] if 'FROM '+table+' ' in sql else [], [], None, None)
                return snapshot(peer)
            self.assertNotEqual(state('clean'),state('residue'),table)

    def test_native_selection_keeps_mutating_and_fault_families_independent(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_resident.py'), '/bin/lemo', '/deps', '/module']
        good = [*base, '--case', 'native-query-types', '--subcase', 'bound_integer']
        identity, case = shared.shared_command(good)
        self.assertEqual(identity, tuple(good[:-2]))
        self.assertEqual(case, 'bound_integer')
        self.assertIsNone(shared.shared_command([*base, '--case', 'native-query-types']))
        self.assertIsNone(shared.shared_command([*good, '--timing']))
        self.assertIsNone(shared.shared_command([*good[:-1], '../other']))
        self.assertIsNone(shared.shared_command([*base, '--case', 'native-query-protocol', '--subcase', 'cancel_hot_join_and_recover_connection']))
        for family, case in (
            ('native-query-set-operations', 'ordered_except_all'),
            ('native-query-windows', 'typed_frame_rows'),
            ('native-query-counts', 'extended_protocol_bigint_description'),
            ('native-query-join-trees', 'prepared_join_tree_true_slice'),
            ('native-query-protocol', 'portal_suspension_and_resume'),
            ('native-query-ordering', 'range_sort'),
            ('native-query-aggregates', 'global_count_state_plans'),
            ('native-query-aggregates', 'joined_grouped_topk'),
            ('native-query-aggregates', 'joined_grouped_topk_aqe_off'),
            ('native-query-aggregates', 'joined_grouped_topk_states_off'),
            ('native-query-aggregates', 'joined_grouped_topk_aqe_and_states_off'),
            ('native-query-grouping-sets', 'grouping_protocol_description'),
            ('native-query-window-values', 'window_values_portal_description'),
            ('native-query', 'cached_join_plan'),
            ('conditional-decimal-avg', 'd5_2_simple_case'),
            ('quantified-subquery', 'in_filter'),
            ('window-frames', 'asc_unbounded_prefix_no_others'),
            ('native-generators', 'series_ordinality_integer_default_step'),
            ('lag-lead', 'items_id_lag_implicit_offset'),
            ('expression-exists', 'coalesced_labels_and_range'),
            ('lazy-offset', 'lag_row_dependent_offset'),
            ('window-values', 'items_id'),
            ('fractional-ranking', 'singleton'),
            ('nested-slice-distinct', 'hashagg_on_force_custom_plan_duplicates'),
            ('derived-slice-demand', 'force_custom_plan_depth_1_case'),
            ('cte-slice-demand', 'force_custom_plan_case'),
            ('native-query', 'bind_function_revocation_generic_business'),
            ('slice-combination-audit', 'inline'),
            ('constant-slice', 'membership_add_subtract'),
            ('parameter-slice', 'exact_numeric38_slice'),
            ('global-aggregate-slice', 'limit_one_scalar_count_min'),
        ):
            self.assertIsNotNone(shared.shared_command([*base, '--case', family, '--subcase', case]))
        for family, case in (
            ('native-query-join-trees', 'prepared_join_tree_and_permissions'),
            ('native-query', 'bind_time_function_revocation'),
            ('native-generators', 'prepared_series_permission_revocation'),
            ('parameter-slice', 'cached_column_revoke'),
        ):
            self.assertIsNone(shared.shared_command([*base, '--case', family, '--subcase', case]))
        create, _ = shared.shared_command(command('create_reject_default'))
        alter, _ = shared.shared_command(command('add_column_reject_default'))
        self.assertEqual(create, alter)

    def test_additional_read_cases_require_exact_reviewed_ids(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, can_share_native_case
        for family, cases in SHARED_RESIDENT_READ_CASES.items():
            with self.subTest(family=family):
                self.assertTrue(can_share_native_case(family, next(iter(cases))))
                self.assertFalse(can_share_native_case(family, 'unreviewed_future_case'))
        for family, case in (
            ('temporal', 'time_foreign_precision_rejection_and_restore'),
            ('temporal', 'timestamptz_foreign_precision_rejection_and_restore'),
            ('integer-types', 'tinyint_foreign_mapping_rejection_and_restore'),
            ('integer-types', 'utinyint_foreign_mapping_rejection_and_restore'),
            ('integer-types', 'usmallint_foreign_mapping_rejection_and_restore'),
            ('integer-types', 'uinteger_foreign_mapping_rejection_and_restore'),
            ('integer-types', 'ubigint_foreign_mapping_rejection_and_restore'),
            ('integer-types', 'ubigint_numeric_precision_rejection_and_restore'),
            ('native-subqueries', 'nested_exists_permission_granted'),
            ('native-subqueries', 'nested_scalar_permission_denied'),
            ('native-subqueries', 'nested_column_permission_revocation'),
            ('resident-decimal-bindings', 'wrong_precision_restore'),
            ('resident-decimal-bindings', 'wrong_scale_restore'),
            ('resident-decimal-bindings', 'unconstrained_numeric_restore'),
            ('blob', 'foreign_mapping_rejection_and_restore'),
            ('timestamp', 'foreign_precision_rejection_and_restore'),
            ('uuid', 'foreign_mapping_rejection_and_restore'),
            ('resident-lifecycle', 'schema_create_missing_owner'),
            ('resident-lifecycle', 'schema_create_explicit_owner'),
            ('resident-lifecycle', 'schema_alter_missing_owner'),
            ('resident-lifecycle', 'schema_alter_owner_current_user'),
            ('resident-lifecycle', 'schema_alter_owner_current_role'),
            ('resident-lifecycle', 'schema_alter_owner_session_user'),
            ('resident-lifecycle', 'portal_schema_decimal_round'),
            ('resident-lifecycle', 'cursor_fetch_exact'),
            ('native-lifecycle', 'integer_text_binary_null'),
            ('native-values', 'prepared_numeric_reuse'),
            ('correlated-slice', 'membership_limit_and_offset'),
            ('correlated-slice', 'zero_limit_function_acl'),
            ('correlated-slice', 'zero_limit_column_acl'),
            ('extension-assessment', 'prepared_sample'),
        ):
            self.assertTrue(can_share_native_case(family, case))
        for family, case in (
            ('resident-lifecycle', 'master_loss'),
            ('resident-lifecycle', 'scram_password_authentication'),
            ('native-lifecycle', 'backend_death_releases_portal_and_reconnects'),
            ('native-subqueries', 'unreviewed_permission_case'),
            ('native-relations', 'merged_key_permission_revocation'),
            ('native-with-ties', 'hidden_order_column_permissions'),
            ('extension-assessment', 'generator_cached_acl_unreviewed'),
            ('resident-decimal-bindings', 'unreviewed_mapping_case'),
        ):
            self.assertFalse(can_share_native_case(family, case))

    def test_bind_function_cases_have_a_separate_orders_only_host(self):
        from resident_shared_cases import BIND_FUNCTION_CASES
        for case in BIND_FUNCTION_CASES:
            selected = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query', '--subcase', case])
            self.assertIsNotNone(selected)
            self.assertIn('--shared-bind-function-cases', selected[0])
        normal = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query', '--subcase', 'native_query_result_and_plan'])
        self.assertIsNotNone(normal)
        self.assertNotIn('--shared-bind-function-cases', normal[0])

    def test_read_revocation_cases_have_a_separate_orders_only_host(self):
        from resident_shared_cases import READ_REVOCATION_CASES, required_seed_tables
        for case in READ_REVOCATION_CASES:
            selected = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query', '--subcase', case])
            self.assertIsNotNone(selected)
            self.assertIn('--shared-read-revocation-cases', selected[0])
            self.assertNotIn('--shared-bind-function-cases', selected[0])
            self.assertEqual(required_seed_tables('native-query', case), frozenset({'orders'}))
        for case in ('read_and_function_permission_revocation', 'bind_time_function_revocation'):
            self.assertIsNone(shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query', '--subcase', case]))

        unknown = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query', '--subcase', 'unknown_revoke'])
        self.assertNotIn('--shared-read-revocation-cases', unknown[0])
        self.assertIsNone(required_seed_tables('native-query', 'unknown_revoke'))

    def test_registered_window_workflows_each_use_one_matching_host(self):
        import shlex
        from e2e_case_selection import declared_workflow_cases
        from resident_shared_cases import WINDOW_CASE_GROUPS
        from run_tests import source_tests
        commands, _ = source_tests(ROOT)
        special = {'pg_window_values': 'typed', 'pg_lag_lead_typed': 'typed',
                   'pg_lag_lead_native_types': 'native'}
        for family in ('window-values', 'lag-lead'):
            prefix = 'pg_' + family.replace('-', '_')
            base = [sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '--metadata-binary', '/metadata',
                    '/lemo', '/deps', '/module', '--case', family, '--subcase']
            seen = []
            for entry, command_line in commands.items():
                if entry != prefix and not entry.startswith(prefix + '_'):
                    continue
                cases = declared_workflow_cases(shlex.split(command_line))
                self.assertTrue(cases, entry)
                for case in cases:
                    identity, selected = shared.shared_command([*base, case])
                    self.assertEqual(selected, case)
                    self.assertEqual(identity, (*base[:2], *base[4:-1], '--metadata-binary', '/metadata',
                                                '--shared-window-group', special.get(entry, 'basic')), case)
                seen.extend(cases)
            self.assertCountEqual(seen, list(WINDOW_CASE_GROUPS[family]))
            self.assertIsNone(shared.shared_command([*base, 'unreviewed_future_case']))

    def test_window_group_tables_are_scoped_to_shared_hosts(self):
        from resident_shared_cases import WINDOW_GROUP_SEEDS, required_seed_tables
        basic = {'items', 'money'}
        typed = basic | {'real_numbers', 'small_numbers'}
        native = {'lag_' + kind for kind in ('uuid', 'blob', 'timestamp', 'time', 'timestamptz',
                                             'tinyint', 'utinyint', 'usmallint', 'uinteger', 'ubigint')}
        self.assertEqual(WINDOW_GROUP_SEEDS, {
            ('window-values', 'basic'): basic, ('lag-lead', 'basic'): basic,
            ('window-values', 'typed'): typed | native | {'lag_double'},
            ('lag-lead', 'typed'): typed | {'floating'}, ('lag-lead', 'native'): native,
        })
        self.assertIsNone(required_seed_tables('window-values', 'lag_double_value'))
        self.assertEqual(required_seed_tables('lag-lead', 'native_uuid'), typed | native | {'floating'})

    def test_minimal_native_seeds_and_column_permission_sharing(self):
        from resident_shared_cases import REVIEWED_SEED_CASES, SHARED_COLUMN_PERMISSION_CASES, required_seed_tables
        for family, cases in REVIEWED_SEED_CASES.items():
            if family == 'expression-exists':
                wanted = frozenset({'items'})
            elif family == 'lag-lead':
                wanted = frozenset({'items', 'money', 'small_numbers', 'real_numbers', 'floating'} |
                                   {'lag_'+kind for kind in ('uuid', 'blob', 'timestamp', 'time', 'timestamptz', 'tinyint', 'utinyint', 'usmallint', 'uinteger', 'ubigint')})
            else:
                wanted = (frozenset({'orders'}) if family == 'native-generators' else frozenset({'orders', 'native_values', 'native_empty'}) if family in ('native-query-joins', 'native-query-join-trees') else frozenset({'orders', 'native_values', 'native_empty', 'native_hot'}) if family == 'native-query-scopes' else frozenset({'native_values', 'native_empty'}))
            for case in (None, *cases):
                self.assertEqual(required_seed_tables(family, case), wanted)
            self.assertIsNone(required_seed_tables(family, 'unreviewed_future_case'))
        for case in SHARED_COLUMN_PERMISSION_CASES:
            selected = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'resident-lifecycle', '--subcase', case])
            self.assertIsNotNone(selected)
            self.assertEqual(selected[1], case)

    def test_read_families_limit_managed_tables_to_items_for_reviewed_cases(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, required_seed_tables
        for family in (
            'aggregate-operand-quantified', 'aggregate-quantified', 'boolean-exists',
            'comparison-exists', 'compound-exists', 'conditional-nested-cardinality',
            'correlated-quantified', 'correlated-top-one', 'distinct-quantified',
            'distinct-scalar', 'filtered-window-aggregate', 'filtered-window-prefix',
            'grouped-distinct', 'grouped-quantified', 'implicit-partition-prefix',
            'mixed-distinct', 'mixed-numeric-quantified', 'partition-window-prefix',
            'postgroup-quantified', 'simple-case-nested', 'typed-scalar', 'window-prefix',
            'closeout-audit', 'distributed-global-windows', 'distributed-order', 'domain-adoption',
            'extension-assessment', 'grouped-nested-cardinality', 'native-with-ties',
            'nested-distinct-hash', 'nested-scalar', 'rank-frames', 'window-consumer-audit',
            'distributed-generators', 'distributed-limit', 'distributed-subqueries',
            'distributed-topn', 'partitioned-window',
        ):
            with self.subTest(family=family):
                self.assertTrue(SHARED_RESIDENT_READ_CASES[family])
                for case in (None, *SHARED_RESIDENT_READ_CASES[family]):
                    self.assertEqual(required_seed_tables(family, case), frozenset({'items'}), case)
                self.assertIsNone(required_seed_tables(family, 'unreviewed_future_case'))

    def test_shared_host_seed_limits_leave_direct_and_recovery_runs_unchanged(self):
        from resident_shared_cases import INDEPENDENT_NATIVE_CASES, required_seed_tables
        for families, tables in (
            (('native-query-types',), {'orders', 'items'}),
            (('native-query-parameters',), {'orders'}),
            (('native-query-scalars',), {'orders', 'native_values'}),
            (('native-query-aggregates',), {'native_values', 'native_empty'}),
            (('native-query-set-operations',), {'orders', 'native_values', 'native_empty'}),
            (('native-query-range',), {'native_values', 'native_empty', 'native_range_values'}),
            (('native-query-windows',), {'orders', 'native_values', 'native_empty', 'native_hot'}),
            (('native-query-ordering',), {'orders', 'items', 'window_cte_split', 'native_values', 'native_empty'}),
            (('native-query-window-values',), {'orders', 'items', 'window_cte_split', 'native_values',
                                              'native_empty', 'native_hot', 'native_window_range_edge'}),
            (('native-query-join-keys', 'native-query-aggregate-execution'),
             {'orders', 'native_values', 'native_empty', 'native_hot', 'native_range_values'}),
            (('conditional-decimal-avg',), {'demand_avg'}),
            (('quantified-subquery',), {'items', 'money', 'real_numbers'}),
            (('integer-types',), {kind + '_values' for kind in
                                 ('tinyint', 'utinyint', 'usmallint', 'uinteger', 'ubigint')}),
            (('temporal',), {'time_values', 'timestamptz_values'}),
            (('timestamp',), {'timestamp_values', 'items'}),
            (('blob',), {'blob_values'}),
            (('uuid',), {'uuid_values'}),
            (('window-frames', 'lazy-offset', 'fractional-ranking', 'constant-slice',
              'global-aggregate-slice', 'parameter-slice', 'slice-combination-audit',
              'derived-slice-demand', 'cte-slice-demand', 'nested-slice-distinct'), {'items'}),
        ):
            for family in families:
                with self.subTest(family=family):
                    self.assertEqual(required_seed_tables(family, None, shared_host=True), tables)
                    self.assertIsNone(required_seed_tables(family, None))
                    self.assertIsNone(required_seed_tables(family, 'unreviewed_future_case'))
                    for case in INDEPENDENT_NATIVE_CASES.get(family, ()):
                        self.assertIsNone(required_seed_tables(family, case), case)
        self.assertIsNone(required_seed_tables('unreviewed_family', None, shared_host=True))

    def test_read_seeds_cover_reviewed_hosts_and_keep_independent_cases_isolated(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, required_seed_tables
        for family, tables in (
            ('native-default', {'orders'}), ('native-set-scope', {'orders'}),
            ('native-values', {'orders'}), ('native-subqueries', {'orders'}),
            ('native-analyzer', {'orders', 'items'}), ('native-relations', {'orders', 'money'}),
            ('join-using', {'using_left', 'using_right', 'using_third'}),
            ('resident-decimal-bindings', {'money', 'money_overflow'}),
            ('window-initialization', {'items', 'date_values'}),
            ('calendar-expression', {'items', 'date_values'}),
            ('distributed-aggregates', {'items', 'aggregate_single'}),
            ('distributed-set-ops', {'items', 'native_values'}),
            ('aggregate-demand', {'items', 'orders'}),
        ):
            with self.subTest(family=family):
                for case in (None, *SHARED_RESIDENT_READ_CASES[family]):
                    self.assertEqual(required_seed_tables(family, case), tables, case)
                self.assertIsNone(required_seed_tables(family, 'unreviewed_future_case'))
        for family, case in (
            ('join-using', 'merged_key_acl_and_cached_revoke'),
            ('native-subqueries', 'native_subquery_plan'),
            ('native-relations', 'merged_key_permission_revocation'),
            ('native-with-ties', 'hidden_order_column_permissions'),
            ('grouped-nested-cardinality', 'prefix_demands_cardinality'),
            ('nested-scalar', 'outer_scalar_multiple_rows'),
            ('distributed-limit', 'offset_worker_coverage'),
            ('distributed-subqueries', 'subquery_worker_coverage'),
        ):
            self.assertIsNone(required_seed_tables(family, case), case)

    def test_read_family_seed_boundaries_and_restored_alias_sharing(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, required_seed_tables
        for family in ('resident-relations', 'resident-windows'):
            expected = frozenset({'orders', 'items', 'money', 'floating'})
            if family == 'resident-windows':
                expected |= frozenset({'store_sales', 'store_returns', 'web_sales', 'web_returns', 'catalog_sales', 'catalog_returns', 'date_dim', 'item', 'store'})
            for case in (None, *SHARED_RESIDENT_READ_CASES[family]):
                self.assertEqual(required_seed_tables(family, case), expected)
            self.assertIsNone(required_seed_tables(family, 'unreviewed_case'))
        self.assertEqual(required_seed_tables('resident-values', None), frozenset({'orders', 'items', 'money', 'floating', 'date_values', 'web_sales', 'catalog_sales', 'store_sales', 'date_dim', 'time_dim', 'item'}))
        alias = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query-scopes', '--subcase', 'relation_alias_binding'])
        sibling = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'native-query-scopes', '--subcase', 'nonrecursive_with'])
        self.assertIsNotNone(alias)
        self.assertEqual(alias[0], sibling[0])
        self.assertIsNone(required_seed_tables('native-query-scopes', 'unreviewed_case'))

    def test_value_seeds_preserve_all_fixed_q71_sources(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, required_seed_tables
        expected = frozenset({'orders', 'items', 'money', 'floating', 'date_values', 'web_sales', 'catalog_sales', 'store_sales', 'date_dim', 'time_dim', 'item'})
        for case in (None, *SHARED_RESIDENT_READ_CASES['resident-values']):
            self.assertEqual(required_seed_tables('resident-values', case), expected)
        self.assertIsNone(required_seed_tables('resident-values', 'unreviewed_case'))

    def test_protocol_permission_cases_use_a_bounded_orders_only_host(self):
        from resident_shared_cases import SHARED_PERMISSION_PROTOCOL_CASES, required_seed_tables
        host = None
        for case in SHARED_PERMISSION_PROTOCOL_CASES:
            selected = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'resident-lifecycle', '--subcase', case])
            self.assertIsNotNone(selected)
            self.assertIn('--shared-protocol-permissions', selected[0])
            if host is not None:
                self.assertEqual(host, selected[0])
            host = selected[0]
            self.assertEqual(required_seed_tables('resident-lifecycle', case), frozenset({'orders'}))
        for case in ('scram_password_authentication', 'unknown_permission_case'):
            self.assertIsNone(shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'resident-lifecycle', '--subcase', case]))
            self.assertIsNone(required_seed_tables('resident-lifecycle', case))
        self.assertIsNone(required_seed_tables('resident-lifecycle', None))

    def test_join_and_cte_acl_cases_share_only_after_restoration(self):
        from resident_shared_cases import can_share_native_case
        for family, case in (
            ('native-query-joins', 'prepared_outer_join_and_permissions'),
            ('native-query-join-trees', 'prepared_join_tree_revoke_execute'),
            ('native-query-join-trees', 'prepared_join_tree_revoke_explain'),
            ('native-query-scopes', 'prepared_scope_and_permissions'),
        ):
            self.assertTrue(can_share_native_case(family, case))
            self.assertIsNotNone(shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', family, '--subcase', case]))
        self.assertFalse(can_share_native_case('native-query-join-trees', 'prepared_join_tree_and_permissions'))

    def test_count_grouping_and_series_acl_cases_reuse_family_hosts(self):
        from resident_shared_cases import can_share_native_case
        for family, case, sibling in (
            ('native-query-counts', 'cached_multi_count_permissions', 'prepared_count_generic'),
            ('native-query-counts', 'cached_regr_count_permissions', 'prepared_count_custom'),
            ('native-query-grouping-sets', 'cached_grouping_permission_revocation', 'grouping_sets_rollup_cube'),
            ('native-generators', 'prepared_series_permission_revocation_execute', 'prepared_series_custom_integer_2_arguments'),
            ('native-generators', 'prepared_series_permission_revocation_limit_zero', 'prepared_series_custom_integer_2_arguments'),
        ):
            self.assertTrue(can_share_native_case(family, case))
            base = [sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', family, '--subcase']
            self.assertEqual(shared.shared_command([*base, case])[0], shared.shared_command([*base, sibling])[0])
        self.assertFalse(can_share_native_case('native-query-counts', 'cached_count_function_permissions'))
        self.assertFalse(can_share_native_case('native-generators', 'prepared_series_permission_revocation'))

    def test_native_window_and_statistical_acl_cases_reuse_family_hosts(self):
        from resident_shared_cases import can_share_native_case, required_seed_tables
        for family, case, sibling in (
            ('native-query-windows', 'prepared_window_read_permissions', 'prepared_groups_frame'),
            ('native-query-range', 'prepared_range_permissions', 'typed_describe_and_execute'),
            ('native-query-window-values', 'prepared_window_function_permissions', 'prepared_window_values_generic'),
            ('native-query-aggregates', 'cached_statistical_function_permissions', 'global_count_state_plans'),
        ):
            self.assertTrue(can_share_native_case(family, case))
            base = [sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', family, '--subcase']
            selected = shared.shared_command([*base, case])
            self.assertIsNotNone(selected)
            self.assertEqual(selected[0], shared.shared_command([*base, sibling])[0])
            self.assertIsNone(required_seed_tables(family, case))

    def test_restored_acl_cases_reuse_existing_family_hosts(self):
        from resident_shared_cases import can_share_native_case, required_seed_tables
        for family, case, sibling in (
            ('parameter-acl', 'cached_column_revoke', 'exact_numeric38_slice'),
            ('expression-exists', 'zero_limit_still_checks_column_permissions', 'mixed_scope_arithmetic'),
            ('lag-lead', 'cached_function_permission_revocation', 'prepared_offsets_and_defaults'),
        ):
            self.assertTrue(can_share_native_case(family, case))
            base = [sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', family, '--subcase']
            selected = shared.shared_command([*base, case])
            self.assertIsNotNone(selected)
            self.assertEqual(selected[0], shared.shared_command([*base, sibling])[0])
            expected_seeds = (frozenset({'items', 'money', 'small_numbers', 'real_numbers', 'floating'} |
                                        {'lag_'+kind for kind in ('uuid', 'blob', 'timestamp', 'time', 'timestamptz', 'tinyint', 'utinyint', 'usmallint', 'uinteger', 'ubigint')})
                              if family == 'lag-lead' else frozenset({'items'}))
            self.assertEqual(required_seed_tables(family, case), expected_seeds)
            self.assertEqual(required_seed_tables(family, None), expected_seeds)
        self.assertIsNone(required_seed_tables('parameter-acl', 'unknown_case'))
        self.assertIsNone(shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'parameter-acl', '--subcase', 'unknown_case']))

    def test_distinct_on_permissions_share_reviewed_three_table_fixture(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, required_seed_tables
        for case in (None, *SHARED_RESIDENT_READ_CASES['distinct-on']):
            self.assertEqual(required_seed_tables('distinct-on', case), frozenset({'items', 'using_left', 'using_right'}))
        selected = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'distinct-on', '--subcase', 'hidden_order_permission_and_cached_revoke'])
        normal = shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'distinct-on', '--subcase', 'describe_hidden_key'])
        self.assertIsNotNone(selected)
        self.assertEqual(selected[0], normal[0])
        self.assertIsNone(required_seed_tables('distinct-on', 'unknown_case'))
        self.assertIsNone(shared.shared_command([sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/lemo', '/deps', '/module', '--case', 'distinct-on', '--subcase', 'unknown_case']))

    def test_correlated_slice_seed_dependencies_preserve_unknown_selection_fallback(self):
        from resident_shared_cases import required_seed_tables
        for case in (None, 'scalar_limit_and_offset', 'zero_limit_function_acl', 'zero_limit_column_acl', 'limit_cardinality'):
            self.assertEqual(required_seed_tables('correlated-slice', case), frozenset({'items'}))
        self.assertIsNone(required_seed_tables('correlated-slice', 'unknown_case'))
        self.assertIsNone(required_seed_tables('native-query', 'native_query_result_and_plan'))
        self.assertEqual(required_seed_tables('native-query', 'bind_function_revocation_generic_business'), frozenset({'orders'}))
        self.assertIsNone(required_seed_tables('native-query', None))

    def test_read_family_cases_reuse_only_their_own_fixture(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_resident.py'), '/bin/lemo', '/deps', '/module']
        first = [*base, '--case', 'quantified-subquery', '--subcase', 'in_filter']
        second = [*base, '--case', 'quantified-subquery', '--subcase', 'not_in_filter']
        other = [*base, '--case', 'window-frames', '--subcase', 'empty_input']
        with patch.object(shared, 'SharedEnvironment') as factory:
            environment = factory.return_value
            environment.closed = False
            environment.run.return_value = {'seconds_by_phase': {'case_execution': 1}}
            pool = shared.SharedEnvironmentPool()
            pool.run_if_supported(first)
            pool.finish_case(second)
            pool.run_if_supported(second)
            self.assertEqual(factory.call_count, 1)
            environment.close.assert_not_called()
            pool.finish_case(other)
            environment.close.assert_called_once()
            self.assertEqual(pool.environments, {})

    def test_join_batch_contains_only_the_selected_contiguous_cases(self):
        base=[sys.executable, str(ROOT/'scripts/test_pg_iceberg.py'), '/bin/lemo', '/deps',
              '/module', '/metadata', '--master-scan', '/extensions']
        def command(case):return [*base, '--case', case]
        first=command('join_pruning_explicit_range')
        second=command('join_pruning_implicit_range')
        independent=command('independent_dynamic_pruning')
        later=command('join_pruning_left_join_on')
        for selected, expected in (([first], [first[-1]]),
                ([first, second, independent, later], [first[-1], second[-1]])):
            with self.subTest(expected=expected), patch.object(shared, 'SharedEnvironment') as factory:
                environment=factory.return_value
                environment.closed=False
                environment.run.return_value={'seconds_by_phase': {}}
                pool=shared.SharedEnvironmentPool(selected_commands=selected)
                self.assertEqual(pool.wait_budget(first, 180), 180 * len(expected))
                pool.run_if_supported(first)
                self.assertEqual(pool.wait_budget(first, 180), 180)
                startup=factory.call_args.args[0]
                self.assertEqual(startup[-2], '--shared-join-cases')
                self.assertEqual(json.loads(startup[-1]), expected)
                if len(expected)>1:
                    pool.run_if_supported(second)
                    self.assertEqual(factory.call_count, 1)

    def test_join_pruning_shares_only_reviewed_local_cases(self):
        from iceberg_shared_cases import SHARED_JOIN_PRUNING_CASES
        base=[sys.executable, str(ROOT/'scripts/test_pg_iceberg.py'), '/bin/lemo', '/deps',
              '/module', '/metadata', '--master-scan', '/extensions']
        identities=[]
        for case in SHARED_JOIN_PRUNING_CASES:
            selected=shared.shared_command([*base, '--case', case])
            self.assertIsNotNone(selected)
            identities.append(selected[0])
            for topology in ('--hdfs', '--real-hdfs', '--webhdfs-read'):
                self.assertIsNone(shared.shared_command([*base, topology, '--case', case]))
        self.assertEqual(len(set(identities)), 1)
        self.assertIsNone(shared.shared_command([*base, '--case', 'independent_dynamic_pruning']))
        self.assertIsNone(shared.shared_command([*base, '--case', 'join_pruning_unreviewed']))

    def test_new_entries_preserve_modes_and_exclude_mutations(self):
        console=[sys.executable,str(ROOT/'scripts/test_console_resident.py'),'--binary','/bin/lemo',
                 '--metadata','/metadata','--pg-deps','/deps','--pg-module','/module']
        self.assertIsNotNone(shared.shared_command([*console,'--case','compile_only_preview']))
        self.assertIsNone(shared.shared_command([*console,'--case','result_expiration']))
        resident=[sys.executable,str(ROOT/'scripts/test_pg_resident.py'),'/bin/lemo','/deps','/module']
        self.assertIsNotNone(shared.shared_command([*resident,'--case','resident-lifecycle','--subcase','prepared_session_isolation']))
        self.assertIsNone(shared.shared_command([*resident,'--case','resident-lifecycle','--subcase','master_loss']))
        self.assertIsNotNone(shared.shared_command([*resident,'--case','integer-types','--subcase','tinyint_sort_ascending_nulls_first']))
        for case in (
            'tinyint_foreign_mapping_rejection_and_restore',
            'utinyint_foreign_mapping_rejection_and_restore',
            'usmallint_foreign_mapping_rejection_and_restore',
            'uinteger_foreign_mapping_rejection_and_restore',
            'ubigint_foreign_mapping_rejection_and_restore',
            'ubigint_numeric_precision_rejection_and_restore',
        ):
            self.assertIsNotNone(shared.shared_command([*resident,'--case','integer-types','--subcase',case]))

    def test_catalog_selection_preserves_seed_and_full_configuration(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_resident_catalog.py'),
                '/bin/lemo', '/deps', '/module', '/extensions', '/metadata']
        for case in ('row_description', 'projection_aliases', 'bound_column_reads', 'compiled_source_identity'):
            self.assertEqual(shared.shared_command([*base, '--case', case]), (tuple([*base, '--shared-seed', 'original']), case))
        for case in ('prepared_snapshot_advance', 'prepared_schema_change_fence', 'drop_and_rebind_mapping'):
            self.assertIsNone(shared.shared_command([*base, '--case', case]))
        self.assertIsNone(shared.shared_command([*base, '--case', 'row_description', '--extra']))
        from resident_shared_cases import SHARED_CATALOG_SEEDS
        for case, seed in SHARED_CATALOG_SEEDS.items():
            identity, selected = shared.shared_command([*base, '--case', case])
            self.assertEqual(selected, case)
            self.assertEqual(identity, tuple([*base, '--shared-seed', seed]))
        self.assertNotEqual(shared.shared_command([*base, '--case', 'lost_submit_reply'])[0],
                            shared.shared_command([*base, '--case', 'invalid_text_datum'])[0])
        different = [*base]; different[-1] = '/other-extensions'
        self.assertNotEqual(shared.shared_command([*base, '--case', 'row_description'])[0],
                            shared.shared_command([*different, '--case', 'row_description'])[0])

    def test_pool_reuses_only_matching_owned_environment_and_replaces_discarded_one(self):
        def environment(identity):
            return SimpleNamespace(closed=False, cleanup_confirmed=True, root='/owned', directory=Path('/evidence'),
                run=Mock(return_value={'seconds_by_phase': {'case_execution': 1}}), close=Mock())
        with patch.object(shared, 'SharedEnvironment', side_effect=environment) as factory:
            pool = shared.SharedEnvironmentPool()
            pool.run_if_supported(command('create_reject_default'))
            pool.run_if_supported(command('create_reject_collation'))
            self.assertEqual(factory.call_count, 1)
            identity, _ = shared.shared_command(command('create_reject_default'))
            first = pool.environments[identity]
            pool.run_if_supported(command('create_reject_default', hdfs=True))
            self.assertEqual(factory.call_count, 2)
            first.close.assert_called_once()
            pool.run_if_supported(command('create_reject_default'))
            self.assertEqual(factory.call_count, 3)
            old = pool.environments[identity]
            old.closed = True
            pool.run_if_supported(command('create_reject_default'))
            self.assertEqual(factory.call_count, 4)
            self.assertIsNot(pool.environments[identity], old)
            last = pool.environments[identity]
            self.assertFalse(pool.run_if_supported(command('create_crash_before_publication')))
            last.close.assert_called_once()
            self.assertEqual(pool.environments, {})

    def test_last_collected_use_closes_the_group(self):
        env = SimpleNamespace(close=Mock())
        pool = shared.SharedEnvironmentPool()
        identity, _ = shared.shared_command(command('create_reject_default'))
        pool.environments[identity] = env
        pool.finish_case(command('create_reject_collation'))
        env.close.assert_not_called()
        pool.finish_case(None)
        env.close.assert_called_once()
        self.assertEqual(pool.environments, {})

    def test_shared_case_start_and_close_use_one_deadline(self):
        import e2e_workflow_cases as workflows
        first = SimpleNamespace()
        next_command = command('create_reject_collation')
        second = SimpleNamespace(callspec=SimpleNamespace(params={'e2e_command': next_command}))
        request = SimpleNamespace(node=first, session=SimpleNamespace(items=[first, second]))
        events = []
        def run(*args, **kwargs):
            events.append('startup_and_case')
            return {'seconds_by_phase': {'case_execution': 1}}
        pool = SimpleNamespace(run_if_supported=run, wait_budget=lambda command, seconds: seconds,
                               finish_case=lambda next_case: events.append(('close_or_keep', next_case)))
        with patch.dict(os.environ, LEMO_E2E_CASE_TIMEOUT='9'), \
             patch.object(workflows.signal, 'signal'), \
             patch.object(workflows.signal, 'setitimer', side_effect=lambda _, value: events.append(('timer', value))):
            workflows.test_workflow(command('create_reject_default'), pool, Mock(), Mock(), request)
        self.assertEqual(events, [('timer', 9.0), 'startup_and_case',
                                  ('close_or_keep', next_command), ('timer', 0)])

    def test_unconfirmed_cleanup_blocks_replacement(self):
        pool = shared.SharedEnvironmentPool()
        identity, _ = shared.shared_command(command('create_reject_default'))
        pool.environments[identity] = SimpleNamespace(closed=True, cleanup_confirmed=False)
        with patch.object(shared, 'SharedEnvironment') as factory, \
             self.assertRaisesRegex(RuntimeError, 'not confirmed cleanup'):
            pool.run_if_supported(command('create_reject_default'))
        factory.assert_not_called()



WORKER = '''import json,os,socket,sys,time
with socket.socket(fileno=int(os.environ['LEMO_E2E_SHARED_FD'])) as peer, peer.makefile('rb') as stream:
 def reply(value): peer.sendall((json.dumps(value)+'\\n').encode())
 print('ordinary stdout is not a protocol channel',flush=True)
 if os.environ.get('DELAY_READY'):
  time.sleep(.6)
  reply({'status':'preparing','root':'fake-owned-root'})
  time.sleep(.6)
 reply({'status':'ready','root':'fake-owned-root'})
 for line in stream:
  request=json.loads(line)
  if request=={'shutdown':True}: break
  case=request['case']
  if case=='hang': time.sleep(5)
  reply({'case':case,'status':'failed' if case=='fail' else 'passed',
         'seconds_by_phase':{'case_execution':0.25}})
'''


class SharedProcess(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.worker = self.root / 'worker.py'
        self.worker.write_text(WORKER)
        environment = patch.dict(os.environ, LEMO_PYTEST_REPORT_DIR=str(self.root), LEMO_E2E_CASE_TIMEOUT='10')
        environment.start()
        self.addCleanup(environment.stop)

    def test_exited_fixture_with_cleanup_receipt_does_not_signal_retired_group(self):
        env = shared.SharedEnvironment([sys.executable, str(self.worker)])
        self.addCleanup(env.abort)
        env.send({'shutdown': True})
        env.process.wait(timeout=10)
        env.root = str(self.root)
        receipt = Path(env.root) / 'environment-cleanup.json'
        receipt.write_text(json.dumps({'cleanup_confirmed': True}))
        with patch('shared_test_environment.os.killpg', side_effect=PermissionError) as kill_group:
            env.abort()
        kill_group.assert_not_called()
        self.assertTrue(env.cleanup_confirmed)
        self.assertEqual(json.loads((env.directory / 'environment.json').read_text())['status'], 'discarded')

    def test_cleanup_acknowledged_exit_racing_with_signal_is_not_a_cleanup_failure(self):
        env = shared.SharedEnvironment([sys.executable, str(self.worker)])
        self.addCleanup(env.abort)
        env.send({'shutdown': True})
        env.process.wait(timeout=10)
        env.root = str(self.root)
        (self.root / 'environment-cleanup.json').write_text(json.dumps({'cleanup_confirmed': True}))
        with patch.object(env.process, 'poll', side_effect=[None, 0, 0]), \
                patch('shared_test_environment.os.killpg', side_effect=PermissionError) as kill_group:
            env.abort()
        kill_group.assert_called_once()
        self.assertTrue(env.cleanup_confirmed)

    def test_invalid_cleanup_receipt_does_not_prevent_owned_process_disposal(self):
        for contents in ('{', '[]', '{"cleanup_confirmed": false}'):
            with self.subTest(contents=contents):
                env = shared.SharedEnvironment([sys.executable, str(self.worker)])
                self.addCleanup(env.abort)
                env.root = str(self.root)
                (self.root / 'environment-cleanup.json').write_text(contents)
                env.abort()
                self.assertIsNotNone(env.process.poll())
                self.assertFalse(env.cleanup_confirmed)
                self.assertEqual(json.loads((env.directory / 'environment.json').read_text())['status'],
                                 'cleanup-unconfirmed')

    def test_join_adapter_aggregates_startup_wait_but_restores_per_request_budget(self):
        cmd=[sys.executable, str(ROOT/'scripts/test_pg_iceberg.py'), '--shared-family', 'join',
             '--shared-join-cases', json.dumps(['first', 'second'])]
        with patch.object(shared.SharedFixtureEnvironment, '__init__', return_value=None) as initialize:
            environment=shared.SharedEnvironment(cmd)
        self.assertEqual(initialize.call_args.kwargs['case_seconds'], 20)
        self.assertIn('LEMO_E2E_JOIN_STARTED', initialize.call_args.kwargs['env'])
        self.assertEqual(environment.wait_seconds, 10)
        self.assertEqual(environment.case_seconds, 10)

    def test_adapter_preserves_family_modes_and_report_configuration(self):
        cases = [('test_pg_resident.py', [], '--shared-native-cases'),
                 ('test_pg_resident_catalog.py', [], '--shared-read-cases'),
                 ('test_console_resident.py', [], '--shared-read-cases'),
                 ('test_pg_iceberg.py', ['--shared-family', 'create'], '--shared-ddl-admission'),
                 ('test_pg_iceberg.py', ['--shared-family', 'add-column'], '--shared-ddl-admission'),
                 ('test_pg_iceberg.py', ['--shared-family', 'read'], '--shared-read-cases')]
        for script, flags, mode in cases:
            with self.subTest(script=script, flags=flags), patch.object(
                    shared.SharedFixtureEnvironment, '__init__', return_value=None) as initialize:
                cmd = [sys.executable, str(ROOT/'scripts'/script), *flags]
                shared.SharedEnvironment(cmd)
                initialize.assert_called_once_with(cmd, mode=mode, directory=self.root,
                    case_seconds=10.0, directory_prefix='e2e-shared-')

    def test_preparing_does_not_restart_e2e_startup_budget(self):
        with patch.dict(os.environ, DELAY_READY='1', LEMO_E2E_CASE_TIMEOUT='1'):
            with self.assertRaises(socket.timeout):
                shared.SharedEnvironment([sys.executable, str(self.worker)])
        report, = self.root.glob('e2e-shared-*/environment.json')
        self.assertEqual(json.loads(report.read_text())['status'], 'cleanup-unconfirmed')

    def test_case_timeout_discards_owned_e2e_process(self):
        with patch.dict(os.environ, LEMO_E2E_CASE_TIMEOUT='.5'):
            env = shared.SharedEnvironment([sys.executable, str(self.worker)])
        self.addCleanup(env.abort)
        with self.assertRaises(socket.timeout):
            env.run('hang')
        self.assertIsNotNone(env.process.poll())
        with self.assertRaises(RuntimeError):
            env.run('later')
        with self.assertRaisesRegex(RuntimeError, 'cleanup is unconfirmed'):
            env.close()

    def test_child_protocol_is_separate_from_stdout_and_closes_owned_process(self):
        env = shared.SharedEnvironment([sys.executable, str(self.worker)])
        self.addCleanup(env.abort)
        self.assertEqual(env.run('first')['case'], 'first')
        self.assertEqual(env.run('second')['case'], 'second')
        env.close()
        self.assertTrue(env.closed)
        self.assertEqual(env.process.returncode, 0)
        self.assertIn('ordinary stdout', (env.directory / 'worker.log').read_text())
        record = json.loads((env.directory / 'environment.json').read_text())
        self.assertEqual(record['status'], 'closed')
        self.assertEqual([case['case'] for case in record['cases']], ['first', 'second'])

    def test_failed_response_discards_environment_instead_of_reusing_it(self):
        env = shared.SharedEnvironment([sys.executable, str(self.worker)])
        self.addCleanup(env.abort)
        with self.assertRaisesRegex(AssertionError, 'Shared case failed'):
            env.run('fail')
        self.assertTrue(env.closed)
        self.assertIsNotNone(env.process.poll())
        self.assertEqual(json.loads((env.directory / 'environment.json').read_text())['status'], 'cleanup-unconfirmed')


class CasePolicyServices(unittest.TestCase):
    def test_native_ordering_reuses_only_consecutive_matching_execution_policies(self):
        from itertools import groupby
        import shlex
        from e2e_case_selection import declared_workflow_cases
        from resident_shared_cases import shared_replay_policies
        from run_tests import source_tests
        commands, _ = source_tests(ROOT)
        default = ((),)
        gather = (('--native-optimizer-rule', 'distributed-topn=off'),)
        for entry, expected in (
            ('pg_native_query_ordering_distributed', [
                (default, {'single_bucket_range_sort', 'range_sort', 'single_input_sort'}),
                (gather, {'topn_global_gather', 'topn_single_source'}),
                (None, {'topn_local_candidates'}),
            ]),
            ('pg_native_query_ordering_cte', [
                (gather, {'cte_topn_global_gather', 'cte_topn_single_source', 'cte_topn_reduced_source'}),
                (default, {'cte_packed_sort', 'cte_single_bucket_gather_sort', 'cte_two_target_range_sort'}),
                (None, {'cte_topn_local_candidates'}),
            ]),
        ):
            cases = declared_workflow_cases(shlex.split(commands[entry]))
            groups = groupby(cases, key=lambda case: shared_replay_policies('native-query-ordering', case))
            self.assertEqual([(policy, set(group)) for policy, group in groups], expected, entry)
        for case in ('descending_source_slice', 'unordered_limit_offset_overflow', 'prepared_limits_and_recovery',
                     'materialized_cte_sort_and_topn', 'unreviewed_future_case'):
            self.assertIsNone(shared_replay_policies('native-query-ordering', case))
        self.assertIsNone(shared_replay_policies('native-query-windows', 'range_sort'))

    def test_fixed_replay_only_for_reviewed_cli_cases(self):
        from resident_shared_cases import SHARED_RESIDENT_READ_CASES, shared_replay_policies
        pg_only = {
            'invalid_dynamic_ntile', 'invalid_negative_ntile', 'ntile_zero_empty_demand',
            'negative_preceding', 'negative_following', 'negative_range_empty_demand',
        }
        self.assertLess(pg_only, SHARED_RESIDENT_READ_CASES['distributed-global-windows'])
        for family in ('distributed-global-windows', 'distributed-order'):
            for case in SHARED_RESIDENT_READ_CASES[family]:
                expected = () if case in pg_only else (('--aqe', 'off'),)
                self.assertEqual(shared_replay_policies(family, case), expected, case)
            self.assertIsNone(shared_replay_policies(family, 'unreviewed_future_case'))
        self.assertIsNone(shared_replay_policies('distributed-topn', 'selected_case_error'))

    def test_fixed_replay_preserves_limit_and_aggregate_switches(self):
        from resident_shared_cases import shared_replay_policies
        base = ('--aqe', 'off')
        for family, case in (
            ('partitioned-window', 'integer_rank'), ('distributed-generators', 'constant'),
            ('distributed-subqueries', 'consumer_window'), ('distributed-set-ops', 'except_all'),
        ):
            self.assertEqual(shared_replay_policies(family, case), (base,))
            self.assertIsNone(shared_replay_policies(family, 'unknown_case'))
        self.assertEqual(shared_replay_policies('distributed-limit', 'offset_unordered'),
                         (base,))
        self.assertEqual(shared_replay_policies('distributed-aggregates', 'grouped'),
                         (base + ('--state-aggregates', 'on'), base + ('--state-aggregates', 'off')))

    def test_worker_proofs_and_special_policies_do_not_inherit_a_fixed_pool(self):
        from resident_shared_cases import shared_replay_policies
        for family, cases in (
            ('partitioned-window', ('window_worker_coverage', 'partitioned_window_execution_modes')),
            ('distributed-set-ops', ('set_worker_coverage', 'except_all_exchange_reuse',
                                     'invalid_runtime_ntile', 'runtime_ntile_finite_demand', 'wide_window_distinct_ordered')),
            ('distributed-aggregates', ('global', 'empty')),
            ('distributed-generators', ('seed_rows', 'addition_overflow')),
            ('distributed-limit', ('unordered', 'offset_worker_coverage')),
            ('distributed-subqueries', ('subquery_worker_coverage', 'scalar_unmatched_checked_join',
                                        'cardinality_error', 'scalar_zero_or_one', 'mark_integer')),
        ):
            for case in cases:
                self.assertIsNone(shared_replay_policies(family, case), case)

    def test_release_then_drain_then_stop_only_case_services(self):
        events = []
        base = Mock()
        policy = Mock()
        policy.poll.return_value = None
        policy.terminate.side_effect = lambda: events.append('terminate')
        policy.wait.side_effect = lambda **kwargs: events.append('wait')
        base_log, policy_log = Mock(), Mock()
        children, logs, workers = [base, policy], [base_log, policy_log], ['base', 'policy']
        queries, policies = [('policy', 'owned-query')], {'config': 'policy'}
        shared.retire_case_services(children=children, logs=logs, workers=workers, marks=(1, 1, 1),
            queries=queries, policies=policies,
            release=lambda address, identity: events.append(('release', address, identity)),
            drain=lambda: events.append(('drain', len(children))))
        self.assertEqual(events, [('release', 'policy', 'owned-query'), ('drain', 2),
                                  'terminate', 'wait', ('drain', 1)])
        base.terminate.assert_not_called()
        base_log.close.assert_not_called()
        policy_log.close.assert_called_once()
        self.assertEqual((children, logs, workers), ([base], [base_log], ['base']))
        self.assertEqual((queries, policies), ([], {}))

    def test_reused_policy_services_still_release_and_drain_each_case(self):
        child, log = Mock(), Mock()
        children, logs, workers = [child], [log], ['worker']
        queries, policies = [('endpoint', 'query')], {'policy': 'entry'}
        events = []
        shared.retire_case_services(children=children, logs=logs, workers=workers, marks=(1, 1, 1),
            queries=queries, policies=policies,
            release=lambda address, identity: events.append(('release', identity)),
            drain=lambda: events.append('drain'), retain_policies=True)
        self.assertEqual(events, [('release', 'query'), 'drain', 'drain'])
        self.assertEqual(queries, [])
        self.assertEqual(policies, {'policy': 'entry'})
        self.assertEqual((children, logs, workers), ([child], [log], ['worker']))
        child.terminate.assert_not_called()
        log.close.assert_not_called()

    def test_unknown_release_retains_ownership_for_full_fixture_teardown(self):
        child, log, drain = Mock(), Mock(), Mock()
        queries, policies = [('policy', 'unknown')], {'config': 'policy'}
        children, logs, workers = [child], [log], ['policy']
        with self.assertRaisesRegex(RuntimeError, 'unknown release'):
            shared.retire_case_services(children=children, logs=logs, workers=workers, marks=(0, 0, 0),
                queries=queries, policies=policies, release=Mock(side_effect=RuntimeError('unknown release')),
                drain=drain)
        child.terminate.assert_not_called()
        drain.assert_not_called()
        self.assertEqual((queries, policies), ([('policy', 'unknown')], {'config': 'policy'}))
        self.assertEqual((children, logs, workers), ([child], [log], ['policy']))


class DurableRejectionBaseline(unittest.TestCase):
    def test_detects_receipts_and_warehouse_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);warehouse=root/'warehouse';warehouse.mkdir();db=root/'catalog.sqlite'
            with sqlite3.connect(db) as connection:
                connection.execute('CREATE TABLE write_intents (id,state)')
            baseline=shared.catalog_fixture_snapshot(db,warehouse)
            self.assertEqual(shared.catalog_fixture_snapshot(db,warehouse),baseline)
            with sqlite3.connect(db) as connection:
                connection.execute("INSERT INTO write_intents VALUES ('unexpected','prepared')")
            self.assertNotEqual(shared.catalog_fixture_snapshot(db,warehouse),baseline)
            with sqlite3.connect(db) as connection:connection.execute('DELETE FROM write_intents')
            (warehouse/'unexpected.parquet').write_bytes(b'unexpected')
            self.assertNotEqual(shared.catalog_fixture_snapshot(db,warehouse),baseline)

    def test_spark_fixture_reuses_then_closes_and_blocks_unknown_cleanup(self):
        from spark_sql_shared_writer import SharedSparkWriter
        runner=Mock()
        def resources(info):
            info['cleanup_confirmed']=False
            try:yield runner
            finally:info['cleanup_confirmed']=True
        owner=SharedSparkWriter(resources)
        with patch.object(owner,'drained'),patch.object(owner,'snapshot',return_value='baseline'):
            self.assertIs(owner.acquire(),runner)
            self.assertIs(owner.acquire(),runner)
            owner.close()
            self.assertIsNone(owner.generator)
        def unknown(info):
            info['cleanup_confirmed']=False
            yield runner
        owner=SharedSparkWriter(unknown)
        with patch.object(owner,'drained'),patch.object(owner,'snapshot',return_value='baseline'):
            owner.acquire()
            with self.assertRaisesRegex(RuntimeError,'unconfirmed'):owner.close()
            with self.assertRaisesRegex(RuntimeError,'intervention'):owner.acquire()

    def test_spark_snapshot_waits_for_maintenance_before_ownership_fence(self):
        from spark_sql_shared_writer import SharedSparkWriter
        owner = SharedSparkWriter(None)
        owner.info = {'root': Path('/fixture')}
        events = []
        def settle(store, health):
            self.assertEqual(store, Path('/fixture/warehouse'))
            health()
            events.append('settled')
        def capture(store):
            self.assertEqual(events, ['drained', 'settled'])
            return 'fixed-state'
        with patch.object(owner, 'drained', side_effect=lambda: events.append('drained')), \
             patch('spark_sql_shared_writer.settled_catalog_state', side_effect=settle), \
             patch('spark_sql_shared_writer.snapshot', side_effect=capture):
            self.assertEqual(owner.snapshot(), 'fixed-state')

    def test_successful_spark_write_fence_preserves_other_cases_and_history(self):
        from spark_sql_write_state import validate_write_transition
        import copy
        names=('orders','required_orders','event_times','money')
        tables=[('catalog','default','shared_cte_write__'+name,'t'+str(i),'m1',None) for i,name in enumerate(names)]
        tables.append(('catalog','default','shared_other__orders','foreign','m1',None))
        old={'ice_tables':tables,'ice_operations':[],'ice_objects':[],
             'ice_reads':[],'ice_read_transactions':[],'settings':[],
             'ice_rewrite_probes':[(r[0],r[3],r[1],r[2],r[4]) for r in tables],
             'ice_data_rewrite_checks':[(r[0],r[3],r[1],r[2],r[4]) for r in tables],
             '__locations':[(row[3],row[3]) for row in tables]}
        before=(list(old.items()), [('t0/metadata/seed','fixed')])
        new=copy.deepcopy(old);new['ice_tables'][0]=(*tables[0][:4],'m2','m1')
        for table in ('ice_rewrite_probes', 'ice_data_rewrite_checks'):
            new[table][0]=(*new[table][0][:4],'m2')
        new['ice_operations']=[('catalog','op','payload','t0','default',tables[0][2],'committed','selected')]
        new['ice_objects']=[('catalog','/warehouse/t0/data/file.parquet','op',5,'digest')]
        files=[*before[1],('t0/data/file.parquet','new')]
        validate_write_transition(before,(list(new.items()),files),'cte_write')
        for table,row in (
            ('ice_operations',('catalog','alien','payload','foreign','default','foreign','committed','')),
            ('ice_operations',('catalog','unknown','payload','t0','default',tables[0][2],'ready','')),
            ('ice_objects',('catalog','/foreign/file','alien',5,'digest')),
            ('ice_read_transactions',('catalog','read','default','table','pin','active')),
            ('settings',('unexpected',1)),
        ):
            bad=copy.deepcopy(new);bad[table].append(row)
            with self.subTest(table=table),self.assertRaises(AssertionError):
                validate_write_transition(before,(list(bad.items()),files),'cte_write')
        bad=copy.deepcopy(new);bad['ice_tables'][-1]=(*tables[-1][:4],'foreign-changed','m1')
        with self.assertRaisesRegex(AssertionError,'Another case'):
            validate_write_transition(before,(list(bad.items()),files),'cte_write')
        bad=copy.deepcopy(new);bad['ice_rewrite_probes'][-1]=(*bad['ice_rewrite_probes'][-1][:4],'foreign-changed')
        with self.assertRaisesRegex(AssertionError,'Another case rewrite'):
            validate_write_transition(before,(list(bad.items()),files),'cte_write')
        with self.assertRaisesRegex(AssertionError,'warehouse'):
            validate_write_transition(before,(list(new.items()),[('t0/metadata/seed','corrupt')]),'cte_write')
        with self.assertRaisesRegex(AssertionError,'escaped'):
            validate_write_transition(before,(list(new.items()),[*files,('foreign/unknown','bad')]),'cte_write')

    def test_call_failure_is_recorded_before_yield_fixture_teardown(self):
        from run_e2e_pytest import Results
        item=SimpleNamespace()
        hook=Results(None,'entry',[]).pytest_runtest_makereport(item,None)
        next(hook)
        report=SimpleNamespace(when='call',failed=True,skipped=False)
        with self.assertRaises(StopIteration):hook.send(SimpleNamespace(get_result=lambda:report))
        self.assertTrue(item._lemo_case_failed)


class IcebergCatalogSnapshot(unittest.TestCase):
    def make_catalog(self, root, request):
        with sqlite3.connect(root / 'catalog.db') as db:
            for name in ('ice_reads', 'ice_read_transactions', 'ice_read_identity',
                         'ice_tables', 'ice_commits'):
                db.execute('CREATE TABLE ' + name + ' (unused)')
            db.execute('CREATE TABLE ice_schema_clients (catalog TEXT,operation TEXT,request TEXT,note TEXT,payload BLOB,acknowledged INTEGER)')
            db.execute('INSERT INTO ice_schema_clients VALUES (?,?,CAST(? AS TEXT),?,?,1)',
                       ('local', 'schema-create', request, '分区键', b'\xff\x00'))
            self.assertEqual(db.execute('SELECT typeof(request) FROM ice_schema_clients').fetchone(), ('text',))

    def test_seed_probe_completion_precedes_fixed_catalog_baseline(self):
        from iceberg_read_environment import settled_catalog_state, catalog_state
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_catalog(root, b'prepare\xff')
            with sqlite3.connect(root / 'catalog.db') as db:
                db.execute('CREATE TABLE ice_rewrite_probes (catalog,table_id,ns,name,base)')
                db.execute("INSERT INTO ice_rewrite_probes VALUES ('local','id','dates','integers','head')")
            pending = catalog_state(root)
            def consume(_):
                with sqlite3.connect(root / 'catalog.db') as db:
                    db.execute('DELETE FROM ice_rewrite_probes')
            health = Mock()
            with patch('iceberg_read_environment.time.sleep', side_effect=consume) as wait:
                ready = settled_catalog_state(root, health)
            wait.assert_called_once()
            self.assertEqual(health.call_count, 2)
            self.assertEqual(ready, {**pending, 'ice_rewrite_probes': []})

    def test_seed_ddl_acknowledgement_precedes_fixed_catalog_baseline(self):
        from iceberg_read_environment import settled_catalog_state
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_catalog(root, b'prepare\xff')
            with sqlite3.connect(root / 'catalog.db') as db:
                db.execute('UPDATE ice_schema_clients SET acknowledged=0')
            def acknowledge(_):
                with sqlite3.connect(root / 'catalog.db') as db:
                    db.execute('UPDATE ice_schema_clients SET acknowledged=1')
            with patch('iceberg_read_environment.time.sleep', side_effect=acknowledge) as wait:
                ready = settled_catalog_state(root, Mock())
            wait.assert_called_once()
            self.assertEqual(ready['ice_schema_clients'][0][-1], 1)

    def test_seed_orphan_cleanup_precedes_fixed_catalog_baseline(self):
        from iceberg_read_environment import settled_catalog_state
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_catalog(root, b'prepare\xff')
            with sqlite3.connect(root / 'catalog.db') as db:
                db.execute('CREATE TABLE ice_aborted_gc (catalog,path,attempts,done)')
                db.execute("INSERT INTO ice_aborted_gc VALUES ('local','discarded',0,0)")
            def collect(_):
                with sqlite3.connect(root / 'catalog.db') as db:
                    db.execute('UPDATE ice_aborted_gc SET attempts=1,done=1')
            with patch('iceberg_read_environment.time.sleep', side_effect=collect) as wait:
                ready = settled_catalog_state(root, Mock())
            wait.assert_called_once()
            self.assertEqual(ready['ice_aborted_gc'], [('local', 'discarded', 1, 1)])

    def test_only_completed_owned_cleanup_receipts_exclude_discarded_objects(self):
        from iceberg_read_environment import object_digests
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'head').write_bytes(b'fixed metadata')
            state = {'ice_objects': [('local', 'discarded', 'op', 5, 'a' * 64, None)],
                     'ice_tables': [('local', 'dates', 'events', 'id', 'head')],
                     'ice_aborted_gc': [('local', 'discarded', 1, 1)]}
            self.assertEqual(set(object_digests(state, lambda uri: root / uri)), {'head'})
            for receipt in [('local', 'discarded', 1, 0), ('other', 'discarded', 1, 1)]:
                with self.subTest(receipt=receipt):
                    state['ice_aborted_gc'] = [receipt]
                    with self.assertRaises(FileNotFoundError):
                        object_digests(state, lambda uri: root / uri)

    def test_live_objects_and_table_heads_remain_required_and_content_checked(self):
        from iceberg_read_environment import object_digests
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'head').write_bytes(b'fixed metadata')
            (root / 'data').write_bytes(b'original data')
            state = {'ice_objects': [('local', 'data', 'op', 13, 'a' * 64, None)],
                     'ice_tables': [('local', 'dates', 'events', 'id', 'head')],
                     'ice_aborted_gc': []}
            before = object_digests(state, lambda uri: root / uri)
            (root / 'data').write_bytes(b'changed data')
            self.assertNotEqual(object_digests(state, lambda uri: root / uri), before)
            (root / 'head').unlink()
            state['ice_aborted_gc'] = [('local', 'head', 1, 1)]
            with self.assertRaises(FileNotFoundError):
                object_digests(state, lambda uri: root / uri)

    def test_stalled_seed_probe_rejects_shared_fixture_preparation(self):
        from iceberg_read_environment import settled_catalog_state
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_catalog(root, b'prepare\xff')
            with sqlite3.connect(root / 'catalog.db') as db:
                db.execute('CREATE TABLE ice_rewrite_probes (catalog,table_id,ns,name,base)')
                db.execute("INSERT INTO ice_rewrite_probes VALUES ('local','id','dates','integers','head')")
            with patch('iceberg_read_environment.time.monotonic', side_effect=[0, 11]), \
                 self.assertRaisesRegex(AssertionError, 'did not drain'):
                settled_catalog_state(root, Mock())

    def test_binary_text_snapshot_preserves_bytes_and_normal_text(self):
        from iceberg_read_environment import catalog_state, validate_catalog_transition
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            request = b'prepare\x00\xff\x80\xc3('
            self.make_catalog(root, request)
            before = catalog_state(root)
            row = before['ice_schema_clients'][0]
            self.assertEqual(row[:2], ('local', 'schema-create'))
            self.assertEqual(row[2].encode('utf-8', errors='surrogateescape'), request)
            self.assertEqual(row[3:], ('分区键', b'\xff\x00', 1))
            self.assertEqual(catalog_state(root), before)
            validate_catalog_transition(before, catalog_state(root))

    def test_binary_text_mutation_still_rejects_environment_reuse(self):
        from iceberg_read_environment import catalog_state, validate_catalog_transition
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.make_catalog(root, b'prepare\x00\xff')
            before = catalog_state(root)
            with sqlite3.connect(root / 'catalog.db') as db:
                db.execute('UPDATE ice_schema_clients SET request=CAST(? AS TEXT)', (b'prepare\x00\xfe',))
            after = catalog_state(root)
            self.assertNotEqual(before, after)
            with self.assertRaisesRegex(AssertionError, 'ice_schema_clients'):
                validate_catalog_transition(before, after)


class SharedBaseline(unittest.TestCase):
    def test_unexpected_catalog_mutation_rejects_reuse_and_closes_case_session(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with sqlite3.connect(root / 'catalog.db') as db:
                db.execute('CREATE TABLE ice_tables (catalog,ns,name)')
                db.execute('CREATE TABLE ice_operations (catalog,operation)')
            clients = []
            def new_client():
                client = SimpleNamespace(query=Mock(return_value=([], [], None, None)), close=Mock())
                clients.append(client)
                return client
            def mutate(*args):
                with sqlite3.connect(root / 'catalog.db') as db:
                    db.execute("INSERT INTO ice_tables VALUES ('local','sql_created','unexpected')")
            def serve(_, execute, allowed):
                execute('create_reject_default')
            replacement = SimpleNamespace(check_create_rejections=mutate, check_conditional_create_rejection=Mock())
            with patch.dict(sys.modules, metadata_create_sql_cases=replacement), \
                 patch.object(shared, 'serve_shared_cases', side_effect=serve), \
                 self.assertRaisesRegex(AssertionError, 'changed persistent fixture state'):
                shared.rejection_session(root, root, new_client, Mock(), Mock())
            for client in clients:
                client.close.assert_called_once()
            result = json.loads((root / 'shared-cases/create_reject_default.json').read_text())
            self.assertEqual(result['status'], 'failed')
            self.assertEqual(set(result['seconds_by_phase']),
                             {'case_preparation', 'case_execution', 'case_cleanup'})


class TimingRecords(unittest.TestCase):
    def test_phase_intervals_do_not_overlap(self):
        with tempfile.TemporaryDirectory() as temporary, \
             patch.object(shared.time, 'monotonic', side_effect=[0, 2, 2, 5, 5, 5]):
            timing = shared.FixtureTimings(temporary)
            timing.switch('case_execution')
            timing.finish('passed')
            record = json.loads((Path(temporary) / 'timing.json').read_text())
            self.assertEqual(record['total_seconds'], 5)
            self.assertEqual(record['phases'], [
                {'phase': 'data_preparation', 'seconds': 2}, {'phase': 'case_execution', 'seconds': 3}])


class RangeReleaseRpc(unittest.TestCase):
    def test_only_busy_admission_retries_and_uncertain_release_requires_evidence(self):
        from contextlib import nullcontext
        from iceberg_read_cases import _release_range_request

        class RpcError(Exception):
            def code(self):
                return self.args[0]

            def details(self):
                return self.args[1]

        codes = Mock()
        transport = Mock()
        transport.channel.return_value = nullcontext()
        transport.message_class.return_value = SimpleNamespace
        grpc = SimpleNamespace(RpcError=RpcError, StatusCode=codes)
        with patch.dict(sys.modules, grpc=grpc, grpc_transport=transport):
            for code, detail, wait in (
                (codes.RESOURCE_EXHAUSTED, 'query release registry busy; retry the same query', False),
                (codes.DEADLINE_EXCEEDED, 'deadline exceeded', True),
                (codes.INVALID_ARGUMENT, 'query cleanup already in progress', True),
                (codes.INVALID_ARGUMENT, 'unknown query (released or expired)', True),
            ):
                with self.subTest(detail=detail):
                    transport.call.side_effect = RpcError(code, detail)
                    self.assertIs(_release_range_request('master', 'handle', 5), wait)
                    self.assertEqual(transport.call.call_args.args[3].request_id, 'handle')
            transport.call.side_effect = RpcError(codes.INVALID_ARGUMENT, 'query is not terminal')
            with self.assertRaises(RpcError):
                _release_range_request('master', 'handle', 5)


class CancelledRangeCleanup(unittest.TestCase):
    def setUp(self):
        from contextlib import ExitStack
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.log = Path(stack.enter_context(tempfile.TemporaryDirectory())) / 'master.log'
        self.release = stack.enter_context(patch('iceberg_read_cases._release_range_request'))
        self.clock = stack.enter_context(patch('iceberg_read_cases.time'))
        self.clock.monotonic.side_effect = range(0, 50, 5)
        self.record('planning_job_started', state='running')
        self.record('query_cancel_requested', state='running')

    def finish(self):
        from iceberg_read_cases import _finish_cancelled_range
        _finish_cancelled_range(self.log, 'master', 'execution')

    def record(self, event, *, state='cancelled', query='execution', request='handle'):
        with self.log.open('a') as log:
            log.write(json.dumps(dict(event=event, state=state, query_id=query, request_id=request)) + '\n')

    def test_waits_for_terminal_then_retries_only_the_same_handle(self):
        self.record('query_released', query='other', request='other-handle')
        self.release.side_effect = [False, True]

        def advance(_):
            if self.clock.sleep.call_count == 1:
                self.release.assert_not_called()
                self.record('query_state')
            elif self.clock.sleep.call_count == 3:
                self.record('query_released')
            else:
                self.assertLess(self.clock.sleep.call_count, 4)

        self.clock.sleep.side_effect = advance
        self.finish()
        self.assertEqual(self.release.call_count, 2)
        for attempt in self.release.call_args_list:
            self.assertEqual(attempt.args, ('master', 'handle', 5))

    def test_pg_release_needs_no_second_release(self):
        self.record('query_state')
        self.record('query_released')
        self.finish()
        self.release.assert_not_called()

    def test_conflicting_handle_does_not_release_either_request(self):
        self.record('query_state', request='another')
        with self.assertRaisesRegex(AssertionError, 'ambiguous Range request'):
            self.finish()
        self.release.assert_not_called()

    def test_rpc_completion_cannot_replace_the_matching_release_record(self):
        self.record('query_state')
        self.record('query_released', query='other', request='other-handle')
        self.release.return_value = True
        self.clock.monotonic.side_effect = [0, 1, 2, 41]
        with self.assertRaisesRegex(AssertionError, 'cancelled query retained'):
            self.finish()
        self.release.assert_called_once()


class SeededIcebergSelection(unittest.TestCase):
    def test_basic_read_cases_use_one_contiguous_group_per_join_strategy(self):
        import shlex
        from itertools import groupby
        from e2e_case_selection import declared_workflow_cases
        from iceberg_shared_cases import SHARED_ICEBERG_READ_GROUPS
        from run_tests import source_tests

        commands, _ = source_tests(ROOT)
        for entry, expected in (('pg_iceberg', {'basic:range', 'basic:seeded'}),
                                ('pg_hdfs_iceberg', {'basic:seeded'})):
            with self.subTest(entry=entry):
                cases = declared_workflow_cases(shlex.split(commands[entry]))
                groups = [(key, list(block)) for key, block in groupby(cases, SHARED_ICEBERG_READ_GROUPS.get)
                          if key in ('basic:range', 'basic:seeded')]
                self.assertCountEqual([key for key, _ in groups], expected)
                for key, block in groups:
                    self.assertCountEqual(block, [case for case, family in SHARED_ICEBERG_READ_GROUPS.items()
                                                  if family == key])

    def test_combined_partition_seeds_require_a_complete_local_selection(self):
        from iceberg_shared_cases import SHARED_ICEBERG_READ_GROUPS
        base = command('unused')[:6]
        for family, count, flags in (('typed', 62, []), ('keys', 76, ['--partition-key-operations'])):
            cases = [case for case, group in SHARED_ICEBERG_READ_GROUPS.items()
                     if group.startswith(family + ':')]
            self.assertEqual(len(cases), count)
            prefix = [*base, *flags, '--master-scan', '/extensions']
            entries = [[*prefix, '--case', case] for case in cases]
            pool = shared.SharedEnvironmentPool(entries)
            for entry in entries:
                identity, case = pool.selection(entry)
                self.assertEqual(identity, (*prefix, '--shared-family', family + ':all'))
                self.assertEqual(case, entry[-1])
            changed = [*prefix[:-1], '/other', '--case', cases[-1]]
            for selection in (entries[:1], entries[:-1], [*entries[:-1], entries[0]],
                              [*entries[:-1], changed], [entries[0], command('other'), *entries[1:]]):
                pool = shared.SharedEnvironmentPool(selection)
                self.assertEqual(pool.selection(entries[0]), shared.shared_command(entries[0]))
                self.assertFalse(pool.partition_batches)
            for remote in (['--hdfs'], ['--real-hdfs', '--webhdfs-read']):
                commands = [[*prefix, *remote, '--case', case] for case in cases]
                self.assertFalse(shared.full_partition_batches(commands))
            with patch.dict(os.environ, LEMO_E2E_SHARED_ENVIRONMENTS='0'):
                self.assertIsNone(shared.SharedEnvironmentPool(entries).selection(entries[0]))

    def test_seed_groups_preserve_topology_and_reject_unreviewed_modes(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_iceberg.py'), '/bin/lemo', '/deps', '/module', '/metadata']
        def select(case, *flags):
            return shared.shared_command([*base, *flags, '--case', case])
        first = select('typed_pruning_timestamps__second', '--master-scan', '/extensions')
        second = select('typed_pruning_blobs__second', '--master-scan', '/extensions')
        self.assertEqual(first[0], second[0])
        remote = select('typed_pruning_blobs__second', '--master-scan', '/extensions', '--real-hdfs')
        self.assertNotEqual(first[0], remote[0])
        self.assertIsNone(select('typed_pruning_blobs__second', '--master-scan', '--hdfs'))
        self.assertIsNone(select('typed_pruning_blobs__second', '--master-scan', '/extensions', '--sql-ddl-only'))
        self.assertIsNone(select('uuids_join_keys', '--master-scan', '/extensions'))
        self.assertIsNotNone(select('uuids_join_keys', '--partition-key-operations', '--master-scan', '/extensions'))
        # Zero-row COW still creates discarded Attempt files and GC receipts.
        # Execute those cases with their own fixture rather than a read-only seed.
        self.assertIsNone(select('cow_identifier_no_match_update_quoted'))
        self.assertIsNone(select('cow_typed_no_match_update_smallint'))
        self.assertIsNone(select('cow_identifier_no_match_update_quoted', '--hdfs'))
        self.assertIsNone(select('cow_update_integer_key'))
        self.assertIsNone(select('cow_permissions'))


class SeededIcebergState(unittest.TestCase):
    @staticmethod
    def baseline():
        return {'ice_tables': [('local', 'default', 'orders', 'table-id', 'head', '')],
                'ice_commits': [('local', 'seed', 'seed-payload', 'table-id', 'default', 'orders', 'head')],
                'ice_operations': [], 'ice_unchanged_writes': [], 'ice_commit_results': [],
                'ice_deleted_rows': [], 'ice_reads': [], 'ice_read_transactions': [], 'ice_read_identity': [],
                'ice_objects': [], 'ice_write_attempts': [], 'ice_partition_attempt_sets': []}

    def test_terminal_reads_are_allowed_but_live_pins_and_head_changes_are_not(self):
        from copy import deepcopy
        from iceberg_read_environment import validate_catalog_transition
        before = self.baseline()
        after = deepcopy(before)
        after['ice_reads'] = [('local', 'pin', 'default', 'orders', 'head', 1)]
        after['ice_read_transactions'] = [('local', 'read', 'default', 'orders', 'pin', 'committed')]
        after['ice_read_identity'] = [('local', 'read', 'table-id', 'head', 1)]
        validate_catalog_transition(before, after)
        after['ice_reads'][0] = (*after['ice_reads'][0][:-1], 0)
        with self.assertRaisesRegex(AssertionError, 'Unreleased'):
            validate_catalog_transition(before, after)
        after = deepcopy(before)
        after['ice_tables'][0] = ('local', 'default', 'orders', 'table-id', 'new-head', 'head')
        with self.assertRaises(AssertionError):
            validate_catalog_transition(before, after)

    def test_noop_receipts_require_matching_terminal_identity_and_no_publication(self):
        from copy import deepcopy
        from iceberg_read_environment import validate_catalog_transition
        before = self.baseline()
        after = deepcopy(before)
        after['ice_operations'] = [('local', 'noop', 'payload', 'table-id', 'default', 'orders', 'committed', '0')]
        after['ice_unchanged_writes'] = [('local', 'noop', 'payload', 'table-id', 'default', 'orders', 'head')]
        after['ice_commit_results'] = [('local', 'noop', 'fixed-result')]
        after['ice_deleted_rows'] = [('local', 'noop', '0')]
        validate_catalog_transition(before, after, allow_noop=True)
        with self.assertRaises(AssertionError):
            validate_catalog_transition(before, after)
        bad = deepcopy(after)
        bad['ice_commits'].append(('local', 'noop', 'payload', 'table-id', 'default', 'orders', 'new-head'))
        with self.assertRaises(AssertionError):
            validate_catalog_transition(before, bad, allow_noop=True)
        bad = deepcopy(after)
        bad['ice_unchanged_writes'][0] = ('local', 'noop', 'other-payload', 'table-id', 'default', 'orders', 'head')
        with self.assertRaises(AssertionError):
            validate_catalog_transition(before, bad, allow_noop=True)
        bad = deepcopy(after)
        bad['ice_deleted_rows'][0] = ('local', 'noop', '1')
        with self.assertRaises(AssertionError):
            validate_catalog_transition(before, bad, allow_noop=True)

    def test_batch_case_budget_is_cumulative_and_independent_between_cases(self):
        import iceberg_read_environment as fixture
        budget=fixture.CaseTimeBudget(5)
        with patch.object(fixture.signal, 'signal'), \
             patch.object(fixture.signal, 'getitimer', return_value=(0, 0)), \
             patch.object(fixture.signal, 'setitimer') as timer, \
             patch.object(fixture.time, 'monotonic', side_effect=[0, 4, 4, 4, 6, 6, 6, 10, 10]):
            budget.run('selected_case', lambda: None)
            with self.assertRaisesRegex(TimeoutError, 'selected_case exceeded'):
                budget.run('selected_case', lambda: None)
            budget.run('other_case', lambda: None)
        armed=[call.args[1] for call in timer.call_args_list if call.args[1]]
        self.assertEqual(armed, [5, 1, 5])
        self.assertEqual(budget.spent, {'selected_case': 6, 'other_case': 4})
        with self.assertRaisesRegex(TimeoutError, 'exhausted'):
            budget.run('selected_case', lambda: self.fail('Expired case executed'))

    def test_batch_case_budget_interrupts_blocked_execution_and_restores_handler(self):
        import iceberg_read_environment as fixture
        budget=fixture.CaseTimeBudget(5)
        with patch.object(fixture.signal, 'signal', return_value='original') as handler, \
             patch.object(fixture.signal, 'getitimer', return_value=(0, 0)), \
             patch.object(fixture.signal, 'setitimer') as timer:
            def stalled():handler.call_args_list[0].args[1](None, None)
            with self.assertRaisesRegex(TimeoutError, 'selected_case exceeded'):
                budget.run('selected_case', stalled)
        self.assertEqual(handler.call_args_list[-1].args[1], 'original')
        self.assertEqual(timer.call_args_list[-1].args[1], 0)

    def test_batched_modes_keep_separate_fenced_results_and_abort_on_failure(self):
        import iceberg_read_environment as fixture
        for failure in ('on', 'off'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temporary:
                root=Path(temporary)
                clients=[]
                def factory():
                    peer=Mock();clients.append(peer);return peer
                def execute(case, peer, directory):
                    if directory.name==failure:raise RuntimeError('mode failed')
                def prepare_modes(run):run('selected_case', evidence_group='on')
                def serve(root, run, allowed):run('selected_case')
                with patch.object(fixture, 'serve_shared_cases', side_effect=serve) as server, \
                     patch.object(fixture, 'pg_objects', return_value=[]), \
                     patch.object(fixture, 'catalog_state', side_effect=lambda store: self.baseline()), \
                     patch.object(fixture, 'object_digests', return_value={}):
                    with self.assertRaisesRegex(RuntimeError, 'mode failed'):
                        fixture.shared_read_cases(root, root, factory, Mock(), execute, Mock(), Mock(),
                            Mock(), {'selected_case'}, before_cases=prepare_modes, case_group='off')
                failed=json.loads((root/f'shared-cases/selected_case/{failure}/timing.json').read_text())
                self.assertEqual(failed['status'], 'failed')
                if failure=='on':server.assert_not_called()
                else:
                    enabled=json.loads((root/'shared-cases/selected_case/on/timing.json').read_text())
                    self.assertEqual(enabled['status'], 'passed')
                self.assertTrue(all(peer.close.call_count==1 for peer in clients))

    def test_case_failure_closes_the_current_connection_and_records_failure(self):
        import iceberg_read_environment as fixture
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            preparation, baseline, current = Mock(), Mock(), Mock()
            factory = Mock(side_effect=[preparation, baseline, current])
            execute = Mock(side_effect=RuntimeError('case failed'))
            def serve(root, run, allowed):
                run('selected_case')
            with patch.object(fixture, 'serve_shared_cases', side_effect=serve), \
                 patch.object(fixture, 'pg_objects', return_value=[]), \
                 patch.object(fixture, 'catalog_state', side_effect=lambda store: self.baseline()), \
                 patch.object(fixture, 'object_digests', return_value={}):
                with self.assertRaisesRegex(RuntimeError, 'case failed'):
                    fixture.shared_read_cases(root, root, factory, Mock(), execute, Mock(), Mock(), Mock(), {'selected_case'})
            current.close.assert_called_once()
            record = json.loads((root / 'shared-cases/selected_case/timing.json').read_text())
            self.assertEqual(record['status'], 'failed')

    def test_terminal_transaction_and_identity_history_is_immutable_but_released_pin_can_be_collected(self):
        from copy import deepcopy
        from iceberg_read_environment import validate_catalog_transition
        before = self.baseline()
        before['ice_reads'] = [('local', 'pin', 'default', 'orders', 'head', 1)]
        before['ice_read_transactions'] = [('local', 'read', 'default', 'orders', 'pin', 'committed')]
        before['ice_read_identity'] = [('local', 'read', 'table-id', 'head', 1)]
        after = deepcopy(before)
        after['ice_reads'] = []
        validate_catalog_transition(before, after)
        for name in ('ice_read_transactions', 'ice_read_identity'):
            bad = deepcopy(after)
            bad[name] = []
            with self.assertRaisesRegex(AssertionError, 'Existing read history changed'):
                validate_catalog_transition(before, bad)
        after['ice_read_transactions'][0] = ('local', 'read', 'default', 'orders', 'pin', 'aborted')
        with self.assertRaisesRegex(AssertionError, 'Existing read history changed'):
            validate_catalog_transition(before, after)

    def test_failed_terminate_still_closes_socket_once(self):
        from iceberg_read_environment import close_connection
        peer = Mock()
        peer.close.side_effect = OSError('backend disconnected')
        with self.assertRaisesRegex(OSError, 'backend disconnected'):
            close_connection(peer)
        peer.close.assert_called_once()
        peer.socket.close.assert_called_once()

    def test_noop_empty_attempt_inventory_does_not_allow_physical_output(self):
        from copy import deepcopy
        from iceberg_read_environment import validate_catalog_transition
        before = self.baseline()
        after = deepcopy(before)
        after['ice_operations'] = [('local', 'noop', 'payload', 'table-id', 'default', 'orders', 'committed', '0')]
        after['ice_unchanged_writes'] = [('local', 'noop', 'payload', 'table-id', 'default', 'orders', 'head')]
        after['ice_commit_results'] = [('local', 'noop', 'fixed-result')]
        after['ice_objects'] = [('local', 'namespace', 'noop', -1, None, None)]
        after['ice_write_attempts'] = [('local', 'namespace', 'noop', 'worker', 0, 0)]
        after['ice_partition_attempt_sets'] = [('local', 'noop', 'namespace', 0)]
        validate_catalog_transition(before, after, allow_noop=True)
        after['ice_partition_attempt_sets'][0] = ('local', 'noop', 'namespace', 1)
        with self.assertRaisesRegex(AssertionError, 'contains output files'):
            validate_catalog_transition(before, after, allow_noop=True)

    def test_object_digest_does_not_open_reserved_namespaces(self):
        from iceberg_read_environment import object_digests
        state = self.baseline()
        state['ice_objects'] = [('local', 'reserved', 'seed', -1, None, None),
                                ('local', 'physical', 'seed', 5, 'a' * 64, None)]
        path = Mock()
        path.return_value.read_bytes.return_value = b'fixed'
        digests = object_digests(state, path)
        self.assertEqual(set(digests), {'head', 'physical'})


class ResidentSpecializedSelection(unittest.TestCase):
    def test_temporal_precision_admission_reuses_one_environment(self):
        base=[sys.executable, str(ROOT/'scripts/test_pg_resident.py'), '/bin/lemo', '/deps', '/module', '--case', 'temporal']
        first=shared.shared_command([*base, '--subcase', 'time_invalid_literal'])[0]
        for case in ('time_foreign_precision_rejection_and_restore', 'timestamptz_foreign_precision_rejection_and_restore'):
            self.assertEqual(shared.shared_command([*base, '--subcase', case])[0], first)
        self.assertIsNotNone(shared.shared_command([*base[:-1], 'timestamp', '--subcase', 'foreign_precision_rejection_and_restore']))
        self.assertIsNone(shared.shared_command([*base[:-1], 'timestamp', '--subcase', 'text_binary_parameter_roundtrip']))
        self.assertIsNone(shared.shared_command([*base[:-1], 'blob', '--subcase', 'binary_roundtrip_size_bound_and_recovery']))

    def test_same_oid_numeric_precision_changes_the_resident_baseline(self):
        from resident_fixture_state import snapshot
        def peer_with(typmod):
            peer=Mock()
            def query(sql):
                rows=[]
                if 'FROM pg_attribute a' in sql:
                    row=['1000', '2', 'value', '1700']
                    if 'a.atttypmod' in sql:row.append(str(typmod))
                    rows=[row+[None, None, None, '[]']]
                return rows, [], None, b'Z'
            peer.query.side_effect=query
            return peer
        numeric19=(19 << 16)+4
        numeric20=(20 << 16)+4
        initial=snapshot(peer_with(numeric20))
        self.assertNotEqual(initial, snapshot(peer_with(numeric19)))
        self.assertEqual(initial, snapshot(peer_with(numeric20)))

    def test_generator_execute_acl_is_part_of_the_resident_baseline(self):
        from resident_fixture_state import snapshot
        def peer_with(acl):
            peer=Mock()
            def query(sql):
                rows=[]
                if 'FROM pg_proc p' in sql and 'generate_series' in sql:
                    rows=[['1200', 'pg_catalog', 'generate_series', json.dumps(acl)]]
                return rows, [], None, b'Z'
            peer.query.side_effect=query
            return peer
        initial=snapshot(peer_with(['owner=X/owner', '=X/owner']))
        revoked=snapshot(peer_with(['owner=X/owner']))
        restored=snapshot(peer_with(['=X/owner', 'owner=X/owner']))
        self.assertTrue(initial['functions'])
        self.assertNotEqual(initial, revoked)
        self.assertEqual(initial, restored)

    def test_guc_and_chain_oracle_use_separate_fixed_environment_identities(self):
        base = [sys.executable, str(ROOT / 'scripts/test_pg_resident.py'), '/bin/lemo', '/deps', '/module']
        guc = shared.shared_command([*base, '--subcase', 'guc_savepoint_rollback'])
        self.assertIn('--shared-session-gucs', guc[0])
        first = shared.shared_command([*base, '--case', 'resident-lifecycle', '--subcase', 'aborted_transaction_chain_commit'])
        second = shared.shared_command([*base, '--case', 'resident-lifecycle', '--subcase', 'aborted_transaction_chain_end'])
        ordinary = shared.shared_command([*base, '--case', 'resident-lifecycle', '--subcase', 'view_create_and_duplicate'])
        self.assertEqual(first[0], second[0])
        self.assertIn('--shared-chain-oracle', first[0])
        self.assertNotEqual(first[0], ordinary[0])
        self.assertIsNone(shared.shared_command([*base, '--subcase', 'two_worker_query_acceptance']))
        self.assertIsNone(shared.shared_command([*base, '--case', 'resident-lifecycle', '--subcase', 'native_node_roundtrip']))
        for case in (
            'generator_cached_acl_lateral_integer',
            'generator_cached_acl_lateral_ordinality_integer',
            'generator_cached_acl_layered_integer',
            'generator_cached_acl_rows_from_integer',
            'generator_cached_acl_rows_from_ordinality_integer',
            'generator_cached_acl_layered_bigint',
            'generator_cached_acl_rows_from_bigint',
            'generator_cached_acl_rows_from_ordinality_bigint',
        ):
            self.assertIsNotNone(shared.shared_command([*base, '--case', 'extension-assessment', '--subcase', case]))
        self.assertIsNone(shared.shared_command([*base, '--case', 'extension-assessment', '--subcase', 'generator_cached_acl_unreviewed']))
        self.assertIsNotNone(shared.shared_command([*base, '--case', 'extension-assessment', '--subcase', 'sample_custom_handler']))
        self.assertIsNotNone(shared.shared_command([*base, '--case', 'network-frontend-boundaries', '--subcase', 'prepared_search_path']))

    def test_pg_state_acl_order_does_not_hide_a_changed_grant(self):
        from resident_fixture_state import snapshot
        def peer_with(acl):
            peer = Mock()
            def query(sql):
                rows = [['object', json.dumps(acl)]] if 'array_to_json' in sql else [['stable']]
                return rows, [], None, None
            peer.query.side_effect = query
            return peer
        first = snapshot(peer_with(['owner=X/owner', '=X/owner']))
        restored = snapshot(peer_with(['=X/owner', 'owner=X/owner']))
        changed = snapshot(peer_with(['owner=X/owner']))
        self.assertEqual(first, restored)
        self.assertNotEqual(first, changed)


class LocalDdlHistoryContracts(unittest.TestCase):
    def test_registration_keeps_all_cases_and_closes_shared_host_before_faults(self):
        from iceberg_ddl_admission_cases import LOCAL_DDL_SHARED_CASES, LOCAL_DDL_INDEPENDENT_CASES
        text = (ROOT / 'modules/storage/tests/registration/main.cmake').read_text()
        body = text.split('lemo_add_e2e_workflows(pg_iceberg_sql_ddl --cases', 1)[1].split('-- "${LEMO_S3_TEST_PYTHON}"', 1)[0]
        cases = body.split()
        self.assertEqual(len(cases), len(set(cases)))
        self.assertFalse(LOCAL_DDL_SHARED_CASES & LOCAL_DDL_INDEPENDENT_CASES)
        self.assertEqual(set(cases), LOCAL_DDL_SHARED_CASES | LOCAL_DDL_INDEPENDENT_CASES)
        self.assertEqual(set(cases[:len(LOCAL_DDL_SHARED_CASES)]), LOCAL_DDL_SHARED_CASES)
        self.assertRegex(text, r'set_tests_properties\(pg_iceberg_sql_ddl PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE\)')

    def state(self):
        columns = {
            'ice_catalogs': ['id', 'name'],
            'ice_tables': ['catalog', 'ns', 'name', 'table_id', 'metadata'],
            'ice_operations': ['catalog', 'operation', 'table_id', 'ns', 'name', 'state'],
            'ice_commits': ['catalog', 'operation', 'table_id', 'ns', 'name', 'metadata'],
            'ice_drops': ['operation', 'catalog', 'ns', 'name', 'table_id', 'state'],
            'ice_schema_clients': ['catalog', 'operation', 'acknowledged'],
            'ice_objects': ['catalog', 'path', 'operation'],
            'unknown_history': ['value'],
        }
        before = {name: [] for name in columns}
        before['ice_catalogs'] = [('catalog-id', 'local')]
        before['ice_tables'] = [('catalog-id', 'default', 'fixed', 'seed', '/.tables/seed/metadata/0')]
        before['ice_operations'] = [('catalog-id', 'old-create', 'old-id', 'sql_created', 'decimal_column', 'committed')]
        after = {name: list(rows) for name, rows in before.items()}
        after['ice_operations'].append(('catalog-id', 'create', 'owned-id', 'sql_created', 'decimal_column', 'committed'))
        after['ice_commits'].append(('catalog-id', 'create', 'owned-id', 'sql_created', 'decimal_column', '/.tables/owned-id/metadata/0'))
        after['ice_drops'].append(('drop', 'catalog-id', 'sql_created', 'decimal_column', 'owned-id', 'done'))
        after['ice_schema_clients'].append(('catalog-id', 'create', 1))
        after['ice_objects'].append(('catalog-id', '/.tables/owned-id/data/0', 'create'))
        return before, after, columns

    def test_only_exact_owned_terminal_history_may_grow(self):
        from iceberg_ddl_environment import validate_ddl_transition
        before, after, columns = self.state()
        validate_ddl_transition(before, after, columns, {('sql_created', 'decimal_column')})
        with self.assertRaises(AssertionError):
            validate_ddl_transition(before, after, columns, set())

    def test_cross_case_history_and_unfinished_work_are_rejected(self):
        import copy
        from iceberg_ddl_environment import validate_ddl_transition
        before, after, columns = self.state()
        mutations = {
            'old_same_name_operation_changed': lambda s: s['ice_operations'].__setitem__(0,
                ('catalog-id', 'old-create', 'old-id', 'sql_created', 'decimal_column', 'aborted')),
            'foreign_table': lambda s: s['ice_operations'].append(
                ('catalog-id', 'other', 'other-id', 'sql_created', 'unowned', 'committed')),
            'foreign_catalog': lambda s: s['ice_operations'].append(
                ('foreign', 'other', 'owned-id', 'sql_created', 'decimal_column', 'committed')),
            'unknown_receipt': lambda s: s['ice_schema_clients'].append(('catalog-id', 'unknown', 1)),
            'unacknowledged': lambda s: s['ice_schema_clients'].__setitem__(0, ('catalog-id', 'create', 0)),
            'unfinished_drop': lambda s: s['ice_drops'].__setitem__(0,
                ('drop', 'catalog-id', 'sql_created', 'decimal_column', 'owned-id', 'queued')),
            'unfinished_operation': lambda s: s['ice_operations'].__setitem__(1,
                ('catalog-id', 'create', 'owned-id', 'sql_created', 'decimal_column', 'committing')),
            'unknown_state': lambda s: s['unknown_history'].append(('unexpected',)),
            'lost_seed': lambda s: s['ice_tables'].clear(),
        }
        for name, mutate in mutations.items():
            with self.subTest(name=name):
                changed = copy.deepcopy(after)
                mutate(changed)
                with self.assertRaises(AssertionError):
                    validate_ddl_transition(before, changed, columns, {('sql_created', 'decimal_column')})

    def test_retired_prior_case_reads_remain_immutable_without_becoming_current_seeds(self):
        import copy
        from iceberg_ddl_environment import validate_ddl_transition
        before, after, columns = self.state()
        read_columns = {
            'ice_reads': ['catalog', 'read_id', 'ns', 'name', 'metadata', 'released'],
            'ice_read_transactions': ['catalog', 'transaction_id', 'ns', 'name', 'pin_id', 'state'],
            'ice_read_identity': ['catalog', 'transaction_id', 'table_id', 'metadata'],
        }
        prior = {
            'ice_reads': [('catalog-id', 'old-pin', 'sql_created', 'retired', '/.tables/retired/metadata/0', 1)],
            'ice_read_transactions': [('catalog-id', 'old-read', 'sql_created', 'retired', 'old-pin', 'committed')],
            'ice_read_identity': [('catalog-id', 'old-read', 'retired', '/.tables/retired/metadata/0')],
        }
        columns.update(read_columns)
        for name, rows in prior.items():
            before[name] = list(rows)
            after[name] = list(rows)
        after['ice_reads'].append(('catalog-id', 'new-pin', 'sql_created', 'decimal_column', '/.tables/owned-id/metadata/0', 1))
        after['ice_read_transactions'].append(('catalog-id', 'new-read', 'sql_created', 'decimal_column', 'new-pin', 'committed'))
        after['ice_read_identity'].append(('catalog-id', 'new-read', 'owned-id', '/.tables/owned-id/metadata/0'))
        allowed = {('sql_created', 'decimal_column')}
        validate_ddl_transition(before, after, columns, allowed)
        for name in read_columns:
            with self.subTest(changed_prior=name):
                changed = copy.deepcopy(after)
                row = list(changed[name][0]); row[1] = 'changed-prior-identity'; changed[name][0] = tuple(row)
                with self.assertRaises(AssertionError):
                    validate_ddl_transition(before, changed, columns, allowed)
        for catalog, target, released in [('foreign', 'decimal_column', 1),
                                          ('catalog-id', 'unowned', 1), ('catalog-id', 'decimal_column', 0)]:
            with self.subTest(new_read=(catalog, target, released)):
                changed = copy.deepcopy(after)
                changed['ice_reads'][-1] = (catalog, 'new-pin', 'sql_created', target, '/.tables/owned-id/metadata/0', released)
                with self.assertRaises(AssertionError):
                    validate_ddl_transition(before, changed, columns, allowed)


class ArchitectureTimingContracts(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {'LEMO_WORKER_TASK_ACTIVITY_ENABLED': '0'})
        env.start()
        self.addCleanup(env.stop)

    def test_prepared_thresholds_preserve_cardinality_and_change_values(self):
        from architecture_query_timing import _parameter_round
        for name in ('param_scan', 'param_group'):
            hot, fresh = set(), set()
            for number in range(11):
                sql, expected = _parameter_round(name + '_hot', number)
                other, rows = _parameter_round(name + '_fresh', number)
                hot.add(sql)
                fresh.add(other)
                self.assertEqual(expected, rows)
                if name == 'param_scan':
                    self.assertEqual(rows, [['0'], ['1'], ['2']] if number % 2 else [['0'], ['1']])
                else:
                    self.assertEqual(rows, [['1', '10'], ['2', '20']] if number % 2 else [['1', '10']])
            self.assertEqual(hot, {f'EXECUTE {name}(10)', f'EXECUTE {name}(20)'})
            self.assertEqual(len(fresh), 11)
            self.assertTrue(fresh.isdisjoint(hot))

    def test_prepared_measurement_restores_session_after_execution_failure(self):
        from architecture_query_timing import measure
        calls = []

        def query(sql):
            calls.append(sql)
            if sql == 'SHOW trace':
                return [['on']]
            if sql == 'SHOW plan_cache_mode':
                return [['force_custom_plan']]
            if sql.startswith('EXECUTE '):
                raise RuntimeError('execution failed')
            if sql == 'DEALLOCATE param_group':
                raise RuntimeError('release failed')
            return []

        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
                'LEMO_ARCHITECTURE_TIMING_CASES': 'parameter_generic', 'LEMO_ARCHITECTURE_TIMING_TRACE': '0'}):
            output = Path(folder) / 'timing.json'
            with self.assertRaisesRegex(RuntimeError, 'execution failed'):
                measure(query, output, __file__, {})
            report = json.loads(output.read_text())
            self.assertEqual(report['samples'][0]['status'], 'query-failed')
            self.assertEqual(report['cleanup_errors'], ['release failed'])
            self.assertEqual(calls[-4:], ['DEALLOCATE param_group', 'DEALLOCATE param_scan',
                                          'SET plan_cache_mode = force_custom_plan', 'SET trace = on'])

    def test_activity_only_disables_session_trace_and_reads_each_confirmed_id(self):
        from architecture_query_timing import measure
        calls = []

        def query(sql):
            calls.append(sql)
            if sql == 'SHOW trace':
                return [['on']]
            if sql.startswith('SET trace'):
                return []
            if sql == 'SHOW lemo.session_last_query_id':
                return [[f'q{len(calls)}']]
            return [['1'], ['2'], ['3']]

        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
                'LEMO_ARCHITECTURE_TIMING_TRACE': '0', 'LEMO_ARCHITECTURE_TIMING_CASES': 'scan',
                'LEMO_WORKER_TASK_ACTIVITY_ENABLED': 'on'}):
            timing = Path(folder) / 'timing.json'
            measure(query, timing, __file__, {})
            report = json.loads(timing.read_text())
            self.assertTrue(report['worker_activity_only'])
            self.assertFalse(report['session_trace'])
            self.assertEqual(calls[:2], ['SHOW trace', 'SET trace = off'])
            self.assertEqual(calls[-1], 'SET trace = on')
            self.assertEqual(calls[3:-1:2], ['SHOW lemo.session_last_query_id'] * 11)
            self.assertEqual([r['request_id'] for r in report['samples']], [f'q{i}' for i in range(4, 25, 2)])
            with self.assertRaisesRegex(ValueError, 'untraced'):
                measure(query, timing, __file__, {}, reference_query=query)

    def test_uninstrumented_control_turns_off_inherited_trace_and_restores_it(self):
        from architecture_query_timing import measure
        calls = []

        def query(sql):
            calls.append(sql)
            if sql == 'SHOW trace':
                return [['on']]
            if sql.startswith('SET trace'):
                return []
            return [['1'], ['2'], ['3']]

        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
                'LEMO_ARCHITECTURE_TIMING_TRACE': '0', 'LEMO_ARCHITECTURE_TIMING_CASES': 'scan'}):
            timing = Path(folder) / 'timing.json'
            measure(query, timing, __file__, {})
            report = json.loads(timing.read_text())
            self.assertFalse(report['worker_activity_only'])
            self.assertFalse(report['session_trace'])
            self.assertEqual(calls[:2], ['SHOW trace', 'SET trace = off'])
            self.assertEqual(calls[2:-1], [report['cases'][0]['sql']] * 11)
            self.assertEqual(calls[-1], 'SET trace = on')

    def test_activity_only_requires_matching_publication_and_complete_fragment(self):
        from architecture_query_timing import summarize_execution
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            timing = root / 'architecture-timing.json'
            sample = dict(case='scan', round=2, warmup=False, elapsed_ns=150, request_id='request')
            timing.write_text(json.dumps(dict(worker_activity_only=True, samples=[sample])))
            logs = root / 'master/logs'
            logs.mkdir(parents=True)
            stage = dict(event='stage_state', request_id='request', query_id='job', stage_id=2,
                         stage_round=1, failed_attempts=0, retried_attempts=0, round_selected_tasks=1)
            selection = dict(stage, event='attempt_state', state='selected', task_id=3, attempt_id=1,
                             worker_id='worker', incarnation='original')
            history = [dict(stage, state='running'), selection, dict(stage, state='completed')]
            (logs / 'query-history.log').write_text('\n'.join(map(json.dumps, history)))
            publication = dict(selection, event='candidate_output_published')
            activity = dict(event='worker_task_activity', query_id='job', stage_id=2, task_id=3, attempt_id=1,
                            query_begin_steady_ns=100, query_end_steady_ns=200, query_ns=100,
                            duckdb_task_first_ns=110, duckdb_task_last_ns=180,
                            duckdb_task_active_ns=45, duckdb_task_starts=3)

            def result(*records):
                (root / 'worker.log').write_text('\n'.join(map(json.dumps, records)))
                summarize_execution(root, timing)
                return json.loads((root / 'architecture-execution.json').read_text())['samples'][0]

            self.assertEqual(result(activity, publication),
                             dict(sample, attempts=1, duckdb_task_active_ns=45,
                                  duckdb_task_starts=3, outside_duckdb_tasks_ns=105))
            for records in [(activity,), (publication,), (publication, activity, activity),
                            (publication, dict(activity, query_ns=10)),
                            (publication, dict(activity, duckdb_task_last_ns=201)),
                            (publication, dict(activity, attempt_id=2)),
                            (dict(publication, incarnation='other'), activity)]:
                with self.subTest(records=records):
                    row = result(*records)
                    self.assertIn('unavailable', row)
                    self.assertNotIn('outside_duckdb_tasks_ns', row)

    def test_duckdb_activity_requires_disjoint_complete_task_envelopes(self):
        from architecture_query_timing import _duckdb_activity
        first = dict(duckdb_task_first_ns=10, duckdb_task_last_ns=30,
                     duckdb_task_active_ns=16, duckdb_task_starts=5)
        second = dict(duckdb_task_first_ns=30, duckdb_task_last_ns=50,
                      duckdb_task_active_ns=11, duckdb_task_starts=3)

        def measure(record):
            return _duckdb_activity(64, [(20, 51, record), (8, 39, first)])

        self.assertEqual(measure(second), dict(duckdb_task_active_ns=27, outside_duckdb_tasks_ns=37,
                                               duckdb_task_starts=8))
        with self.assertRaisesRegex(ValueError, 'overlapping'):
            measure(dict(second, duckdb_task_first_ns=29))
        for record in ({}, dict(second, duckdb_task_starts=0), dict(second, duckdb_task_active_ns=True),
                       dict(second, duckdb_task_active_ns=0), dict(second, duckdb_task_active_ns=21),
                       dict(second, duckdb_task_first_ns=19), dict(second, duckdb_task_last_ns=52)):
            with self.subTest(record=record), self.assertRaisesRegex(ValueError, 'inconsistent'):
                measure(record)

    def test_trace_execution_coverage_uses_selected_attempts_and_one_clock(self):
        from architecture_query_timing import _request_window
        stage = dict(event='stage_state', query_id='q', stage_id=1, stage_round=1, state='completed',
                     failed_attempts=0, retried_attempts=0, round_selected_tasks=2)
        first = dict(event='attempt_state', query_id='q', stage_id=1, stage_round=1, task_id=0,
                     attempt_id=0, worker_id='w', incarnation='a', state='selected')
        second = dict(first, task_id=1)
        fragments = {('q', 1, i, 0): [dict(trace_parent=str(i), query_begin_steady_ns=100 + i * 20,
                                             query_end_steady_ns=160 + i * 20, query_ns=60)] for i in (0, 1)}
        submits = {str(i): [dict(begin_steady_ns=110 + i * 20, duration_ns=2, completed=1)] for i in (0, 1)}
        running = dict(stage, state='running')
        fetches = {'0': [dict(fetch_ns=21, fetch_calls=4, batches=3)],
                   '1': [dict(fetch_ns=6, fetch_calls=1, batches=0)]}
        def measure(rows, timings=fragments, tasks=(first, second)):
            return _request_window({'elapsed_ns': 100}, [running, *rows], tasks, timings, submits, fetches)
        # Coverage [110, 160) U [130, 180) excludes pre-submit setup and counts overlap once.
        rows = [stage, first, second]
        for i in (0, 1):
            fragments[('q', 1, i, 0)][0].update(duckdb_task_first_ns=120 + i * 30,
                                                duckdb_task_last_ns=140 + i * 30,
                                                duckdb_task_active_ns=16, duckdb_task_starts=3)
        self.assertEqual(measure(rows), dict(execution_window_ns=70, outside_execution_ns=30, attempts=2,
                                             post_submit_window_ns=68, outside_post_submit_ns=32,
                                             duckdb_task_active_ns=32, outside_duckdb_tasks_ns=68, duckdb_task_starts=6,
                                             fetch_unavailable='overlapping post-Submit windows'))
        del fragments[('q', 1, 1, 0)][0]['duckdb_task_active_ns']
        # The original intervals overlap, but the post-Submit intervals can be disjoint or empty.
        submits['1'][0]['duration_ns'] = 40
        self.assertEqual(measure(rows), dict(execution_window_ns=70, outside_execution_ns=30, attempts=2,
                                             post_submit_window_ns=58, outside_post_submit_ns=42,
                                             duckdb_activity_unavailable='missing or inconsistent DuckDB task activity',
                                             fetch_calls=5, fetch_window_ns=27, outside_fetch_ns=73))
        valid, = fetches['1']
        for entries in ([], [valid, valid], [dict(valid, fetch_ns=11)], [dict(valid, fetch_ns=-1)],
                        [dict(valid, fetch_calls=2)], [dict(valid, fetch_ns=True)], [{}]):
            with self.subTest(entries=entries):
                fetches['1'] = entries
                result = measure(rows)
                self.assertIn('fetch_unavailable', result)
                self.assertNotIn('outside_fetch_ns', result)
                self.assertEqual(result['outside_post_submit_ns'], 42)
        fetches['1'] = [valid]
        for submit in submits.values():
            submit[0]['duration_ns'] = 50
        self.assertEqual(measure(rows)['outside_post_submit_ns'], 100)
        submits['0'][0]['duration_ns'] = 51
        with self.assertRaisesRegex(ValueError, 'inconsistent Submit'):
            measure(rows)
        for submit in submits.values():
            submit[0]['duration_ns'] = 2
        foreign = dict(second, incarnation='b')
        with self.assertRaisesRegex(ValueError, 'multiple Worker clocks'):
            measure([stage, first, foreign], tasks=[first, foreign])
        for history in ([stage, first], [stage, first, first],
                        [*rows, dict(running, stage_id=2)], [*rows, dict(stage, state='waiting')],
                        [*rows, dict(first, state='invalidated')], [dict(stage, round_selected_tasks=1), first],
                        [dict(stage, retried_attempts=1), first, second]):
            with self.subTest(history=history), self.assertRaises(ValueError):
                measure(history)
        for records in ([], fragments[('q', 1, 0, 0)] * 2, [dict(fragments[('q', 1, 0, 0)][0], query_ns=5)]):
            with self.subTest(records=records), self.assertRaises(ValueError):
                measure(rows, {**fragments, ('q', 1, 0, 0): records})

    def test_trace_summary_reports_missing_ids_and_damaged_logs(self):
        from architecture_query_timing import summarize_execution
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            logs = root / 'master/logs'
            logs.mkdir(parents=True)
            history = logs / 'query-history.log'
            history.write_text('')
            timing = root / 'architecture-timing.json'
            output = root / 'architecture-execution.json'
            samples = [dict(case='scan', round=i, elapsed_ns=10, warmup=False, request_id=q)
                       for i, q in enumerate((None, 'q1', 'q1', 'q2'))]
            timing.write_text(json.dumps({'samples': samples}))
            summarize_execution(root, timing)
            rows = json.loads(output.read_text())['samples']
            self.assertTrue(all('request ID' in r['unavailable'] for r in rows[:3]))
            self.assertIn('selection', rows[3]['unavailable'])
            history.write_text('{"event":')
            summarize_execution(root, timing)
            rows = json.loads(output.read_text())['samples']
            self.assertTrue(all('incomplete trace logs' in r['unavailable'] and 'outside_execution_ns' not in r
                                for r in rows))

    def run_measurement(self, query, *, report_error=False, missing_source=False):
        from architecture_query_timing import measure
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            binary = root / 'binary'
            binary.write_bytes(b'fixed binary')
            source = root / 'source'
            if not missing_source:
                source.write_bytes(b'fixed source')
            environment = {'LEMO_ARCHITECTURE_TIMING_TRACE': '1', 'LEMO_ARCHITECTURE_TIMING_CASES': 'join'}
            with patch.dict(os.environ, environment):
                if report_error:
                    with patch('architecture_query_timing.Path.write_text', side_effect=OSError('disk full')):
                        measure(query, root / 'report.json', binary, {'items': source})
                else:
                    measure(query, root / 'report.json', binary, {'items': source})

    def test_query_error_survives_report_failure_and_trace_is_restored(self):
        calls = []
        def query(sql):
            calls.append(sql)
            if sql == 'SHOW trace':
                return [['off']]
            if sql.startswith('SET trace = '):
                return []
            raise RuntimeError('original query failed')
        with self.assertRaisesRegex(RuntimeError, 'original query failed'):
            self.run_measurement(query, report_error=True)
        self.assertEqual(calls[-1], 'SET trace = off')
        self.assertEqual(calls.count('SET trace = off'), 1)

    def test_report_failure_after_success_still_restores_trace(self):
        calls = []
        def query(sql):
            calls.append(sql)
            if sql == 'SHOW trace':
                return [['on']]
            if sql == 'SHOW lemo.session_last_query_id':
                return [['q-' + str(len(calls))]]
            if sql.startswith('SET trace = '):
                return []
            return [['1', '10'], ['2', '20'], ['3', '30']]
        with self.assertRaisesRegex(OSError, 'disk full'):
            self.run_measurement(query, report_error=True)
        self.assertEqual(calls[-1], 'SET trace = on')
        self.assertEqual(sum(sql.startswith('SELECT ') for sql in calls), 11)

    def test_source_read_failure_never_changes_trace(self):
        query = Mock()
        with self.assertRaises(FileNotFoundError):
            self.run_measurement(query, missing_source=True)
        query.assert_not_called()

    def test_duckdb_path_order_results_and_failures_are_recorded(self):
        from architecture_query_timing import measure
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            binary, source, output = root / 'binary', root / 'source', root / 'report.json'
            binary.write_bytes(b'binary')
            source.write_bytes(b'source')
            calls = []
            def query(sql):
                if sql == 'SHOW trace':
                    return [['off']]
                if sql.startswith('SET trace'):
                    return []
                calls.append('lemo')
                return [['1', '10'], ['2', '20'], ['3', '30']]
            def reference(sql):
                calls.append('duckdb')
                return [(1, 10), (2, 20), (3, 30)]
            with patch.dict(os.environ, {'LEMO_ARCHITECTURE_TIMING_TRACE': '0', 'LEMO_ARCHITECTURE_TIMING_CASES': 'join'}):
                measure(query, output, binary, {'items': source}, reference_query=reference,
                        reference_metadata={'version': 'test-only'})
                report = json.loads(output.read_text())
                self.assertEqual(calls[:4], ['duckdb', 'lemo', 'lemo', 'duckdb'])
                self.assertEqual(len(report['samples']), 11)
                self.assertEqual(len(report['reference_samples']), 11)
                self.assertTrue(all(s['status'] == 'passed' for s in report['reference_samples']))
                self.assertEqual(report['reference_samples'][0]['rows'], [['1', '10'], ['2', '20'], ['3', '30']])
                failure = RuntimeError('reference failed')
                with self.assertRaises(RuntimeError) as caught:
                    measure(query, output, binary, {'items': source}, reference_query=Mock(side_effect=failure))
                self.assertIs(caught.exception, failure)
                self.assertEqual(json.loads(output.read_text())['reference_samples'][0]['status'], 'query-failed')
                with self.assertRaises(AssertionError):
                    measure(query, output, binary, {'items': source}, reference_query=lambda sql: [(999,)])
                self.assertEqual(json.loads(output.read_text())['reference_samples'][0]['status'], 'result-mismatch')

    def test_scan_preserves_duplicates_but_does_not_require_order(self):
        from architecture_query_timing import measure
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            binary = root / 'binary'
            binary.write_bytes(b'fixed binary')
            output = root / 'report.json'
            with patch.dict(os.environ, {'LEMO_ARCHITECTURE_TIMING_TRACE': '0',
                                         'LEMO_ARCHITECTURE_TIMING_CASES': 'scan'}):
                def query(sql):
                    if sql == 'SHOW trace':
                        return [['off']]
                    if sql.startswith('SET trace'):
                        return []
                    return rows

                rows = [['3'], ['1'], ['2']]
                measure(query, output, binary, {},
                        reference_query=lambda sql: [(2,), (1,), (3,)])
                report = json.loads(output.read_text())
                self.assertEqual(report['samples'][0]['rows'], [['3'], ['1'], ['2']])
                self.assertEqual(len(report['reference_samples']), 11)
                rows = [['1'], ['2'], ['2']]
                with self.assertRaises(AssertionError):
                    measure(query, output, binary, {})
                self.assertEqual(json.loads(output.read_text())['samples'][0]['status'], 'result-mismatch')

    def test_duckdb_path_comparison_rejects_trace(self):
        from architecture_query_timing import measure
        query = Mock()
        with patch.dict(os.environ, {'LEMO_ARCHITECTURE_TIMING_TRACE': '1'}):
            with self.assertRaisesRegex(ValueError, 'untraced'):
                measure(query, 'unused', 'unused', {}, reference_query=query)
        query.assert_not_called()


    def test_two_sql_paths_each_alternate_order_across_rounds(self):
        from architecture_query_timing import measure
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            binary, source = root / 'binary', root / 'source'
            binary.write_bytes(b'binary')
            source.write_bytes(b'source')
            calls = []
            def query(path, sql):
                if path == 'lemo' and sql == 'SHOW trace':
                    return [['off']]
                if path == 'lemo' and sql.startswith('SET trace'):
                    return []
                case = 'aggregate_join' if 'COUNT(*)' in sql else 'join'
                calls.append((case, path))
                return [['3', '60']] if case == 'aggregate_join' else [['1', '10'], ['2', '20'], ['3', '30']]
            with patch.dict(os.environ, {'LEMO_ARCHITECTURE_TIMING_TRACE': '0', 'LEMO_ARCHITECTURE_TIMING_CASES': 'join,aggregate_join'}):
                measure(lambda sql: query('lemo', sql), root / 'report.json', binary, {'items': source},
                        reference_query=lambda sql: query('duckdb', sql))
            for case in ('join', 'aggregate_join'):
                order = [path for name, path in calls if name == case]
                self.assertEqual(order[:4], ['duckdb', 'lemo', 'lemo', 'duckdb'])
                self.assertEqual(len(order), 22)
