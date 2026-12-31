"""Exercise product entry points and configuration through the real CLI."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

BINARY = Path(sys.argv.pop(1)).resolve()


class Identity(unittest.TestCase):
    def run_cli(self, *arguments, settings=None, binary=BINARY):
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(('LEMO_',))}
        env.update(settings or {})
        return subprocess.run([str(binary), *arguments], env=env, text=True,
                              capture_output=True, timeout=10)

    def test_role_names_and_removed_commands(self):
        help_result = self.run_cli()
        self.assertEqual(help_result.returncode, 2)
        self.assertIn('lemo master', help_result.stderr)
        self.assertIn('lemo frontend [duckdb] serve', help_result.stderr)
        self.assertIn('lemo frontend pg', help_result.stderr)
        self.assertIn('lemo frontend spark-sql', help_result.stderr)
        for role in ('master', 'worker'):
            current = self.run_cli(role)
            self.assertEqual(current.returncode, 1)
            self.assertIn('HOST:PORT ROOT', current.stderr)
        for retired in ('coordinator-serve', 'join-worker'):
            old = self.run_cli(retired)
            self.assertEqual(old.returncode, help_result.returncode)
            self.assertEqual(old.stderr, help_result.stderr)

    def test_default_duckdb_frontend(self):
        default = self.run_cli('frontend', '--help')
        explicit = self.run_cli('frontend', 'duckdb', '--help')
        self.assertEqual(default.returncode, 0, default.stderr)
        self.assertEqual(explicit.returncode, 0, explicit.stderr)
        self.assertEqual(default.stdout, explicit.stdout)
        self.assertIn('lemo frontend [duckdb] -e SQL', default.stdout)
        for name in ('pg', 'spark-sql'):
            self.assertRegex(default.stdout, rf'frontend {name} .*experimental')
        result = self.run_cli('frontend', '-e', 'SELECT 1')
        self.assertEqual(result.returncode, 1)
        self.assertIn('missing LEMO_FRONTEND_DUCKDB_ENDPOINTS', result.stderr)

    def test_frontend_protocol_dispatch(self):
        result = self.run_cli('frontend', 'pg', '--help')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('bootstrap', result.stdout)
        result = self.run_cli('frontend', 'mysql')
        self.assertEqual(result.returncode, 1)
        self.assertIn('lemo frontend spark-sql -e SQL', result.stderr)

    def test_spark_sql_local_admission(self):
        result = self.run_cli('frontend', 'spark-sql', '--help')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('spark-sql -e SQL', result.stdout)
        self.assertIn('-f FILE', result.stdout)
        for sql, diagnostic in (
            ('INSERT INTO t VALUES (1)', 'missing deployment setting LEMO_SPARK_SQL_WRITE_TARGETS'),
            ('SELECT 1; SELECT 2', 'missing deployment setting LEMO_SPARK_SQL_ROLE'),
        ):
            with self.subTest(sql=sql):
                result = self.run_cli('frontend', 'spark-sql', '-e', sql)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(diagnostic, result.stderr)
        result = self.run_cli('frontend', 'spark-sql', '-e', 'SELECT * FROM t LIMIT -1')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn('deployment setting', result.stderr)
        settings = {'LEMO_SPARK_SQL_READ_SOURCES': 'catalog.public.orders'}
        result = self.run_cli('frontend', 'spark-sql', '-e',
                              'SELECT `order id` FROM `catalog`.public.`orders` LIMIT 1',
                              settings=settings)
        self.assertIn('missing deployment setting LEMO_SPARK_SQL_ROLE', result.stderr)
        result = self.run_cli('frontend', 'spark-sql', '-e', 'SELECT * FROM catalog.private.orders',
                              settings=settings)
        self.assertIn('source is not authorized', result.stderr)

    def test_spark_sql_cli_error_continuation(self):
        option = ('--hiveconf', 'hive.cli.errors.ignore=true')
        setting = 'spark.sql.orderByOrdinal'
        result = self.run_cli('frontend', 'spark-sql', *option, '-e',
                              f'SET {setting}=false; COMMIT; SET {setting}')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [f'{setting}\tfalse'] * 2)
        self.assertIn('[INVALID_STATEMENT_OR_CLAUSE]', result.stderr)

        result = self.run_cli('frontend', 'spark-sql', '-e', f'SET {setting}=false; ROLLBACK;', *option)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [f'{setting}\tfalse'])
        self.assertIn('[INVALID_STATEMENT_OR_CLAUSE]', result.stderr)

    def test_frontend_script_in_relocated_distribution(self):
        with tempfile.TemporaryDirectory(dir=BINARY.parent) as directory:
            root = Path(directory)
            (root / 'bin').mkdir()
            (root / 'scripts').mkdir()
            executable = root / 'bin/lemo'
            os.link(BINARY, executable)
            (root / 'modules/frontend/postgres/runtime').mkdir(parents=True)
            (root / 'modules/frontend/postgres/runtime/pg_frontend.py').write_text("print('packaged frontend')\n")
            result = self.run_cli('frontend', 'pg', '--help', binary=executable)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), 'packaged frontend')

    def test_real_frontend_adapter_in_relocated_distribution(self):
        import shutil
        source=Path(__file__).resolve().parent
        with tempfile.TemporaryDirectory(dir=BINARY.parent) as directory:
            root=Path(directory);(root/'bin').mkdir();(root/'scripts').mkdir()
            os.link(BINARY,root/'bin/lemo')
            repository=source.parent
            for name in ('modules/frontend/postgres/runtime/pg_frontend.py',
                         'modules/application/runtime/parameter_names.py',
                         'modules/application/runtime/parameter_names.json'):
                target=root/name;target.parent.mkdir(parents=True,exist_ok=True)
                shutil.copy2(repository/name,target)
            result=self.run_cli('frontend','pg','init','--help',binary=root/'bin/lemo')
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertIn('--frontend-pg-master-endpoint',result.stdout)

    def test_all_environment_spellings(self):
        result = self.run_cli(binary=BINARY.parent/'parameter_environment_fixture')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_scoped_cli_spellings_and_duplicate_rejection(self):
        result = self.run_cli('master', '127.0.0.1:0', 'unused', '--task-execution-timeout-ms', '-1')
        self.assertIn('timeout', result.stderr)
        result = self.run_cli('master', '127.0.0.1:0', 'unused', '--task-timeout-ms', '-1')
        self.assertIn('retired parameter --task-timeout-ms; use --task-execution-timeout-ms', result.stderr)
        result = self.run_cli('master', '127.0.0.1:0', 'unused',
                              '--task-execution-timeout-ms', '0', '--task-execution-timeout-ms', '1')
        self.assertIn('duplicate parameter', result.stderr)
        result = self.run_cli('worker', '127.0.0.1:1', '127.0.0.1:0', 'unused',
                              '--worker-heartbeat-interval-ms', '1')
        self.assertIn('heartbeat', result.stderr)
        self.assertNotIn('unknown', result.stderr)
        result = self.run_cli('frontend', 'pg', 'init', 'unused',
                              '--frontend-pg-port', '1', '--frontend-pg-port', '2')
        self.assertIn('duplicate', result.stderr)

    def test_generated_spelling_table_is_current(self):
        from parameter_names import header, validate_environment
        for name in ('LEMO_SHUFFLE_BUFFERING', 'LEMO_WORKER_SHUFFLE_BUFFERING_MODE'):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, f'retired environment setting {name}'):
                validate_environment({name: 'immediate'})
        root = Path(__file__).resolve().parents[1]
        self.assertEqual((root/'modules/foundation/common/include/lemo/common/parameter_names.h').read_text(), header())

    def test_environment_configuration_and_conflict(self):
        arguments = ('master', '127.0.0.1:0', 'unused', '--master-metadata-endpoint','127.0.0.1:1','--master-internal-table', 't=local.default.t')
        result = self.run_cli(*arguments, settings={'LEMO_STORAGE_RESULT_MODE': 'invalid'})
        self.assertEqual(result.returncode, 1)
        self.assertIn('retired storage mode setting', result.stderr)
        result = self.run_cli(*arguments, settings={
            'LEMO_STORAGE_RESULT_MODE': 'local', 'LEMO_STORAGE_MODE': 'cluster'})
        self.assertEqual(result.returncode, 1)
        self.assertIn('retired storage mode setting', result.stderr)
        result = self.run_cli(*arguments, settings={'LEMO_STORAGE_RESULT_ROOT_URI': 'hdfs://warehouse/result'})
        self.assertEqual(result.returncode, 1)
        self.assertIn('LEMO_METADATA_WAREHOUSE_URI', result.stderr)


if __name__ == '__main__':
    unittest.main()
