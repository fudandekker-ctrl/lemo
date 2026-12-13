"""Spark SQL CLI assertion helpers."""

import subprocess


def verify_cli_batches(binary, cases, settings, *, timeout, unordered=False):
    # Keep batches small enough to use the existing CLI timeout. These cases
    # are read-only and do not depend on session changes by earlier statements.
    batch_size = 8
    for start in range(0, len(cases), batch_size):
        batch = cases[start:start + batch_size]
        markers = [f'__lemo_cli_result_end_{start + position + 1}__' for position in range(len(batch))]
        command = ';\n'.join(f"{sql}; SELECT '{marker}'" for (sql, _), marker in zip(batch, markers))
        result = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', command],
                                env=settings, capture_output=True, text=True, timeout=timeout)
        lines = result.stdout.splitlines()
        cursor = 0
        for (sql, expected), marker in zip(batch, markers):
            assert marker not in expected, (sql, marker)
            assert marker in lines[cursor:], (sql, 'missing result marker', result.returncode,
                                              lines[cursor:], result.stderr)
            boundary = lines.index(marker, cursor)
            actual = lines[cursor:boundary]
            assert (sorted(actual) == sorted(expected) if unordered else actual == expected), (
                sql, expected, actual, result.stderr)
            cursor = boundary + 1
        assert result.returncode == 0 and cursor == len(lines), (command, lines[cursor:], result.stderr)
