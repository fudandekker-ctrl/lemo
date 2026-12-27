#!/usr/bin/env python3
"""Submit tests to an installed nightly deployment. Leave successful runs for explicit cleanup."""
import sys
from run_tests import main

if __name__ == '__main__':
    workload = [] if any(flag in sys.argv for flag in ('--tpcds-lemo-once', '--tpcds-trace')) else ['--nightly']
    raise SystemExit(main([*workload, '--submit-only', *sys.argv[1:]]))
