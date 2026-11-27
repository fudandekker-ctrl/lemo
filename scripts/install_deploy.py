#!/usr/bin/env python3
"""Stage 2: install the package and leave a ready, resource-accounted environment."""
import sys
from run_tests import main

if __name__ == '__main__':
    workload = [] if any(value in sys.argv for value in ('--tpcds-lemo-once', '--tpcds-cspark-once', '--tpcds-trace')) else ['--nightly']
    phase = [] if '--list' in sys.argv else ['--deploy-only']
    raise SystemExit(main([*workload, *phase, *sys.argv[1:]]))
