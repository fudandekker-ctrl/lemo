#!/usr/bin/env python3
"""Run package, installation, tests and cleanup through the nightly runner."""
import sys
from run_tests import main

if __name__ == '__main__':
    workload = [] if any(flag in sys.argv for flag in ('--tpcds-lemo-once', '--tpcds-trace')) else ['--nightly']
    phase = [] if '--list' in sys.argv else ['--deploy-only', '--nightly-pipeline']
    raise SystemExit(main([*workload, *phase, *sys.argv[1:]]))
