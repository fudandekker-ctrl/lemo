#!/usr/bin/env python3
"""Release one installed nightly deployment without submitting SQL."""
import sys
from run_tests import main

if __name__ == '__main__':
    raise SystemExit(main(['--nightly', '--cleanup-deployment', *sys.argv[1:]]))
