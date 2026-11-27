#!/usr/bin/env python3
"""Stage 1: build/package through the managed runner; never install or test."""
import sys
from run_tests import main

if __name__ == '__main__':
    phase = [] if '--list' in sys.argv else ['--prepare-only']
    raise SystemExit(main(['--nightly', *phase, *sys.argv[1:]]))
