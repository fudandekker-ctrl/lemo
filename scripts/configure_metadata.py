#!/usr/bin/env python3
"""Configure service targets against an already verified dependency install."""
import argparse
from pathlib import Path
from bootstrap_iceberg import configure_metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-dir', type=Path, required=True)
    parser.add_argument('--compiler', required=True)
    parser.add_argument('--build-type', required=True)
    parser.add_argument('--hudi-bridge', type=Path, required=True)
    parser.add_argument('--compiler-launcher', default='')
    parser.add_argument('--dependency-prefix', required=True)
    args = parser.parse_args()
    configure_metadata(args.build_dir, args.compiler, args.build_type, args.hudi_bridge,
                       args.compiler_launcher, args.dependency_prefix)


if __name__ == '__main__':
    main()
