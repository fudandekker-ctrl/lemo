#!/usr/bin/env python3
"""Configure service targets against an already verified dependency install."""
import argparse
import os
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
    parser.add_argument('--hdfspp-root', default='')
    parser.add_argument('--hdfs-writer-root', default='')
    parser.add_argument('--googletest', action='store_true')
    args = parser.parse_args()
    os.environ['LEMO_METADATA_HDFSPP_ROOT'] = args.hdfspp_root
    os.environ['LEMO_METADATA_HDFS_WRITER_ROOT'] = args.hdfs_writer_root
    os.environ["LEMO_METADATA_GOOGLETEST_CONFIGURE"] = "ON" if args.googletest else "OFF"
    configure_metadata(args.build_dir, args.compiler, args.build_type, args.hudi_bridge,
                       args.compiler_launcher, args.dependency_prefix)


if __name__ == '__main__':
    main()
