"""Assemble module-owned protocol definitions without changing legacy schema identities."""
import argparse
import json
import os
from pathlib import Path
import tempfile


def protocol_sources(root):
    root = Path(root).resolve()
    specification = json.loads((root / 'cmake/protocol_sources.json').read_text())
    if specification.get('version') != 1 or set(specification.get('schemas', {})) != {'values.proto', 'transport.proto'}:
        raise ValueError('unsupported protocol source manifest')
    result = {}
    for schema, fragments in specification['schemas'].items():
        if not fragments or len(set(fragments)) != len(fragments):
            raise ValueError('invalid protocol fragments: ' + schema)
        paths = []
        for fragment in fragments:
            path = (root / fragment).resolve()
            if not path.is_relative_to(root / 'modules') or not fragment.endswith('.proto.inc') or not path.is_file():
                raise ValueError('invalid protocol source: ' + fragment)
            paths.append(path)
        result[schema] = paths
    return result


def protocol_text(root, schema):
    return ''.join(path.read_text() for path in protocol_sources(root)[schema])


def assemble(root, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    for schema, fragments in protocol_sources(root).items():
        data = b''.join(path.read_bytes() for path in fragments)
        target = output / schema
        if target.is_file() and target.read_bytes() == data:
            continue
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=output, prefix=schema + '.', delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(data)
            os.replace(temporary, target)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    assemble(args.root, args.output)


if __name__ == '__main__':
    main()
