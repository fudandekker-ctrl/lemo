"""Source/output receipts for reusable, isolated test dependencies (stdlib only)."""
import hashlib
import json
from pathlib import Path


def fingerprint(root, paths):
    root = Path(root)
    digest = hashlib.sha256()
    for name in sorted(map(str, paths)):
        path = root / name
        files = sorted(p for p in path.rglob('*') if p.is_file()) if path.is_dir() else [path]
        for file in files:
            if '__pycache__' in file.parts:
                continue
            digest.update(str(file.relative_to(root)).encode() + b'\0')
            digest.update(file.read_bytes())
    return digest.hexdigest()


def write_receipt(root, destination, sources, outputs):
    destination = Path(destination)
    receipt = {'version': 1, 'sources': sources, 'outputs': outputs,
               'source_sha256': fingerprint(root, sources),
               'output_sha256': fingerprint(destination, outputs)}
    temporary = destination / 'bootstrap-provenance.tmp'
    temporary.write_text(json.dumps(receipt, indent=2) + '\n')
    temporary.replace(destination / 'bootstrap-provenance.json')


def verify_receipt(root, destination, sources, outputs):
    try:
        receipt = json.loads((Path(destination) / 'bootstrap-provenance.json').read_text())
        return (receipt.get('version') == 1 and receipt.get('sources') == sources
                and receipt.get('outputs') == outputs
                and receipt.get('source_sha256') == fingerprint(root, sources)
                and receipt.get('output_sha256') == fingerprint(destination, outputs))
    except (OSError, ValueError):
        return False


HUDI_SOURCES = ['scripts/bootstrap_hudi.py', 'scripts/bootstrap_provenance.py', 'modules/catalog/adapters/hudi', 'modules/catalog/tests/oracle/hudi']
HUDI_OUTPUTS = ['run', 'classpath', 'build/classes', 'oracle', 'oracle-classpath',
                'oracle-build/classes', 'probe.jar', 'byte-buddy.jar']
ORACLE_SOURCES = ['scripts/bootstrap_metadata_oracle.py', 'scripts/bootstrap_provenance.py',
                  'modules/catalog/tests/oracle/iceberg', 'modules/catalog/adapters/hudi/settings.xml']
ORACLE_OUTPUTS = ['run', 'classpath', 'build/classes']
