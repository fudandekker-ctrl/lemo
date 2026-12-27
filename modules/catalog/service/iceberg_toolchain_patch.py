"""Supply missing standard-library declarations for pinned iceberg-cpp."""

from pathlib import Path


# Counts are anchors in the verified upstream archive, not a source-tree sweep.
SITES = {
    'delete_file_index.cc': 5,
    'incremental_changelog_scan.cc': 1,
    'manifest/manifest_merge_manager.cc': 1,
    'sort_order.cc': 1,
    'table_metadata.cc': 11,
    'update/expire_snapshots.cc': 5,
    'update/snapshot_update.cc': 1,
    'update/update_schema.cc': 2,
    'util/executor_util_internal.h': 1,
    'util/projection_util_internal.h': 2,
    'util/snapshot_util.cc': 1,
    'util/string_util.cc': 1,
    'util/type_util.cc': 2,
}


def apply(source):
    root = source / 'src/iceberg'
    header = 'iceberg_ranges_internal.h'
    include = f'#include "iceberg/util/{header}"'
    old, new = 'std::ranges::to<', '::iceberg::lemo_ranges::to<'
    changes = {}
    # HexStringToBytes uses unqualified uint8_t, including in its declaration.
    strings = root / 'util/string_util.h'
    text = strings.read_text()
    if '#include <stdint.h>' not in text:
        if text.count('#include <charconv>') != 1 or 'vector<uint8_t>> HexStringToBytes' not in text:
            raise RuntimeError('pinned Iceberg string_util.h anchor changed')
        changes[strings] = text.replace('#include <charconv>', '#include <charconv>\n#include <stdint.h>')
    for name, count in SITES.items():
        path = root / name
        text = path.read_text()
        if text.count(new) == count and text.count(include) == 1 and old not in text:
            continue
        if (text.count(old) != count or text.count('#include <ranges>') != 1
                or new in text or include in text):
            raise RuntimeError(f'pinned Iceberg range collector anchor changed: {name}')
        changes[path] = text.replace('#include <ranges>', '#include <ranges>\n' + include).replace(old, new)
    target = root / 'util' / header
    content = Path(__file__).with_name(header).read_bytes()
    if not target.exists() or target.read_bytes() != content:
        target.write_bytes(content)
    for path, text in changes.items():
        path.write_text(text)
