"""Narrow replayable planning seam for pinned iceberg-cpp; no deletion performed."""
from pathlib import Path

def apply(source):
    header = source / 'src/iceberg/update/expire_snapshots.h'
    implementation = source / 'src/iceberg/update/expire_snapshots.cc'
    declaration = """
// cspark: deterministic, replayable full-reachability planning. Never deletes.
ICEBERG_EXPORT Result<std::vector<std::string>> PlanExpiredSnapshotFiles(
    std::shared_ptr<FileIO> io, const TableMetadata& before, const TableMetadata& after);
"""
    definition = r"""
Result<std::vector<std::string>> PlanExpiredSnapshotFiles(
    std::shared_ptr<FileIO> io, const TableMetadata& before, const TableMetadata& after) {
  std::unordered_set<std::string> paths;
  ICEBERG_RETURN_UNEXPECTED(ReachableFileCleanup(io,
      [&paths](const std::string& path) { paths.insert(path); }, {}, {})
      .StrictPlanning().CleanFiles(before, after, CleanupLevel::kAll));
  std::vector<std::string> result(paths.begin(), paths.end());
  std::ranges::sort(result);
  return result;
}
"""
    text = implementation.read_text()
    # Upgrade only this checkout's managed source, never a published package.
    begin = text.index('class ReachableFileCleanup :')
    end = text.index('class IncrementalFileCleanup :', begin)
    reachable = text[begin:end]
    if 'StrictPlanning()' not in reachable:
        reachable = reachable.replace('using FileCleanupStrategy::FileCleanupStrategy;',
            'using FileCleanupStrategy::FileCleanupStrategy;\n  ReachableFileCleanup& StrictPlanning() { strict_ = true; return *this; }')
        reachable = reachable.replace(' private:\n', ' private:\n  bool strict_ = false;\n', 1)
        reachable = reachable.replace('  std::unordered_set<std::string> FindFilesToDelete(',
            '  Result<std::unordered_set<std::string>> FindFilesToDelete(')
        reachable = reachable.replace('auto files_to_delete = FindFilesToDelete(\n              metadata_before_expiration, manifests_to_delete, current_manifests);',
            'ICEBERG_ASSIGN_OR_RAISE(auto files_to_delete, FindFilesToDelete(\n              metadata_before_expiration, manifests_to_delete, current_manifests));')
        reachable = reachable.replace('if (!result.has_value()) {\n            return std::unordered_set<std::string>{};',
            'if (!result.has_value()) {\n            if (strict_) return unexpected(result.error());\n            return std::unordered_set<std::string>{};')
        reachable = reachable.replace('if (!current_live_results.has_value()) {\n      return std::unordered_set<std::string>{};',
            'if (!current_live_results.has_value()) {\n      if (strict_) return unexpected(current_live_results.error());\n      return std::unordered_set<std::string>{};')
        for name in ('live_file_results',):
            reachable = reachable.replace('if (!' + name + '.has_value()) {\n      return {};',
                'if (!' + name + '.has_value()) {\n      if (strict_) return unexpected(' + name + '.error());\n      return {};')
        if 'bool strict_ = false;' not in reachable or reachable.count('if (strict_)') != 3 or 'auto files_to_delete = FindFilesToDelete(' in reachable:
            raise RuntimeError('pinned reachable planner patch anchors changed')
        text = text[:begin] + reachable + text[end:]
    # Replace our previous exported seam on a managed, provenance-checked tree.
    marker = '\nResult<std::vector<std::string>> PlanExpiredSnapshotFiles('
    if marker in text:
        text = text[:text.index(marker)] + '\n}  // namespace iceberg\n'
    anchor = '}  // namespace iceberg'
    if text.count(anchor) != 1:
        raise RuntimeError('pinned Iceberg namespace anchor changed')
    updated = text.replace(anchor, definition + '\n' + anchor)
    if updated != implementation.read_text():
        implementation.write_text(updated)
    text = header.read_text()
    if 'PlanExpiredSnapshotFiles(' not in text:
        if text.count(anchor) != 1:
            raise RuntimeError('pinned Iceberg header anchor changed')
        header.write_text(text.replace(anchor, declaration + '\n' + anchor))
