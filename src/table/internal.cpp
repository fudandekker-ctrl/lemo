#include "cspark/table/internal.hpp"
#include "cspark/table/table.hpp"
#include <charconv>
#include <iomanip>
#include <set>
#include <sstream>
#include <limits>
#include <algorithm>

namespace cspark {
namespace {
void require(bool ok) {
    if (!ok) throw std::invalid_argument("invalid cspark internal snapshot");
}
uint64_t number(std::istream &in, uint64_t limit) {
    std::string word;
    require(bool(in >> word));
    uint64_t value = 0;
    auto parsed = std::from_chars(word.data(), word.data() + word.size(), value);
    require(parsed.ec == std::errc{} && parsed.ptr == word.data() + word.size() && value <= limit);
    return value;
}
std::string quoted(std::istream &in, bool empty = false) {
    in >> std::ws;
    require(in.peek() == '"');
    std::string value;
    require(bool(in >> std::quoted(value)) && (empty || !value.empty()) &&
            value.size() <= 16384 && value.find('\0') == std::string::npos);
    return value;
}
void path(const std::string &s) {
    const std::filesystem::path p(s);
    require(!s.empty() && p.is_absolute() && p.lexically_normal() == p && p.has_filename());
}
void digest(const FileFingerprint &f) {
    require(f.bytes > 0 && f.bytes <= INT64_MAX && f.sha256.size() == 64 &&
            f.sha256.find_first_not_of("0123456789abcdef") == std::string::npos);
}
void write_files(std::ostream &out, const std::vector<InternalDataFile> &files) {
    out << files.size() << '\n';
    for (const auto &f : files)
        out << "\"parquet\" " << std::quoted(f.path) << ' ' << f.rows << ' ' << f.fingerprint.bytes << ' '
            << std::quoted(f.fingerprint.sha256) << '\n';
}
std::vector<InternalDataFile> read_files(std::istream &in) {
    const auto count = number(in, 10000);
    std::set<std::string> paths; std::vector<InternalDataFile> files;
    for (uint64_t i = 0; i < count; ++i) {
        require(quoted(in) == "parquet"); InternalDataFile f;
        f.path = quoted(in); path(f.path); require(paths.insert(f.path).second);
        f.rows = number(in, INT64_MAX); f.fingerprint.bytes = number(in, INT64_MAX);
        f.fingerprint.sha256 = quoted(in); digest(f.fingerprint); files.push_back(std::move(f));
    }
    return files;
}
uint64_t sum(uint64_t a, uint64_t b) { require(b <= INT64_MAX && a <= INT64_MAX - b); return a + b; }
}
InternalSnapshot decode_internal_snapshot(const std::string &text) {
    require(text.size() <= 8 * 1024 * 1024);
    std::istringstream in(text);
    std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_INTERNAL_TABLE");
    const auto version = number(in, 2); require(version == 1 || version == 2);
    InternalSnapshot s; s.version = static_cast<unsigned>(version);
    s.table_id = quoted(in); s.name = quoted(in); s.operation = quoted(in);
    s.parent_metadata = quoted(in, true);
    s.revision = static_cast<int64_t>(number(in, INT64_MAX));
    require(s.revision > 0 && ((s.revision == 1) == s.parent_metadata.empty()));
    if (!s.parent_metadata.empty()) path(s.parent_metadata);
    const auto fields = number(in, 10000);
    require(fields > 0);
    for (uint64_t i = 0; i < fields; ++i) {
        ColumnField f;
        f.id = static_cast<uint32_t>(number(in, UINT32_MAX)); f.name = quoted(in);
        f.type.kind = static_cast<TypeKind>(number(in, static_cast<uint64_t>(TypeKind::Integer)));
        f.type.precision = static_cast<uint32_t>(number(in, 38));
        f.type.scale = static_cast<uint32_t>(number(in, 38));
        f.nullable = number(in, 1) != 0;
        s.schema.push_back(std::move(f));
    }
    validate_schema(s.schema);
    if (s.version == 1) s.files = read_files(in);
    else {
        const auto count = number(in, 10000); std::set<std::string> paths;
        uint64_t files = 0, rows = 0, bytes = 0;
        for (uint64_t i = 0; i < count; ++i) {
            InternalManifestRef m; const auto kind = quoted(in);
            require(kind == "manifest" || kind == "legacy-v1"); m.legacy_snapshot = kind == "legacy-v1";
            m.path = quoted(in); path(m.path); require(paths.insert(m.path).second);
            m.fingerprint.bytes = number(in, 8 * 1024 * 1024); m.fingerprint.sha256 = quoted(in); digest(m.fingerprint);
            m.files = number(in, 10000); require(m.files > 0);
            m.rows = number(in, INT64_MAX); m.data_bytes = number(in, INT64_MAX); require(m.data_bytes > 0);
            files = sum(files, m.files); rows = sum(rows, m.rows); bytes = sum(bytes, m.data_bytes);
            require(files <= 1000000); s.manifests.push_back(std::move(m));
        }
    }
    in >> std::ws;
    require(in.eof());
    return s;
}
std::string encode_internal_snapshot(const InternalSnapshot &s) {
    std::ostringstream out;
    out << "CSPARK_INTERNAL_TABLE " << s.version << "\n" << std::quoted(s.table_id) << ' ' << std::quoted(s.name) << ' '
        << std::quoted(s.operation) << ' ' << std::quoted(s.parent_metadata) << ' ' << s.revision << '\n'
        << s.schema.size() << '\n';
    for (const auto &f : s.schema)
        out << f.id << ' ' << std::quoted(f.name) << ' ' << static_cast<unsigned>(f.type.kind) << ' '
            << f.type.precision << ' ' << f.type.scale << ' ' << f.nullable << '\n';
    require(s.version == 1 || s.version == 2);
    require(s.version == 1 ? s.manifests.empty() : s.files.empty());
    if (s.version == 1) write_files(out, s.files);
    else {
        out << s.manifests.size() << '\n';
        for (const auto &m : s.manifests)
            out << std::quoted(m.legacy_snapshot ? "legacy-v1" : "manifest") << ' ' << std::quoted(m.path) << ' '
                << m.fingerprint.bytes << ' ' << std::quoted(m.fingerprint.sha256) << ' ' << m.files << ' '
                << m.rows << ' ' << m.data_bytes << '\n';
    }
    auto text = out.str();
    decode_internal_snapshot(text);
    return text;
}
bool operator==(const InternalManifestRef &a, const InternalManifestRef &b) {
    return a.path == b.path && a.fingerprint.bytes == b.fingerprint.bytes && a.fingerprint.sha256 == b.fingerprint.sha256 &&
           a.files == b.files && a.rows == b.rows && a.data_bytes == b.data_bytes && a.legacy_snapshot == b.legacy_snapshot;
}
InternalManifest decode_internal_manifest(const std::string &text) {
    require(text.size() <= 8 * 1024 * 1024); std::istringstream in(text); std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_INTERNAL_MANIFEST" && number(in, 1) == 1);
    InternalManifest m; m.table_id = quoted(in); m.files = read_files(in);
    require(!m.files.empty()); in >> std::ws; require(in.eof()); return m;
}
std::string encode_internal_manifest(const InternalManifest &m) {
    std::ostringstream out; out << "CSPARK_INTERNAL_MANIFEST 1\n" << std::quoted(m.table_id) << '\n';
    write_files(out, m.files); const auto text = out.str(); decode_internal_manifest(text); return text;
}
InternalManifestRef describe_internal_manifest(const std::string &uri, const InternalManifest &m, bool legacy,
                                              FileFingerprint legacy_fingerprint) {
    path(uri); InternalManifestRef r; r.path = uri; r.legacy_snapshot = legacy; r.files = m.files.size();
    r.fingerprint = legacy ? std::move(legacy_fingerprint) : fingerprint_bytes(encode_internal_manifest(m));
    digest(r.fingerprint); require(r.files > 0 && r.files <= 10000);
    for (const auto &f : m.files) { r.rows = sum(r.rows, f.rows); r.data_bytes = sum(r.data_bytes, f.fingerprint.bytes); }
    return r;
}
std::vector<InternalDataFile> internal_snapshot_files(const InternalSnapshot &s, const FileIO &io) {
    if (s.version == 1) return s.files;
    require(s.version == 2 && s.files.empty());
    std::vector<InternalDataFile> files; std::set<std::string> paths;
    for (const auto &ref : s.manifests) {
        const auto text = io.read_metadata(ref.path); const auto actual = fingerprint_bytes(text);
        require(actual.bytes == ref.fingerprint.bytes && actual.sha256 == ref.fingerprint.sha256);
        InternalManifest manifest;
        if (ref.legacy_snapshot) {
            const auto old = decode_internal_snapshot(text); require(old.version == 1 && old.schema == s.schema);
            manifest = {old.table_id, old.files};
        } else manifest = decode_internal_manifest(text);
        require(manifest.table_id == s.table_id && describe_internal_manifest(ref.path, manifest, ref.legacy_snapshot, actual) == ref);
        require(files.size() + manifest.files.size() <= 1000000);
        for (auto &f : manifest.files) { require(paths.insert(f.path).second); files.push_back(std::move(f)); }
    }
    return files;
}
std::vector<InternalManifestRef> internal_snapshot_manifests(const CatalogSnapshot &ref, const FileIO &io) {
    const auto text = io.read_metadata(ref.metadata_uri); const auto s = decode_internal_snapshot(text);
    require(s.table_id == ref.table_id && s.name == ref.name && s.revision == ref.revision && s.schema == ref.schema);
    if (s.version == 2) return s.manifests;
    if (s.files.empty()) return {};
    return {describe_internal_manifest(ref.metadata_uri, {s.table_id, s.files}, true, fingerprint_bytes(text))};
}
PlannedScan InternalTableFormat::plan(const CatalogSnapshot &ref, const FileIO &io) const {
    // First implementation deliberately requires local storage; never reinterpret external metadata.
    const auto *local = dynamic_cast<const LocalFileIO *>(&io);
    require(local != nullptr);
    auto s = decode_internal_snapshot(io.read_metadata(ref.metadata_uri));
    require(s.table_id == ref.table_id && s.name == ref.name && s.revision == ref.revision && s.schema == ref.schema);
    PlannedScan result;
    result.catalog_snapshot = ref;
    result.table_snapshot_id = s.revision;
    result.table.schema = s.schema;
    result.table.snapshot = SourceSnapshot{ref.table_id, ref.revision, ref.metadata_uri, s.revision};
    result.table.statistics = TableStatistics{};
    const auto files = internal_snapshot_files(s, io);
    uint64_t remaining_groups = 10000;
    for (const auto &f : files) {
        result.table.files.push_back(local->local_path(f.path));
        result.table.file_statistics.emplace(result.table.files.back().string(), TableStatistics{f.rows, f.fingerprint.bytes});
        if (remaining_groups) {
            auto groups = parquet_row_groups(result.table.files.back(), f.rows, remaining_groups);
            if (groups.size() > 1) {
                remaining_groups -= groups.size();
                result.table.file_row_groups.emplace(result.table.files.back().string(), std::move(groups));
            }
        }
        add_statistics(*result.table.statistics, {f.rows, f.fingerprint.bytes});
    }
    result.table.empty_source = files.empty();
    return result;
}
} // namespace cspark
