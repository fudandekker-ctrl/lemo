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
}
InternalSnapshot decode_internal_snapshot(const std::string &text) {
    require(text.size() <= 8 * 1024 * 1024);
    std::istringstream in(text);
    std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_INTERNAL_TABLE");
    require(number(in, 1) == 1);
    InternalSnapshot s;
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
    const auto count = number(in, 10000);
    std::set<std::string> paths;
    for (uint64_t i = 0; i < count; ++i) {
        require(quoted(in) == "parquet");
        InternalDataFile f;
        f.path = quoted(in); path(f.path);
        require(paths.insert(f.path).second);
        f.rows = number(in, INT64_MAX); f.fingerprint.bytes = number(in, INT64_MAX);
        f.fingerprint.sha256 = quoted(in);
        require(f.fingerprint.bytes > 0 && f.fingerprint.sha256.size() == 64 &&
                std::all_of(f.fingerprint.sha256.begin(), f.fingerprint.sha256.end(), [](char c) {
                    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
                }));
        s.files.push_back(std::move(f));
    }
    in >> std::ws;
    require(in.eof());
    return s;
}
std::string encode_internal_snapshot(const InternalSnapshot &s) {
    std::ostringstream out;
    out << "CSPARK_INTERNAL_TABLE 1\n" << std::quoted(s.table_id) << ' ' << std::quoted(s.name) << ' '
        << std::quoted(s.operation) << ' ' << std::quoted(s.parent_metadata) << ' ' << s.revision << '\n'
        << s.schema.size() << '\n';
    for (const auto &f : s.schema)
        out << f.id << ' ' << std::quoted(f.name) << ' ' << static_cast<unsigned>(f.type.kind) << ' '
            << f.type.precision << ' ' << f.type.scale << ' ' << f.nullable << '\n';
    out << s.files.size() << '\n';
    for (const auto &f : s.files)
        out << "\"parquet\" " << std::quoted(f.path) << ' ' << f.rows << ' ' << f.fingerprint.bytes << ' '
            << std::quoted(f.fingerprint.sha256) << '\n';
    auto text = out.str();
    decode_internal_snapshot(text);
    return text;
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
    for (const auto &f : s.files) {
        result.table.files.push_back(local->local_path(f.path));
        add_statistics(*result.table.statistics, {f.rows, f.fingerprint.bytes});
    }
    result.table.empty_source = s.files.empty();
    return result;
}
} // namespace cspark
