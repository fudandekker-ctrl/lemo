#include "cspark/plan/native_query.hpp"
#include "cspark/common/wire_text.hpp"
#include <fstream>
#include <iterator>
#include <iomanip>
#include <sstream>
#include <stdexcept>
namespace cspark {
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::invalid_argument(message); }
}
void validate_native_query(const NativeQuery &query) {
    require(query.native_query && !query.native_analysis_only, "executable native query required");
    require(query.semantic_version == 1 && query.native_query_version >= 2 && query.native_query_version <= 23,
            "native query version");
    if (query.native_query_version >= 9) { validate_native_composition(query); return; }
    require(query.native_blocks.empty() && !query.native_root, "composition requires native v9");
    require(query.native_query_version == 8 || (query.native_joins.empty() && !query.native_join_root), "join tree requires native v8");
    require(query.native_query_version >= 5 || (query.native_order.empty() && !query.native_has_slice && !query.native_limit && !query.native_offset), "terminal fields require native v5");
    require(query.native_query_version == 7 ? (query.native_join_kind == NativeJoinKind::Right || query.native_join_kind == NativeJoinKind::Full) : query.native_query_version == 6 ? query.native_join_kind == NativeJoinKind::Left : query.native_join_kind == NativeJoinKind::Inner, "native join kind/version mismatch");
    require(query.format_version == 3 && query.relational && !query.relational->group_key, "native query requires owned SELECT");
    for (const auto &projection : query.relational->projections)
        require(projection.aggregate == AggregateFunction::None, "native projection aggregate marker");
    validate_native_values(query);
}
std::string encode_native_query(const NativeQuery &query) {
    validate_native_query(query);
    std::ostringstream out;
    out << "CSPARK_NATIVE_QUERY " << query.native_query_version << ' '
        << std::quoted(query.native_query_version >= 9 ? encode_native_composition(query) : encode_native_values(query));
    auto result = out.str();
    require(result.size() <= 4 * 1024 * 1024 && result.find('\0') == std::string::npos, "native query wire limit");
    return result;
}
NativeQuery decode_native_query(const std::string &wire) {
    require(wire.size() <= 4 * 1024 * 1024 && wire.find('\0') == std::string::npos, "native query wire limit");
    std::istringstream in(wire);
    std::string magic, version;
    require(bool(in >> magic >> version) && magic == "CSPARK_NATIVE_QUERY", "native query envelope required");
    const auto number = wire_text::integer(version, 23);
    require(number >= 2, "retired native query version");
    const auto payload = wire_text::quoted(in);
    wire_text::finish(in);
    auto result = number >= 9 ? decode_native_composition(payload) : decode_native_values(payload);
    require(result.native_query_version == number, "native query envelope/version mismatch");
    validate_native_query(result);
    return result;
}
NativeQuery read_native_query(const std::filesystem::path &path) {
    require(std::filesystem::is_regular_file(path) && std::filesystem::file_size(path) <= 4 * 1024 * 1024, "native query file limit");
    std::ifstream in(path, std::ios::binary);
    require(bool(in), "cannot read native query");
    std::string wire{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
    return decode_native_query(wire);
}
} // namespace cspark
