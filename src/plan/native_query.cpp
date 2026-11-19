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
void validate_execution_purpose(const NativeQuery &query) {
    require(!query.native_analysis_only, "executable native query required");
    require(query.native_query_version >= 9 && query.native_query_version <= 23,
            "native query version");
}
}
void validate_native_query(const NativeQuery &query) {
    validate_execution_purpose(query);
    validate_native_composition(query);
}
std::string encode_native_query(const NativeQuery &query) {
    validate_execution_purpose(query);
    std::ostringstream out;
    out << "CSPARK_NATIVE_QUERY " << query.native_query_version << ' '
        << std::quoted(encode_native_composition(query));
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
    require(number >= 9, "retired native query version");
    const auto payload = wire_text::quoted(in);
    wire_text::finish(in);
    auto result = decode_native_composition(payload);
    require(result.native_query_version == number, "native query envelope/version mismatch");
    validate_execution_purpose(result);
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
