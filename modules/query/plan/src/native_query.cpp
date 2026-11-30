#include "lemo/plan/native_query.hpp"
#include "lemo/common/wire_text.hpp"
#include <fstream>
#include <iterator>
#include <iomanip>
#include <sstream>
#include <stdexcept>
namespace lemo {
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::invalid_argument(message); }
void validate_execution_purpose(const NativeQuery &query) {
    require(!query.native_analysis_only, "executable native query required");
}
}
void validate_native_query(const NativeQuery &query) {
    validate_execution_purpose(query);
    validate_native_composition(query);
}
std::string encode_native_query(const NativeQuery &query) {
    validate_execution_purpose(query);
    std::ostringstream out;
    out << "LEMO_NATIVE_QUERY "
        << std::quoted(encode_native_composition(query));
    auto result = out.str();
    require(result.size() <= 4 * 1024 * 1024 && result.find('\0') == std::string::npos, "native query wire limit");
    return result;
}
NativeQuery decode_native_query(const std::string &wire) {
    require(wire.size() <= 4 * 1024 * 1024 && wire.find('\0') == std::string::npos, "native query wire limit");
    std::istringstream in(wire);
    std::string magic;
    require(bool(in >> magic) && magic == "LEMO_NATIVE_QUERY", "native query envelope required");
    const auto payload = wire_text::quoted(in);
    wire_text::finish(in);
    auto result = decode_native_composition(payload);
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
} // namespace lemo
