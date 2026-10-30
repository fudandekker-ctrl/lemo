#include "cspark/protocol/write_result.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
namespace cspark {
namespace {
void validate(const WriteResult &r) {
    wire_text::require(wire_text::valid_key(r.operation) && r.operation.size() <= 80 &&
                       !r.table_id.empty() && r.table_id.size() <= 16384 && !r.metadata.empty() &&
                       r.metadata.size() <= 16384 && r.revision > 0, "invalid write result");
    wire_text::require(r.table_id.find('\0') == std::string::npos && r.metadata.find('\0') == std::string::npos, "write result NUL");
}
}
std::string encode_write_result(const WriteResult &r) {
    validate(r); std::ostringstream out;
    out << "CSPARK_WRITE_RESULT 1 " << std::quoted(r.operation) << ' ' << std::quoted(r.table_id) << ' '
        << std::quoted(r.metadata) << ' ' << r.rows << ' ' << r.revision;
    return out.str();
}
} // namespace cspark
