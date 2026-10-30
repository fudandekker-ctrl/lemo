#include "cspark/plan/statement.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("statement: ") + message);
}
}
Schema statement_query_schema(const NativeQuery &p) {
    validate_native_query(p);
    if(p.native_query && !p.native_blocks.empty())return p.native_blocks.at(p.native_root-1).output_schema;
    require(p.relational.has_value(), "native query has no result schema");
    return p.relational->output_schema;
}
void validate_statement(const StatementPlan &s) {
    const auto output = statement_query_schema(s.query);
    if (!s.insert_target) return;
    const auto &target = *s.insert_target;
    validate_source_binding(target);
    require(target.snapshot && target.snapshot->catalog_revision < INT64_MAX,
            "INSERT requires fixed target binding");
    require(output.size() == target.source_schema.size(), "INSERT output width mismatch");
    for (size_t i = 0; i < output.size(); ++i)
        require(output[i].type == target.source_schema[i].type, "INSERT output type mismatch");
}
std::string encode_statement(const StatementPlan &s) {
    validate_statement(s);
    if (!s.insert_target) return encode_native_query(s.query); // Preserve the SELECT wire contract.
    std::ostringstream out;
    out << "CSPARK_STATEMENT 2 INSERT " << std::quoted(encode_native_query(s.query)) << ' '
        << std::quoted(encode_source_binding(*s.insert_target));
    const auto wire = out.str();
    require(wire.size() <= 512 * 1024, "statement size limit");
    return wire;
}
StatementPlan decode_statement(const std::string &wire) {
    if (wire.rfind("CSPARK_STATEMENT", 0) != 0) return {decode_native_query(wire), {}};
    require(wire.size() <= 512 * 1024, "statement size limit");
    std::istringstream in(wire); std::string magic, version, command;
    in >> magic >> version >> command;
    require(magic == "CSPARK_STATEMENT" && version == "2" && command == "INSERT", "statement version/command");
    StatementPlan s{decode_native_query(wire_text::quoted(in)), decode_source_binding(wire_text::quoted(in))};
    wire_text::finish(in); validate_statement(s); return s;
}
} // namespace cspark
