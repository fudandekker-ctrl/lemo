#include "cspark/plan/statement.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("statement: ") + message);
}
}
Schema statement_query_schema(const BoundPlan &p) {
    validate_bound_plan(p);
    if(p.native_query && !p.native_blocks.empty())return p.native_blocks.at(p.native_root-1).output_schema;
    if(p.graph){const auto id=p.graph->operators.outputs.front().node;for(const auto &n:p.graph->operators.nodes)if(n.id==id)return n.schema;}
    if (p.relational) return p.relational->output_schema;
    Schema schema;
    for (const auto &o : p.nodes.back().outputs) schema.push_back(o.field);
    return schema;
}
void validate_statement(const StatementPlan &s) {
    const auto output = statement_query_schema(s.query);
    if (!s.insert_target) return;
    const auto &target = *s.insert_target;
    validate_bound_plan(target);
    require(!target.relational && target.nodes.size() == 2 &&
            target.nodes.front().kind == BoundNodeKind::Scan &&
            target.nodes.back().kind == BoundNodeKind::Project && target.snapshot &&
            target.snapshot->catalog_revision > 0 && target.snapshot->catalog_revision < INT64_MAX,
            "INSERT requires fixed target binding");
    TableDefinition t; t.schema = target.source_schema; t.snapshot = target.snapshot;
    require(encode_bound_plan(source_binding(target.source_name, t)) == encode_bound_plan(target),
            "INSERT target must be an identity source binding");
    require(output.size() == target.source_schema.size(), "INSERT output width mismatch");
    for (size_t i = 0; i < output.size(); ++i)
        require(output[i].type == target.source_schema[i].type, "INSERT output type mismatch");
}
std::string encode_statement(const StatementPlan &s) {
    validate_statement(s);
    if (!s.insert_target) return encode_bound_plan(s.query); // Preserve the SELECT wire contract.
    std::ostringstream out;
    out << "CSPARK_STATEMENT 1 INSERT " << std::quoted(encode_bound_plan(s.query)) << ' '
        << std::quoted(encode_bound_plan(*s.insert_target));
    const auto wire = out.str();
    require(wire.size() <= 512 * 1024, "statement size limit");
    return wire;
}
StatementPlan decode_statement(const std::string &wire) {
    if (wire.rfind("CSPARK_STATEMENT", 0) != 0) return {decode_bound_plan(wire), {}};
    require(wire.size() <= 512 * 1024, "statement size limit");
    std::istringstream in(wire); std::string magic, version, command;
    in >> magic >> version >> command;
    require(magic == "CSPARK_STATEMENT" && version == "1" && command == "INSERT", "statement version/command");
    StatementPlan s{decode_bound_plan(wire_text::quoted(in)), decode_bound_plan(wire_text::quoted(in))};
    wire_text::finish(in); validate_statement(s); return s;
}
} // namespace cspark
