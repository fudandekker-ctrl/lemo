#include "cspark/plan/source_binding.hpp"
#include "cspark/common/wire_text.hpp"
#include "source_binding_validation.hpp"
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace cspark {
void validate_source_binding(const SourceBinding &binding) {
    bound_validation_detail::validate_source_descriptor(binding.source_name, binding.source_schema, binding.snapshot);
}
SourceBinding source_binding(const std::string &name, const TableDefinition &table) {
    SourceBinding result{name, table.schema, table.snapshot};
    validate_source_binding(result);
    return result;
}
std::string encode_source_binding(const SourceBinding &binding) {
    validate_source_binding(binding);
    std::ostringstream out;
    out << "CSPARK_SOURCE_BINDING 1 " << std::quoted(binding.source_name) << ' ' << binding.source_schema.size() << '\n';
    for (const auto &field : binding.source_schema)
        out << field.id << ' ' << std::quoted(field.name) << ' ' << unsigned(field.type.kind) << ' '
            << field.type.precision << ' ' << field.type.scale << ' ' << field.nullable << '\n';
    out << bool(binding.snapshot);
    if (binding.snapshot) {
        const auto &s = *binding.snapshot;
        out << ' ' << std::quoted(s.table_id) << ' ' << s.catalog_revision << ' '
            << std::quoted(s.metadata_uri) << ' ' << s.snapshot_id;
    }
    out << '\n';
    auto wire = out.str();
    if (wire.size() > 512 * 1024 || wire.find('\0') != std::string::npos)
        throw std::invalid_argument("source binding exceeds wire limits");
    return wire;
}
SourceBinding decode_source_binding(const std::string &wire) {
    if (wire.size() > 512 * 1024 || wire.find('\0') != std::string::npos)
        throw std::invalid_argument("invalid source binding wire");
    std::istringstream in(wire);
    const auto token = [&] { std::string s; wire_text::require(bool(in >> s), "truncated source binding"); return s; };
    const auto number = [&](uint64_t limit) { return wire_text::integer(token(), limit); };
    wire_text::require(token() == "CSPARK_SOURCE_BINDING" && number(1) == 1, "source binding version");
    SourceBinding result;
    result.source_name = wire_text::quoted(in);
    const auto count = number(10000);
    for (uint64_t i = 0; i < count; ++i) {
        ColumnField field;
        field.id = static_cast<uint32_t>(number(UINT32_MAX));
        field.name = wire_text::quoted(in);
        field.type.kind = static_cast<TypeKind>(number(unsigned(TypeKind::Last)));
        field.type.precision = static_cast<uint32_t>(number(38));
        field.type.scale = static_cast<uint32_t>(number(38));
        field.nullable = number(1);
        type_sql(field.type);
        result.source_schema.push_back(std::move(field));
    }
    if (number(1)) {
        SourceSnapshot snapshot;
        snapshot.table_id = wire_text::quoted(in);
        snapshot.catalog_revision = static_cast<int64_t>(number(INT64_MAX));
        snapshot.metadata_uri = wire_text::quoted(in);
        snapshot.snapshot_id = static_cast<int64_t>(number(INT64_MAX));
        result.snapshot = std::move(snapshot);
    }
    wire_text::finish(in);
    validate_source_binding(result);
    return result;
}
} // namespace cspark
