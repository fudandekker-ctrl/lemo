#pragma once
#include "lemo/common/table_types.hpp"
#include "lemo/plan/logical.hpp"
namespace lemo {
// Fixed metadata only. A binding is neither a query nor an executable plan.
struct SourceBinding {
    std::string source_name;
    LogicalSchema source_schema;
    std::optional<SourceSnapshot> snapshot;
};
SourceBinding source_binding(const std::string &, const TableDefinition &);
void validate_source_binding(const SourceBinding &);
std::string encode_source_binding(const SourceBinding &);
SourceBinding decode_source_binding(const std::string &);
} // namespace lemo
