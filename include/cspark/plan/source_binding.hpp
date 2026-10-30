#pragma once
#include "cspark/plan/logical.hpp"
namespace cspark {
// Fixed metadata only. A binding is neither a query nor an executable plan.
struct SourceBinding {
    std::string source_name;
    Schema source_schema;
    std::optional<SourceSnapshot> snapshot;
};
SourceBinding source_binding(const std::string &, const TableDefinition &);
void validate_source_binding(const SourceBinding &);
std::string encode_source_binding(const SourceBinding &);
SourceBinding decode_source_binding(const std::string &);
} // namespace cspark
