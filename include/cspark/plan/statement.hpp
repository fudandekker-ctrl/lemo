#pragma once
#include "cspark/plan/native_query.hpp"
#include "cspark/plan/source_binding.hpp"
namespace cspark {
// Logical statement only: no task graph, data-file bindings or transaction implementation.
struct StatementPlan {
    NativeQuery query;
    std::optional<SourceBinding> insert_target;
    std::vector<int64_t> overwrite_partitions = {};
};
Schema statement_query_schema(const NativeQuery &);
void validate_statement(const StatementPlan &);
std::string encode_statement(const StatementPlan &);
StatementPlan decode_statement(const std::string &);
} // namespace cspark
