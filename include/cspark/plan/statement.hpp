#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
// Logical statement only: no task graph, data-file bindings or transaction implementation.
struct StatementPlan {
    BoundPlan query;
    std::optional<BoundPlan> insert_target;
};
Schema statement_query_schema(const BoundPlan &);
void validate_statement(const StatementPlan &);
std::string encode_statement(const StatementPlan &);
StatementPlan decode_statement(const std::string &);
} // namespace cspark
