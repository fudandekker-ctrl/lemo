#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
namespace lemo {
// Logical statement only: no task graph, data-file bindings or transaction implementation.
struct StatementPlan {
    struct DeleteEquality { uint32_t field_id; int64_t value; };
    NativeQuery query;
    std::optional<SourceBinding> insert_target;
    std::vector<int64_t> overwrite_partitions = {};
    std::optional<DeleteEquality> cow_delete = {};
    bool cow_update = false;
    std::vector<std::string> rewrite_files = {};
    std::optional<int64_t> rewrite_partition = {};
    std::optional<NativeQuery> overwrite_scope = {};
    std::vector<std::string> import_files = {}; // Job-owned Parquet inputs, never catalog registrations.
    bool preserve_import_file = false;
};
// An unused, one-column VALUES declaration containing only literals and casts.
std::vector<Expression> overwrite_scope_literals(const NativeQuery &);
NativeQuery rewrite_files_query(const SourceBinding &);
NativeQuery import_files_query(const SourceBinding &);
LogicalSchema statement_query_schema(const NativeQuery &);
void validate_statement(const StatementPlan &);
std::string encode_statement(const StatementPlan &);
StatementPlan decode_statement(const std::string &);
} // namespace lemo
