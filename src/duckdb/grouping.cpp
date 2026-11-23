#include "cspark/duckdb/semantic.hpp"
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/main/client_context.hpp>
namespace cspark {
PreparedNativeGroupingKey prepare_native_grouping_key(duckdb::Connection &connection,
    duckdb::unique_ptr<duckdb::Expression> key) {
    if (!key || !key->GetReturnType().IsComplete()) throw std::invalid_argument("native grouping key is missing or incomplete");
    bool requires_representative = false;
    connection.context->RunFunctionInTransaction([&] {
        const auto type = key->GetReturnType();
        requires_representative = duckdb::ExpressionBinder::PushCollation(*connection.context, key, type);
        duckdb::TypeVisitor::VisitReplace(key->GetReturnType(), [](const duckdb::LogicalType &part) {
            duckdb::Vector input(part, duckdb::idx_t(0)), hashes(duckdb::LogicalType::HASH, duckdb::idx_t(0));
            duckdb::VectorOperations::Hash(input, hashes, 0);
            return part;
        });
    });
    return {std::move(key), requires_representative};
}
bool native_grouping_type_supported(duckdb::Connection &connection, const duckdb::LogicalType &type) {
    try {
        auto equality = bind_native_comparison(connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0),
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 1), duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM);
        auto prepared = prepare_native_grouping_key(connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0));
        return true;
    } catch (const std::exception &error) {
        const duckdb::ErrorData native_error(error);
        if (native_error.Type() == duckdb::ExceptionType::INVALID_TYPE) return false;
        throw;
    }
}
} // namespace cspark
