#include "lemo/duckdb/semantic.hpp"
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/main/client_context.hpp>
namespace lemo {
PreparedNativeGroupingKey prepare_native_grouping_key(duckdb::Connection &connection,
    duckdb::unique_ptr<duckdb::Expression> key) {
    if (!key || !key->GetReturnType().IsComplete()) throw std::invalid_argument("native grouping key is missing or incomplete");
    bool requires_representative = false;
    connection.context->RunFunctionInTransaction([&] {
        requires_representative = apply_native_comparison_key(*connection.context, key, ComparisonKeyUse::Hash);
        duckdb::TypeVisitor::VisitReplace(key->GetReturnType(), [](const duckdb::LogicalType &part) {
            duckdb::Vector input(part, duckdb::idx_t(0)), hashes(duckdb::LogicalType::HASH, duckdb::idx_t(0));
            duckdb::VectorOperations::Hash(input, hashes, 0);
            return part;
        });
    });
    return {std::move(key), requires_representative};
}
bool native_direct_hash_key(duckdb::Connection &connection, const duckdb::LogicalType &type) {
    auto prepared = prepare_native_grouping_key(connection,
        duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0));
    if (prepared.requires_representative) return false;
    const auto *slot = dynamic_cast<const duckdb::BoundReferenceExpression *>(prepared.key.get());
    if (!slot || slot->Index() != 0 || !slot->GetReturnType().EqualsIncludingCollation(type))
        throw std::invalid_argument("native Hash preparation changed its scalar slot/type");
    return true;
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
} // namespace lemo
