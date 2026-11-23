#include "cspark/duckdb/semantic.hpp"
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/function/create_sort_key.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/main/client_context.hpp>

namespace cspark {
duckdb::unique_ptr<duckdb::Expression> prepare_native_order_key(duckdb::Connection &connection,duckdb::unique_ptr<duckdb::Expression> key) {
    if (!key) throw std::invalid_argument("null native order key");
    connection.context->RunFunctionInTransaction([&] {
        const auto type=key->GetReturnType();
        duckdb::ExpressionBinder::PushCollation(*connection.context,key,type);
        duckdb::TypeVisitor::VisitReplace(key->GetReturnType(),[](const duckdb::LogicalType &part) {
            // Nested empty collections need their own dispatch: the enclosing
            // zero-row kernel does not visit value-dependent child elements.
            duckdb::Vector input(part,duckdb::idx_t(0)),result(duckdb::LogicalType::BLOB,duckdb::idx_t(0));
            duckdb::CreateSortKeyHelpers::CreateSortKey(input,0,
                {duckdb::OrderType::ASCENDING,duckdb::OrderByNullType::NULLS_FIRST},result);
            return part;
        });
    });
    return key;
}
} // namespace cspark
