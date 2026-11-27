#include "lemo/native_planning/detail/runtime_functions.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/exception/binder_exception.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <utility>

namespace lemo::native_query_detail {
namespace {
namespace d = duckdb;
d::unique_ptr<d::FunctionData> bind_public_sum_result(d::BindScalarFunctionInput &input) {
    const auto &type = input.GetArguments().front()->GetReturnType();
    input.GetBoundFunction().SetReturnType(
        type == d::LogicalType::HUGEINT ? d::LogicalType::DECIMAL(38, 0) : type);
    return nullptr;
}
d::unique_ptr<d::Expression> lower_public_sum_result(d::FunctionBindExpressionInput &input) {
    auto value = std::move(input.children.front());
    if (value->GetReturnType() == d::LogicalType::HUGEINT)
        return d::BoundCastExpression::AddCastToType(input.context, std::move(value), d::LogicalType::DECIMAL(38, 0));
    return value;
}

static d::unique_ptr<d::Expression> bind_bigint_to_text(d::FunctionBindExpressionInput &input) {
    auto argument = std::move(input.children.front());
    if (argument->GetReturnType() != d::LogicalType::BIGINT)
        throw d::BinderException("native BIGINT to TEXT requires a BIGINT source after binding");
    return d::BoundCastExpression::AddCastToType(input.context, std::move(argument), d::LogicalType::VARCHAR);
}

} // namespace
void register_public_sum_result(d::Connection &connection) {
    connection.context->RunFunctionInTransaction([&] {
        d::ScalarFunction function(d::Identifier(public_sum_result_name), {d::LogicalType::ANY},
                                   d::LogicalType::ANY, nullptr, bind_public_sum_result);
        function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
        function.SetBindExpressionCallback(lower_public_sum_result);
        d::CreateScalarFunctionInfo info(std::move(function));
        auto &catalog = d::Catalog::GetSystemCatalog(*connection.context);
        catalog.CreateFunction(*connection.context, info);
        d::ScalarFunction bigint_to_text(d::Identifier("__cspark_bigint_to_text"), {d::LogicalType::ANY},
                                         d::LogicalType::VARCHAR, nullptr);
        bigint_to_text.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
        bigint_to_text.SetBindExpressionCallback(bind_bigint_to_text);
        d::CreateScalarFunctionInfo bigint_to_text_info(std::move(bigint_to_text));
        catalog.CreateFunction(*connection.context, bigint_to_text_info);
    });
}
} // namespace lemo::native_query_detail
