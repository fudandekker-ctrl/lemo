#pragma once
#include "lemo/plan/native_query.hpp"
#include <duckdb/parser/parsed_expression.hpp>
#include <functional>

namespace lemo::native_query_detail {
namespace d = duckdb;
struct NativeExpressionScope {
    std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> special;
};
d::unique_ptr<d::ParsedExpression> expression(const Expression &value,bool unqualified=false,const std::vector<NativeQueryWindow> *windows=nullptr,const std::vector<NativeQueryAggregate> *aggregates=nullptr,bool binder_types=false,const NativeExpressionScope *scope=nullptr);
}
