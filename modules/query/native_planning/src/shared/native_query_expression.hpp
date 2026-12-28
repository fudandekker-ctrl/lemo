#pragma once
#include "lemo/plan/native_analysis.hpp"
#include <duckdb/parser/parsed_expression.hpp>
#include <functional>
#include <optional>

namespace duckdb { class Connection; class Expression; class LogicalType; class Value; }

namespace lemo::native_query_detail {
namespace d = duckdb;

// Only after NativeAnalysisRequest and source validation, with the observer
// registered. No result means the block needs relational binding. Binding
// errors propagate and must not be retried through a different path.
std::optional<d::vector<d::unique_ptr<d::Expression>>> bind_analysis_projection(
    d::Connection &, const NativeQuery &);

d::vector<d::unique_ptr<d::Expression>> bind_analysis_projection(d::Connection &, const NativeAnalysisRequest &);

// A conditional only needs the binding classes of its already planned operands.
d::unique_ptr<d::ParsedExpression> conditional_call(const BoundExpression &,
    d::vector<d::unique_ptr<d::ParsedExpression>> arguments);
d::LogicalType bind_conditional(d::Connection &, const BoundExpression &,
    const d::vector<d::unique_ptr<d::Expression>> &values);
void check_extremum_builtin(d::Connection &, const BoundExpression &);

bool is_numeric_marker(const BoundExpression &);
d::Value literal_value(const BoundExpression &);

struct NativeExpressionScope {
    std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> special;
};
d::unique_ptr<d::ParsedExpression> projection_expression(const AnalysisExpression &, const NativeExpressionScope &);
d::unique_ptr<d::ParsedExpression> expression(const Expression &value,bool unqualified=false,const std::vector<NativeQueryWindow> *windows=nullptr,const std::vector<NativeQueryAggregate> *aggregates=nullptr,bool binder_types=false,const NativeExpressionScope *scope=nullptr);
}
