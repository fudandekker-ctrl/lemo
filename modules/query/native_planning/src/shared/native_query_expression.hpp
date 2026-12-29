#pragma once
#include "lemo/plan/native_analysis.hpp"
#include "lemo/common/sql_dialect.hpp"
#include <duckdb/parser/parsed_expression.hpp>
#include <functional>
#include <optional>

namespace duckdb { class Connection; class Expression; class LogicalType; class Value; }

namespace lemo::native_query_detail {
namespace d = duckdb;

// The PG wire marker is a missing declaration. UNKNOWN is only for
// inspecting descriptors, never a bound type, a literal or a CAST target.
d::LogicalType declared_type(const LogicalType &type);

// Only after NativeAnalysisRequest and source validation, with the observer
// registered. No result means the block needs relational binding. Binding
// errors propagate and must not be retried through a different path.
std::optional<d::vector<d::unique_ptr<d::Expression>>> bind_analysis_projection(
    d::Connection &, const NativeQuery &);

d::vector<d::unique_ptr<d::Expression>> bind_analysis_projection(d::Connection &, const NativeAnalysisRequest &);

d::unique_ptr<d::Expression> bind_literal(d::Connection &, const d::Value &);
d::LogicalType bind_literal_type(d::Connection &, const d::Value &);

// Bind the common operand type of a conditional, comparison or IN list using
// the binding classes of already planned values.
d::unique_ptr<d::ParsedExpression> common_operand_call(const BoundExpression &,
    d::vector<d::unique_ptr<d::ParsedExpression>> arguments);
d::LogicalType bind_common_operand_type(d::Connection &, const BoundExpression &,
    const d::vector<d::unique_ptr<d::Expression>> &values);
void check_extremum_builtin(d::Connection &, const BoundExpression &);

// Fixed adapter arguments must have the same values and types in the
// parsed analysis tree and in the executable Catalyst expression. Only
// parsed calls need physical dialect arguments here. LP providers add
// their own fixed slots when binding the prepared logical inputs.
std::optional<d::Value> scalar_trailing_argument(const ScalarContract &, size_t arity,
    std::optional<TrimPolicy> physical_trim = {});
bool is_numeric_marker(const BoundExpression &);
d::Value literal_value(const BoundExpression &);

d::unique_ptr<d::ParsedExpression> observe_expression(int64_t id, d::unique_ptr<d::ParsedExpression> child);

// Borrows the block while translating expressions. Independent controls and
// local projections have no aggregate or window slots.
class NativeExpressionScope {
public:
    explicit NativeExpressionScope(NativeQueryDialect dialect = NativeQueryDialect::Unspecified) : dialect_(dialect) {}
    NativeExpressionScope(const NativeQueryBlock &block, NativeQueryDialect dialect) : block_(&block), dialect_(dialect) {}

    std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> special;
    d::unique_ptr<d::ParsedExpression> parse(const Expression &value) const;
    d::unique_ptr<d::ParsedExpression> parse_unqualified(const Expression &value) const;
    d::unique_ptr<d::ParsedExpression> parse_projection(const AnalysisExpression &value) const;

private:
    d::unique_ptr<d::ParsedExpression> parse_node(const Expression &value, const NativeQueryBlock *owner,
                                                 bool unqualified) const;
    const NativeQueryBlock *block_ = nullptr;
    NativeQueryDialect dialect_;
};
}
