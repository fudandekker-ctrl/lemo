#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto number(int64_t n) { return std::make_shared<Literal>(d::Value::BIGINT(n)); }
void mismatch(const Expression &e, const std::string &condition) {
    const auto result = e.check_input_data_types();
    check(result.is_failure() && result.message == condition, ("expected " + condition + ", got " + result.message).c_str());
}
void frame_contracts(cspark::CatalystExpressionCompiler &compiler) {
    auto before = std::make_shared<UnboundedPreceding>();
    auto after = std::make_shared<UnboundedFollowing>();
    auto current = std::make_shared<CurrentRow>();
    check(before->resolved() && !before->nullable() && !before->foldable() && before->data_type() == d::LogicalType::SQLNULL,
          "special boundaries are unevaluable native NULL type descriptions");
    auto all = std::make_shared<SpecifiedWindowFrame>(RowFrame, before, after);
    check(all->resolved() && all->is_unbounded() && !all->is_value_bound() && !all->is_offset() &&
          all->sql() == "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "full frame flags and SQL");
    auto peers = std::make_shared<SpecifiedWindowFrame>(RowFrame, current, std::make_shared<CurrentRow>());
    check(peers->is_offset() && peers->resolved(), "source isOffset includes structurally equal special boundaries");
    try { all->data_type(); throw std::runtime_error("expected unsupported frame type access"); } catch (const std::logic_error &) {}
    auto raw = std::make_shared<SpecifiedWindowFrame>(RowFrame, number(-1), number(2));
    mismatch(*raw, "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND");
    auto bound = compiler.bind_window_frame(raw);
    check(bound->resolved() && bound->comparison_matches_input() && bound->is_value_bound() && !bound->native_comparison()->greater,
          "DuckDB evaluates signed boundary comparison and publishes immutable facts");
    auto wrong = compiler.bind_window_frame(std::make_shared<SpecifiedWindowFrame>(RowFrame, number(2), number(-1)));
    mismatch(*wrong, "SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON");
    auto stale = std::dynamic_pointer_cast<const SpecifiedWindowFrame>(bound->with_new_children({number(7), number(2)}));
    mismatch(*stale, "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND");
    mismatch(*compiler.bind_window_frame(stale), "SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON");
    auto attr = std::make_shared<AttributeReference>("a", d::LogicalType::BIGINT);
    auto dynamic_lower = std::make_shared<SpecifiedWindowFrame>(RangeFrame, attr, number(3));
    mismatch(*dynamic_lower, "SPECIFIED_WINDOW_FRAME_WITHOUT_FOLDABLE");
    check(compiler.bind_window_frame(dynamic_lower) == dynamic_lower, "failed structural check never evaluates input-dependent boundary");
    auto mixed = std::make_shared<SpecifiedWindowFrame>(RangeFrame, std::make_shared<Literal>(d::Value::DOUBLE(10)), number(2147483648LL));
    mismatch(*mixed, "SPECIFIED_WINDOW_FRAME_DIFF_TYPES");
    auto row_integer = std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<Literal>(d::Value::INTEGER(1)), current);
    mismatch(*row_integer, "SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE");
    check(row_integer->check_input_data_types().parameters.at("expectedType") == "BIGINT", "native row offset binder target is explicit");
    auto invalid = std::make_shared<SpecifiedWindowFrame>(RangeFrame, after, current);
    mismatch(*invalid, "SPECIFIED_WINDOW_FRAME_INVALID_BOUND");
    auto precedence = std::make_shared<SpecifiedWindowFrame>(RangeFrame, after, std::make_shared<Literal>(d::Value("bad")));
    mismatch(*precedence, "SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE");
    auto interval = compiler.bind_window_frame(std::make_shared<SpecifiedWindowFrame>(RangeFrame,
        std::make_shared<Literal>(d::Value::INTERVAL(0, 1, 0)), std::make_shared<Literal>(d::Value::INTERVAL(0, 2, 0))));
    check(interval->resolved(), "interval comparison uses native engine semantics");
    auto cast = compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value("invalid")), d::LogicalType::BIGINT));
    auto throwing = std::make_shared<SpecifiedWindowFrame>(RowFrame, cast, number(1));
    bool failed = false;
    try { compiler.bind_window_frame(throwing); } catch (const d::Exception &) { failed = true; }
    check(failed, "native constant evaluation errors propagate instead of producing a permissive binding");
}
void specification_contracts(cspark::CatalystExpressionCompiler &compiler) {
    auto current = std::make_shared<CurrentRow>();
    auto unspecified = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, std::make_shared<UnspecifiedFrame>());
    check(!unspecified->resolved(), "unspecified frame must be replaced in analysis");
    try { unspecified->check_input_data_types(); throw std::runtime_error("expected unspecified frame internal error"); }
    catch (const std::logic_error &) {}
    auto unbounded = std::make_shared<SpecifiedWindowFrame>(RangeFrame, std::make_shared<UnboundedPreceding>(), std::make_shared<UnboundedFollowing>());
    auto no_order = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, unbounded);
    check(no_order->resolved(), "fully unbounded RANGE does not need ordering");
    auto peers = std::make_shared<SpecifiedWindowFrame>(RangeFrame, current, current);
    mismatch(*std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, peers), "RANGE_FRAME_WITHOUT_ORDER");
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER);
    auto order = compiler.bind_order(std::make_shared<SortOrder>(a, SortDirection::ascending()));
    auto order_b = compiler.bind_order(std::make_shared<SortOrder>(b, SortDirection::descending()));
    auto frame = std::make_shared<SpecifiedWindowFrame>(RangeFrame, std::make_shared<Literal>(d::Value::INTEGER(1)), current);
    auto multiple = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{order, order_b}, frame);
    mismatch(*multiple, "RANGE_FRAME_MULTI_ORDER");
    auto raw = std::make_shared<WindowSpecDefinition>(Expression::Children{b}, SortOrder::Ordering{order}, frame);
    mismatch(*raw, "NATIVE_RANGE_FRAME_NOT_BOUND");
    auto bound = compiler.bind_window_spec(raw);
    check(bound->resolved() && bound->binding_matches_input() && bound->native_binding()->accepted,
          "native RANGE addition and subtraction binding proves type compatibility");
    auto date = std::make_shared<AttributeReference>("date", d::LogicalType::DATE);
    auto date_spec = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{
        std::make_shared<SortOrder>(date, SortDirection::ascending())}, frame);
    check(compiler.bind_window_spec(date_spec)->resolved(), "native date/integer RANGE binding");
    auto timestamp = std::make_shared<AttributeReference>("ts", d::LogicalType::TIMESTAMP);
    auto interval_frame = std::make_shared<SpecifiedWindowFrame>(RangeFrame,
        std::make_shared<Literal>(d::Value::INTERVAL(0, 1, 0)), current);
    auto interval_spec = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{
        std::make_shared<SortOrder>(timestamp, SortDirection::ascending())}, interval_frame);
    check(compiler.bind_window_spec(interval_spec)->resolved(), "native timestamp/interval RANGE binding");
    auto boolean = std::make_shared<AttributeReference>("flag", d::LogicalType::BOOLEAN);
    auto incompatible = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{
        std::make_shared<SortOrder>(boolean, SortDirection::ascending())}, frame);
    mismatch(*compiler.bind_window_spec(incompatible), "RANGE_FRAME_INVALID_TYPE");
    auto children = bound->children();
    children[1] = compiler.bind_order(std::make_shared<SortOrder>(boolean, SortDirection::ascending()));
    auto stale = std::dynamic_pointer_cast<const WindowSpecDefinition>(bound->with_new_children(children));
    mismatch(*stale, "NATIVE_RANGE_FRAME_NOT_BOUND");
    check(bound->children().size() == 3 && bound->partition_spec()[0] == b && bound->order_spec().size() == 1 &&
          bound->sql().find("PARTITION BY b ORDER BY a ASC NULLS FIRST RANGE BETWEEN") != std::string::npos,
          "source partition/order/frame child order and SQL");
    auto placeholder = std::make_shared<UnresolvedWindowExpression>(a, WindowSpecReference("w"));
    check(!placeholder->resolved() && !placeholder->foldable() && placeholder->has_own_pattern(TreePattern::UNRESOLVED_WINDOW_EXPRESSION),
          "unresolved window reference remains a source unary description");
    auto replaced = std::dynamic_pointer_cast<const UnresolvedWindowExpression>(placeholder->with_new_children({b}));
    check(replaced && replaced->window_spec().name == "w" && replaced->child() == b, "unresolved window child copy preserves reference");
    auto window = std::make_shared<WindowExpression>(a, bound);
    check(window->resolved() && window->nullable() == a->nullable() && !window->foldable() && window->data_type() == a->data_type() &&
          WindowExpression::has_window_expression(*std::make_shared<Alias>(window, "win")), "window delegates function metadata and ordinary-child search");
    auto relation = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto alias = std::make_shared<Alias>(window, "win");
    check(!std::make_shared<Project>(Project::ProjectList{alias}, relation)->resolved(), "real WindowExpression makes Project unresolved");
    check(!std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{alias}, relation)->resolved(), "real WindowExpression makes Aggregate unresolved");
    check(std::make_shared<Window>(Window::WindowExpressions{alias}, Expression::Children{b}, SortOrder::Ordering{order}, relation)->resolved(),
          "logical Window composes actual permanent window expression and native-bound specification");
    check(WindowExpression::expression_to_ignore_nulls(*Literal::true_literal(), "f") &&
          !WindowExpression::expression_to_ignore_nulls(*Literal::false_literal(), "f"), "source ignoreNulls only accepts boolean literals");
    try { WindowExpression::expression_to_ignore_nulls(*number(1), "f"); throw std::runtime_error("expected ignoreNulls parameter rejection"); }
    catch (const WindowDescriptionError &e) { check(e.condition == "INVALID_PARAMETER_VALUE.BOOLEAN" && e.sql_state == "22023" && e.parameters.at("parameter") == "`ignoreNulls`", "ignoreNulls source error identity"); }
}
} // namespace
int main() {
    try { d::DuckDB database(nullptr); d::Connection connection(database); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
          frame_contracts(compiler); specification_contracts(compiler); std::cout << "Window expression/frame native contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
