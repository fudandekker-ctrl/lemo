#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
template<class View> auto snapshot(const View &view) { return std::vector<typename View::Ptr>(view.begin(), view.end()); }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto number(int64_t n) { return planning_node<Literal>(d::Value::BIGINT(n)); }
void mismatch(const Expression &e, const std::string &condition) {
    const auto result = e.check_input_data_types();
    check(result.is_failure() && result.message == condition, ("expected " + condition + ", got " + result.message).c_str());
}
void frame_contracts(lemo::CatalystExpressionCompiler &compiler) {
    auto before = planning_node<UnboundedPreceding>();
    auto after = planning_node<UnboundedFollowing>();
    auto current = planning_node<CurrentRow>();
    check(before->resolved() && !before->nullable() && !before->foldable() && before->data_type() == d::LogicalType::SQLNULL,
          "special boundaries are unevaluable native NULL type descriptions");
    auto all = planning_node<SpecifiedWindowFrame>(RowFrame, before, after);
    check(all->resolved() && all->is_unbounded() && !all->is_value_bound() && !all->is_offset() &&
          all->sql() == "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "full frame flags and SQL");
    auto peers = planning_node<SpecifiedWindowFrame>(RowFrame, current, planning_node<CurrentRow>());
    check(peers->is_offset() && peers->resolved(), "source isOffset includes structurally equal special boundaries");
    for (const auto exclusion : {WindowFrameExclusion::NoOthers, WindowFrameExclusion::CurrentRow,
            WindowFrameExclusion::Group, WindowFrameExclusion::Ties}) {
        auto excluded = all->with_exclusion(exclusion);
        check(excluded->resolved() && excluded->exclusion() == exclusion &&
            excluded->fast_equals(*all) == (exclusion == WindowFrameExclusion::NoOthers),
            "exclusion participates in frame identity without changing the boundary contract");
        auto copied = planning_cast<const SpecifiedWindowFrame>(excluded->with_new_children({before, current}));
        check(copied->exclusion() == exclusion && copied->with_native_row_semantics()->exclusion() == exclusion,
            "frame child replacement and native preparation preserve exclusion");
        auto rebound = compiler.bind_window_frame(planning_node<SpecifiedWindowFrame>(RowFrame, number(-1), number(2))->with_exclusion(exclusion));
        check(rebound->resolved() && rebound->exclusion() == exclusion && rebound->comparison_matches_input(),
            "comparison binding preserves exclusion");
        check(peers->with_exclusion(exclusion)->is_offset() == (exclusion == WindowFrameExclusion::NoOthers),
            "excluded frames cannot masquerade as a Lead/Lag offset-only frame");
        if (exclusion != WindowFrameExclusion::NoOthers)
            check(excluded->sql().find(" EXCLUDE ") != std::string::npos, "diagnostic SQL retains exclusion");
    }
    try { all->data_type(); throw std::runtime_error("expected unsupported frame type access"); } catch (const std::logic_error &) {}
    auto raw = planning_node<SpecifiedWindowFrame>(RowFrame, number(-1), number(2));
    mismatch(*raw, "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND");
    auto bound = compiler.bind_window_frame(raw);
    check(bound->resolved() && bound->comparison_matches_input() && bound->is_value_bound() && !bound->native_comparison()->greater,
          "DuckDB evaluates signed boundary comparison and publishes immutable facts");
    auto wrong = compiler.bind_window_frame(planning_node<SpecifiedWindowFrame>(RowFrame, number(2), number(-1)));
    mismatch(*wrong, "SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON");
    auto native_empty = wrong->with_native_row_semantics();
    check(native_empty->resolved() && native_empty->native_rows_allow_empty() &&
        native_empty->comparison_matches_input() && native_empty->native_comparison()->greater &&
        !native_empty->fast_equals(*wrong),
        "DuckDB reversed ROWS is explicit without falsifying the actual comparison or changing Spark defaults");
    auto changed_native = planning_cast<const SpecifiedWindowFrame>(native_empty->with_new_children({number(4), number(1)}));
    check(changed_native->native_rows_allow_empty() && !changed_native->comparison_matches_input(),
        "row semantic policy survives replacement while obsolete comparison evidence expires");
    auto rebound_native = compiler.bind_window_frame(changed_native);
    check(rebound_native->resolved() && rebound_native->native_comparison()->greater &&
        rebound_native->comparison_matches_input() && rebound_native->native_rows_allow_empty(),
        "rebinding preserves the native empty-frame policy and records the new true comparison");
    auto cloned_native = planning_cast<const SpecifiedWindowFrame>(native_empty->clone());
    check(cloned_native && cloned_native->native_rows_allow_empty() && cloned_native->fast_equals(*native_empty),
        "cloning retains native row semantics as part of the immutable frame identity");
    bool rejected_native_range = false;
    try { planning_node<SpecifiedWindowFrame>(RangeFrame, number(2), number(1))->with_native_row_semantics(); }
    catch (const std::invalid_argument &) { rejected_native_range = true; }
    check(rejected_native_range, "ROWS-only native policy cannot relax RANGE type or boundary validation");
    auto invalid_native = planning_node<SpecifiedWindowFrame>(RowFrame, after, current)->with_native_row_semantics();
    mismatch(*invalid_native, "SPECIFIED_WINDOW_FRAME_INVALID_BOUND");
    auto stale = planning_cast<const SpecifiedWindowFrame>(bound->with_new_children({number(7), number(2)}));
    mismatch(*stale, "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND");
    mismatch(*compiler.bind_window_frame(stale), "SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON");
    auto attr = planning_node<AttributeReference>("a", d::LogicalType::BIGINT);
    auto dynamic_lower = planning_node<SpecifiedWindowFrame>(RangeFrame, attr, number(3));
    mismatch(*dynamic_lower, "SPECIFIED_WINDOW_FRAME_WITHOUT_FOLDABLE");
    check(compiler.bind_window_frame(dynamic_lower) == dynamic_lower, "failed structural check never evaluates input-dependent boundary");
    auto mixed = planning_node<SpecifiedWindowFrame>(RangeFrame, planning_node<Literal>(d::Value::DOUBLE(10)), number(2147483648LL));
    mismatch(*mixed, "SPECIFIED_WINDOW_FRAME_DIFF_TYPES");
    auto row_integer = planning_node<SpecifiedWindowFrame>(RowFrame, planning_node<Literal>(d::Value::INTEGER(1)), current);
    mismatch(*row_integer, "SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE");
    check(row_integer->check_input_data_types().parameters.at("expectedType") == "BIGINT", "native row offset binder target is explicit");
    auto invalid = planning_node<SpecifiedWindowFrame>(RangeFrame, after, current);
    mismatch(*invalid, "SPECIFIED_WINDOW_FRAME_INVALID_BOUND");
    auto precedence = planning_node<SpecifiedWindowFrame>(RangeFrame, after, planning_node<Literal>(d::Value("bad")));
    mismatch(*precedence, "SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE");
    auto interval = compiler.bind_window_frame(planning_node<SpecifiedWindowFrame>(RangeFrame,
        planning_node<Literal>(d::Value::INTERVAL(0, 1, 0)), planning_node<Literal>(d::Value::INTERVAL(0, 2, 0))));
    check(interval->resolved(), "interval comparison uses native engine semantics");
    auto cast = compiler.bind_cast(planning_node<Cast>(planning_node<Literal>(d::Value("invalid")), d::LogicalType::BIGINT));
    auto throwing = planning_node<SpecifiedWindowFrame>(RowFrame, cast, number(1));
    bool failed = false;
    try { compiler.bind_window_frame(throwing); } catch (const d::Exception &) { failed = true; }
    check(failed, "native constant evaluation errors propagate instead of producing a permissive binding");
}
void specification_contracts(lemo::CatalystExpressionCompiler &compiler) {
    auto current = planning_node<CurrentRow>();
    auto unspecified = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, planning_node<UnspecifiedFrame>());
    check(!unspecified->resolved(), "unspecified frame must be replaced in analysis");
    try { unspecified->check_input_data_types(); throw std::runtime_error("expected unspecified frame internal error"); }
    catch (const std::logic_error &) {}
    auto unbounded = planning_node<SpecifiedWindowFrame>(RangeFrame, planning_node<UnboundedPreceding>(), planning_node<UnboundedFollowing>());
    auto no_order = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, unbounded);
    check(no_order->resolved(), "fully unbounded RANGE does not need ordering");
    auto peers = planning_node<SpecifiedWindowFrame>(RangeFrame, current, current);
    mismatch(*planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, peers), "RANGE_FRAME_WITHOUT_ORDER");
    auto a = planning_node<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = planning_node<AttributeReference>("b", d::LogicalType::INTEGER);
    auto order = compiler.bind_order(planning_node<SortOrder>(a, SortDirection::ascending()));
    auto order_b = compiler.bind_order(planning_node<SortOrder>(b, SortDirection::descending()));
    auto frame = planning_node<SpecifiedWindowFrame>(RangeFrame, planning_node<Literal>(d::Value::INTEGER(1)), current);
    auto multiple = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{order, order_b}, frame);
    mismatch(*multiple, "RANGE_FRAME_MULTI_ORDER");
    auto raw = planning_node<WindowSpecDefinition>(Expression::Children{b}, SortOrder::Ordering{order}, frame);
    mismatch(*raw, "NATIVE_RANGE_FRAME_NOT_BOUND");
    auto bound = compiler.bind_window_spec(raw);
    check(bound->resolved() && bound->binding_matches_input() && bound->native_binding()->accepted,
          "native RANGE addition and subtraction binding proves type compatibility");
    auto native_frame = planning_node<SpecifiedWindowFrame>(RangeFrame,
        planning_node<Literal>(d::Value::DOUBLE(1.5)), number(1))->with_native_range_semantics();
    check(native_frame->resolved() && native_frame->native_range_semantics() && !native_frame->native_comparison(),
        "native RANGE preserves independently typed bounds and empty frames without a fabricated comparison proof");
    auto native_spec = compiler.bind_window_spec(planning_node<WindowSpecDefinition>(
        Expression::Children{}, SortOrder::Ordering{order}, native_frame));
    check(native_spec->resolved() && native_spec->binding_matches_input() &&
        native_spec->native_binding()->offset_type==d::LogicalType::DOUBLE &&
        native_spec->native_binding()->second_offset_type==d::LogicalType::BIGINT,
        "native RANGE authenticates both actual offset types against ORDER");
    auto first_only = native_spec->with_native_binding({d::LogicalType::INTEGER,d::LogicalType::DOUBLE,true});
    mismatch(*first_only,"NATIVE_RANGE_FRAME_NOT_BOUND");
    check(compiler.bind_window_spec(first_only)->resolved(),
        "a proof for only the first type cannot authorize a differently typed second RANGE boundary");
    const auto changed_frame = planning_node<SpecifiedWindowFrame>(RangeFrame,
        planning_node<Literal>(d::Value::DOUBLE(1.5)), planning_node<Literal>(d::Value::INTEGER(1)))->with_native_range_semantics();
    auto changed_children = snapshot(native_spec->children());changed_children.back() = changed_frame;
    auto stale_second = planning_cast<const WindowSpecDefinition>(native_spec->with_new_children(changed_children));
    mismatch(*stale_second,"NATIVE_RANGE_FRAME_NOT_BOUND");
    auto rebound_second = compiler.bind_window_spec(stale_second);
    check(rebound_second->resolved() && rebound_second->native_binding()->second_offset_type==d::LogicalType::INTEGER,
        "changing only the second offset type invalidates its original native arithmetic qualification");
    auto cloned_range = planning_cast<const SpecifiedWindowFrame>(native_frame->clone());
    check(cloned_range && cloned_range->native_range_semantics() && cloned_range->fast_equals(*native_frame),
        "native RANGE policy participates in immutable frame cloning and equality");
    const auto invalid_preceding = planning_node<SpecifiedWindowFrame>(RangeFrame,
        number(-1), planning_node<CurrentRow>())->with_native_range_semantics(NativeFrameDirection::Preceding);
    const auto invalid_following = invalid_preceding->with_native_range_semantics(NativeFrameDirection::Following);
    const auto cloned_preceding = planning_cast<const SpecifiedWindowFrame>(invalid_preceding->clone());
    check(cloned_preceding && cloned_preceding->fast_equals(*invalid_preceding) &&
        !cloned_preceding->fast_equals(*invalid_following) &&
        cloned_preceding->native_frame_direction(true) == NativeFrameDirection::Preceding,
        "native RANGE preserves the explicit direction of an invalid signed offset until execution");
    bool rejected_native_rows = false;
    try { planning_node<SpecifiedWindowFrame>(RowFrame,number(1),number(2))->with_native_range_semantics(); }
    catch (const std::invalid_argument &) { rejected_native_rows = true; }
    check(rejected_native_rows,"native RANGE policy cannot alter ROWS validation");
    auto date = planning_node<AttributeReference>("date", d::LogicalType::DATE);
    auto date_spec = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{
        planning_node<SortOrder>(date, SortDirection::ascending())}, frame);
    check(compiler.bind_window_spec(date_spec)->resolved(), "native date/integer RANGE binding");
    auto timestamp = planning_node<AttributeReference>("ts", d::LogicalType::TIMESTAMP);
    auto interval_frame = planning_node<SpecifiedWindowFrame>(RangeFrame,
        planning_node<Literal>(d::Value::INTERVAL(0, 1, 0)), current);
    auto interval_spec = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{
        planning_node<SortOrder>(timestamp, SortDirection::ascending())}, interval_frame);
    check(compiler.bind_window_spec(interval_spec)->resolved(), "native timestamp/interval RANGE binding");
    auto boolean = planning_node<AttributeReference>("flag", d::LogicalType::BOOLEAN);
    auto incompatible = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{
        planning_node<SortOrder>(boolean, SortDirection::ascending())}, frame);
    mismatch(*compiler.bind_window_spec(incompatible), "RANGE_FRAME_INVALID_TYPE");
    auto children = snapshot(bound->children());
    children[1] = compiler.bind_order(planning_node<SortOrder>(boolean, SortDirection::ascending()));
    auto stale = planning_cast<const WindowSpecDefinition>(bound->with_new_children(children));
    mismatch(*stale, "NATIVE_RANGE_FRAME_NOT_BOUND");
    check(bound->children().size() == 3 && bound->partition_spec()[0] == b && bound->order_spec().size() == 1 &&
          bound->sql().find("PARTITION BY b ORDER BY a ASC NULLS FIRST RANGE BETWEEN") != std::string::npos,
          "source partition/order/frame child order and SQL");
    auto placeholder = planning_node<UnresolvedWindowExpression>(a, WindowSpecReference("w"));
    check(!placeholder->resolved() && !placeholder->foldable() && placeholder->has_own_pattern(TreePattern::UNRESOLVED_WINDOW_EXPRESSION),
          "unresolved window reference remains a source unary description");
    auto replaced = planning_cast<const UnresolvedWindowExpression>(placeholder->with_new_children({b}));
    check(replaced && replaced->window_spec().name == "w" && replaced->child() == b, "unresolved window child copy preserves reference");
    auto window = planning_node<WindowExpression>(a, bound);
    check(window->resolved() && window->nullable() == a->nullable() && !window->foldable() && window->data_type() == a->data_type() &&
          WindowExpression::has_window_expression(*planning_node<Alias>(window, "win")), "window delegates function metadata and ordinary-child search");
    auto relation = planning_node<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto alias = planning_node<Alias>(window, "win");
    check(!planning_node<Project>(Project::ProjectList{alias}, relation)->resolved(), "real WindowExpression makes Project unresolved");
    check(!planning_node<Aggregate>(Expression::Children{}, Aggregate::AggregateList{alias}, relation)->resolved(), "real WindowExpression makes Aggregate unresolved");
    check(planning_node<Window>(Window::WindowExpressions{alias}, Expression::Children{b}, SortOrder::Ordering{order}, relation)->resolved(),
          "logical Window composes actual permanent window expression and native-bound specification");
    check(WindowExpression::expression_to_ignore_nulls(*Literal::true_literal(), "f") &&
          !WindowExpression::expression_to_ignore_nulls(*Literal::false_literal(), "f"), "source ignoreNulls only accepts boolean literals");
    try { WindowExpression::expression_to_ignore_nulls(*number(1), "f"); throw std::runtime_error("expected ignoreNulls parameter rejection"); }
    catch (const WindowDescriptionError &e) { check(e.condition == "INVALID_PARAMETER_VALUE.BOOLEAN" && e.sql_state == "22023" && e.parameters.at("parameter") == "`ignoreNulls`", "ignoreNulls source error identity"); }
}
} // namespace
int main() {
    try {
        lemo::execution::PlanningHeapHost host;
        host.invoke([](lemo::execution::PlanningOwnerAccess &) {
            d::DuckDB database(nullptr); d::Connection connection(database);
            lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
            frame_contracts(compiler); specification_contracts(compiler);
        });
        host.close();
        std::cout << "Window expression/frame native contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
