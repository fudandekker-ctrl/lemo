#include "cspark/catalyst/analysis/window_frame_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
template<class T, class U> auto as(const std::shared_ptr<U> &p) { auto result = std::dynamic_pointer_cast<const T>(p); check(bool(result), "unexpected window coercion shape"); return result; }
E integer(int n) { return std::make_shared<Literal>(d::Value::INTEGER(n)); }
E bigint(int64_t n) { return std::make_shared<Literal>(d::Value::BIGINT(n)); }
auto current() { return std::make_shared<CurrentRow>(); }
auto order(cspark::CatalystExpressionCompiler &compiler, d::LogicalType type) {
    return compiler.bind_order(std::make_shared<SortOrder>(std::make_shared<AttributeReference>("o", type), SortDirection::ascending()));
}
auto spec(SortOrder::Ordering orders, E lower, E upper, Expression::Children partitions = {}, FrameType type = RangeFrame) {
    return std::make_shared<WindowSpecDefinition>(std::move(partitions), std::move(orders), std::make_shared<SpecifiedWindowFrame>(type, std::move(lower), std::move(upper)));
}
auto frame(const std::shared_ptr<const WindowSpecDefinition> &s) { return as<SpecifiedWindowFrame>(s->frame_specification()); }
P project(E e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "w")}, std::make_shared<OneRowRelation>()); }
E value(const P &p) { return as<Alias>(as<Project>(p)->project_list()[0])->child(); }
class Batch final : public RuleExecutor<LogicalPlan> {
public:
    explicit Batch(std::shared_ptr<const WindowFrameCoercion> rule) : rule_(std::move(rule)) {}
protected:
    std::string name() const override { return "WindowFrameCoercionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override { return {{"Resolution", fixed_point(3, true, "windowFrameCoercionTestMaxIterations"), {rule_}}}; }
private:
    std::shared_ptr<const WindowFrameCoercion> rule_;
};
void source_gate_and_native_handoff() {
    d::DuckDB database(nullptr); d::Connection connection(database); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_window_frame_type_coercion_bindings(connection); auto helper = std::make_shared<WindowFrameTypeCoercion>(bindings);
    auto rule = std::make_shared<WindowFrameCoercion>(helper, true); auto long_order = order(compiler, d::LogicalType::BIGINT);
    auto unresolved = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"p"});
    auto original = spec({long_order}, integer(3), bigint(2147483648LL), {unresolved});
    const TreeNodeTag<int> tag{"window_frame_coercion"}; original->set_tag_value(tag, 6);
    auto input = project(original); Batch batch(rule); auto output = batch.execute(input); auto changed = as<WindowSpecDefinition>(value(output));
    check(changed->partition_spec()[0] == unresolved && changed->order_spec()[0] == long_order && !changed->children_resolved(), "source rule coerces with unresolved PARTITION BY and retains order/partition");
    check(as<Cast>(frame(changed)->lower())->child() == frame(original)->lower() && frame(changed)->upper() == frame(original)->upper(), "only mismatched boundary receives Cast");
    check(changed->get_tag_value(tag) == 6 && as<Alias>(as<Project>(output)->project_list()[0])->expr_id() == as<Alias>(as<Project>(input)->project_list()[0])->expr_id() && value(input) == original, "tags, external identity and original tree preserved");
    check(compiler.evaluate_constant(frame(changed)->lower()) == d::Value::BIGINT(3), "bound boundary Cast executes in DuckDB");
    check(batch.execute(output)->fast_equals(*output), "source three-iteration FixedPoint converges");
    auto date = spec({order(compiler, d::LogicalType::DATE)}, std::make_shared<Literal>(d::Value::DOUBLE(10)), bigint(2147483648LL), {unresolved});
    check(helper->apply(date) == date, "source DATE exemption before cast qualification");
    auto special = spec({long_order}, current(), std::make_shared<UnboundedFollowing>(), {unresolved});
    check(helper->apply(special) == special, "source special boundaries remain unevaluated and unchanged");
    auto zoned = spec({order(compiler, d::LogicalType::TIMESTAMP_TZ)}, integer(1), current());
    check(WindowFrameTypeCoercion().apply(zoned) == zoned, "source instant TimestampType exemption maps to native TIMESTAMP_TZ");
    auto raw_order = std::make_shared<SortOrder>(bigint(1), SortDirection::ascending());
    auto waiting = project(spec({raw_order}, integer(-1), bigint(2)));
    check(rule->apply(waiting)->fast_equals(*waiting), "unprepared SortOrder waits even when its child is resolved");
    auto unresolved_order = std::make_shared<SortOrder>(unresolved, SortDirection::ascending());
    auto waiting_name = project(spec({unresolved_order}, integer(-1), bigint(2)));
    check(rule->apply(waiting_name)->fast_equals(*waiting_name), "unresolved order waits before any type reads");
    auto rows = spec({long_order}, integer(1), current(), {}, RowFrame); auto no_order = spec({}, integer(1), current()); auto multiple = spec({long_order,long_order}, integer(1), current());
    auto unspecified = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{long_order}, std::make_shared<UnspecifiedFrame>());
    for (E e : {E(rows),E(no_order),E(multiple),E(unspecified)}) check(helper->apply(e) == e, "ROWS, no/multiple order and unspecified frames not handled by type rule");
    auto analyzed = project(original); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
    CombinedTypeCoercionRule combined({std::make_shared<WindowFrameCoercion>(helper)});
    check(value(combined.apply(input))->fast_equals(*changed), "production Combined consumes source transform without test-only RuleId");
    auto before = compiler.bind_window_spec(spec({long_order}, integer(-1), integer(2)));
    check(before->resolved() && frame(before)->native_comparison() && before->native_binding(), "fixture has complete native frame and RANGE proofs before boundary rewrite");
    auto rewritten = as<WindowSpecDefinition>(helper->apply(before));
    check(!rewritten->native_binding() && !frame(rewritten)->native_comparison() && !rewritten->resolved(), "changed boundaries clear invalid frame/RANGE preparation");
    auto prepared = compiler.bind_window_spec(rewritten);
    check(prepared->resolved() && frame(prepared)->comparison_matches_input() && prepared->binding_matches_input() && helper->apply(prepared) == prepared, "real native comparison/order/arithmetic preparation consumes new Cast and stable repeat preserves proofs");
    auto reversed = as<WindowSpecDefinition>(helper->apply(spec({long_order}, integer(2), bigint(-1))));
    auto checked = compiler.bind_window_spec(reversed);
    check(frame(checked)->check_input_data_types().message == "SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON", "native comparison after coercion still rejects reversed bounds");
    auto timestamp_order = order(compiler, d::LogicalType::TIMESTAMP);
    auto interval = std::make_shared<Literal>(d::Value::INTERVAL(0, 1, 0)); auto timestamp = spec({timestamp_order}, interval, current());
    int checks = 0; auto counted = bindings; counted.can_cast = [&](const auto &a, const auto &b) { ++checks; return bindings.can_cast(a,b); };
    check(WindowFrameTypeCoercion(counted).apply(timestamp) == timestamp && checks == 1 && bindings.can_cast({d::LogicalType::INTERVAL},{d::LogicalType::TIMESTAMP}) == std::optional<bool>(false), "NTZ is not exempt: native unavailable cast returns false");
    check(compiler.bind_window_spec(timestamp)->resolved(), "unavailable interval-to-timestamp Cast does not reject valid native timestamp plus interval RANGE");
}
bool never_execute(d::Vector &, d::Vector &, d::idx_t, d::CastParameters &) { throw std::runtime_error("custom cast must not execute"); }
void qualification_failures_and_lifetime() {
    d::DuckDB database(nullptr); d::Connection connection(database); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_window_frame_type_coercion_bindings(connection); auto long_order = order(compiler, d::LogicalType::BIGINT);
    auto original = spec({long_order}, integer(-1), integer(2));
    rejects([&] { WindowFrameTypeCoercion().apply(original); }, "qualification unavailable");
    auto denied = bindings; denied.can_cast = [](const auto &, const auto &) -> std::optional<bool> { return false; };
    check(WindowFrameTypeCoercion(denied).apply(original) == original, "known denied cast preserves boundary");
    auto unknown = bindings; unknown.can_cast = [](const auto &, const auto &) -> std::optional<bool> { return {}; };
    rejects([&] { WindowFrameTypeCoercion(unknown).apply(original); }, "domain is not qualified");
    auto failure = bindings; failure.can_cast = [](const auto &, const auto &) -> std::optional<bool> { throw std::runtime_error("qualification failed"); };
    rejects([&] { WindowFrameTypeCoercion(failure).apply(original); }, "qualification failed");
    std::vector<int> sequence; auto ordered = bindings;
    ordered.can_cast = [&](const auto &, const auto &) -> std::optional<bool> { sequence.push_back(static_cast<int>(sequence.size())); if(sequence.size()==2)throw std::runtime_error("upper failed"); return true; };
    int casts = 0; ordered.cast = [&](auto e, auto t) { ++casts; return bindings.cast(std::move(e),std::move(t)); };
    rejects([&] { WindowFrameTypeCoercion(ordered).apply(original); }, "upper failed");
    check(sequence.size() == 2 && casts == 1 && !dynamic_cast<const Cast *>(frame(original)->lower().get()), "source lower-before-upper failure leaves original immutable");
    auto narrowing = spec({order(compiler,d::LogicalType::INTEGER)}, bigint(-1), current());
    rejects([&] { WindowFrameTypeCoercion(bindings).apply(narrowing); }, "domain is not qualified");
    auto bad = compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto bad_spec = as<WindowSpecDefinition>(WindowFrameTypeCoercion(bindings).apply(spec({long_order},bad,current())));
    rejects([&] { compiler.evaluate_constant(frame(bad_spec)->lower()); }, "bad");
    E descriptor;
    { d::DuckDB old(nullptr); d::Connection c(old); cspark::CatalystExpressionCompiler binder(c, AttributeSeq({})); auto h = WindowFrameTypeCoercion(cspark::native_window_frame_type_coercion_bindings(c)); descriptor=frame(as<WindowSpecDefinition>(h.apply(spec({order(binder,d::LogicalType::BIGINT)},integer(-3),current()))))->lower(); }
    check(compiler.evaluate_constant(descriptor) == d::Value::BIGINT(-3), "Cast descriptor rebinds after originating instance destruction");
    Expression::Rule retained;
    { auto h=std::make_shared<WindowFrameTypeCoercion>(bindings); retained=WindowFrameCoercion(h,true).transform(); }
    check(retained(original).has_value(), "transform retains helper lifetime");
    d::CastFunctionSet::Get(*connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::BIGINT,d::BoundCastInfo(never_execute));
    rejects([&] { WindowFrameTypeCoercion(bindings).apply(original); }, "domain is not qualified");
}
} // namespace
int main() {
    try { source_gate_and_native_handoff(); qualification_failures_and_lifetime(); std::cout << "Window frame type coercion contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
