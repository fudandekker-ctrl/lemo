#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/window_frame_type_coercion.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using CanCast=WindowFrameTypeCoercionBindings::CanCast;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
template<class T, class U> auto as(const PlanningBorrow<U> &p) { auto result = planning_cast<const T>(p); check(bool(result), "unexpected window coercion shape"); return result; }
E integer(int n) { return planning_node<Literal>(d::Value::INTEGER(n)); }
E bigint(int64_t n) { return planning_node<Literal>(d::Value::BIGINT(n)); }
auto current() { return planning_node<CurrentRow>(); }
auto order(lemo::CatalystExpressionCompiler &compiler, d::LogicalType type) {
    return compiler.bind_order(planning_node<SortOrder>(planning_node<AttributeReference>("o", type), SortDirection::ascending()));
}
auto spec(SortOrder::Ordering orders, E lower, E upper, Expression::Children partitions = {}, FrameType type = RangeFrame) {
    return planning_node<WindowSpecDefinition>(std::move(partitions), std::move(orders), planning_node<SpecifiedWindowFrame>(type, std::move(lower), std::move(upper)));
}
auto frame(const PlanningBorrow<const WindowSpecDefinition> &s) { return as<SpecifiedWindowFrame>(s->frame_specification()); }
P project(E e) { return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e), "w")}, planning_node<OneRowRelation>()); }
E value(const P &p) { return as<Alias>(as<Project>(p)->project_list()[0])->child(); }
class Batch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const WindowFrameCoercion>> fields;};friend struct lemo::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const WindowFrameCoercion> rule){return {{access.member(rule)}};}
public:Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:std::string name()const override{return "WindowFrameCoercionSourceBatch";}
    std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3,true,"windowFrameCoercionTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const WindowFrameCoercion>> fields_;
};
class Observations final:public lemo::execution::PlanningHeapObject{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Observations>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Observations(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}mutable int checks=0,casts=0;mutable std::vector<int> sequence;
};
void source_gate_and_native_handoff() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get(); lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = lemo::native_window_frame_type_coercion_bindings(access,owner); auto helper = planning_node<WindowFrameTypeCoercion>(bindings);
    auto rule = planning_node<WindowFrameCoercion>(helper, true); auto long_order = order(compiler, d::LogicalType::BIGINT);
    auto unresolved = planning_node<UnresolvedAttribute>(std::vector<std::string>{"p"});
    auto original = spec({long_order}, integer(3), bigint(2147483648LL), {unresolved});
    const TreeNodeTag<int> tag{"window_frame_coercion"}; original->set_tag_value(tag, 6);
    auto input = project(original); auto batch=planning_node<Batch>(rule); auto output = batch->execute(input); auto changed = as<WindowSpecDefinition>(value(output));
    check(changed->partition_spec()[0] == unresolved && changed->order_spec()[0] == long_order && !changed->children_resolved(), "source rule coerces with unresolved PARTITION BY and retains order/partition");
    check(as<Cast>(frame(changed)->lower())->child() == frame(original)->lower() && frame(changed)->upper() == frame(original)->upper(), "only mismatched boundary receives Cast");
    check(changed->get_tag_value(tag) == 6 && as<Alias>(as<Project>(output)->project_list()[0])->expr_id() == as<Alias>(as<Project>(input)->project_list()[0])->expr_id() && value(input) == original, "tags, external identity and original tree preserved");
    check(compiler.evaluate_constant(frame(changed)->lower()) == d::Value::BIGINT(3), "bound boundary Cast executes in DuckDB");
    check(batch->execute(output)->fast_equals(*output), "source three-iteration FixedPoint converges");
    auto date = spec({order(compiler, d::LogicalType::DATE)}, planning_node<Literal>(d::Value::DOUBLE(10)), bigint(2147483648LL), {unresolved});
    check(helper->apply(date) == date, "source DATE exemption before cast qualification");
    auto special = spec({long_order}, current(), planning_node<UnboundedFollowing>(), {unresolved});
    check(helper->apply(special) == special, "source special boundaries remain unevaluated and unchanged");
    auto zoned = spec({order(compiler, d::LogicalType::TIMESTAMP_TZ)}, integer(1), current());
    check(planning_node<WindowFrameTypeCoercion>()->apply(zoned) == zoned, "source instant TimestampType exemption maps to native TIMESTAMP_TZ");
    auto raw_order = planning_node<SortOrder>(bigint(1), SortDirection::ascending());
    auto waiting = project(spec({raw_order}, integer(-1), bigint(2)));
    check(rule->apply(waiting)->fast_equals(*waiting), "unprepared SortOrder waits even when its child is resolved");
    auto unresolved_order = planning_node<SortOrder>(unresolved, SortDirection::ascending());
    auto waiting_name = project(spec({unresolved_order}, integer(-1), bigint(2)));
    check(rule->apply(waiting_name)->fast_equals(*waiting_name), "unresolved order waits before any type reads");
    auto rows = spec({long_order}, integer(1), current(), {}, RowFrame); auto no_order = spec({}, integer(1), current()); auto multiple = spec({long_order,long_order}, integer(1), current());
    auto unspecified = planning_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{long_order}, planning_node<UnspecifiedFrame>());
    for (E e : {E(rows),E(no_order),E(multiple),E(unspecified)}) check(helper->apply(e) == e, "ROWS, no/multiple order and unspecified frames not handled by type rule");
    auto analyzed = project(original); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<WindowFrameCoercion>(helper)});
    check(value(combined->apply(input))->fast_equals(*changed), "production Combined consumes source transform without test-only RuleId");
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
    auto interval = planning_node<Literal>(d::Value::INTERVAL(0, 1, 0)); auto timestamp = spec({timestamp_order}, interval, current());
    auto observations=planning_node<Observations>();auto &checks=observations->checks;auto counted = bindings; counted.can_cast = CanCast::make(access,std::make_tuple(bindings.can_cast,observations),[](PlanningOwnerAccess &,const std::tuple<CanCast,PlanningBorrow<const Observations>> &c,const AnnotatedType &a,const AnnotatedType &b)->std::optional<bool>{++std::get<1>(c)->checks;return std::get<0>(c)(a,b);});
    check(planning_node<WindowFrameTypeCoercion>(counted)->apply(timestamp) == timestamp && checks == 1 && bindings.can_cast({d::LogicalType::INTERVAL},{d::LogicalType::TIMESTAMP}) == std::optional<bool>(false), "NTZ is not exempt: native unavailable cast returns false");
    check(compiler.bind_window_spec(timestamp)->resolved(), "unavailable interval-to-timestamp Cast does not reject valid native timestamp plus interval RANGE");
}
bool never_execute(d::Vector &, d::Vector &, d::idx_t, d::CastParameters &) { throw std::runtime_error("custom cast must not execute"); }
void qualification_failures_and_lifetime() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get(); lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = lemo::native_window_frame_type_coercion_bindings(access,owner); auto long_order = order(compiler, d::LogicalType::BIGINT);
    auto original = spec({long_order}, integer(-1), integer(2));
    rejects([&] { planning_node<WindowFrameTypeCoercion>()->apply(original); }, "qualification unavailable");
    auto denied = bindings; denied.can_cast = CanCast::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AnnotatedType &,const AnnotatedType &)->std::optional<bool>{return false;});
    check(planning_node<WindowFrameTypeCoercion>(denied)->apply(original) == original, "known denied cast preserves boundary");
    auto unknown = bindings; unknown.can_cast = CanCast::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AnnotatedType &,const AnnotatedType &)->std::optional<bool>{return {};});
    rejects([&] { planning_node<WindowFrameTypeCoercion>(unknown)->apply(original); }, "domain is not qualified");
    auto failure = bindings; failure.can_cast = CanCast::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AnnotatedType &,const AnnotatedType &)->std::optional<bool>{throw std::runtime_error("qualification failed");});
    rejects([&] { planning_node<WindowFrameTypeCoercion>(failure)->apply(original); }, "qualification failed");
    auto observations=planning_node<Observations>();auto &sequence=observations->sequence;auto ordered = bindings;
    ordered.can_cast = CanCast::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const Observations> &c,const AnnotatedType &,const AnnotatedType &)->std::optional<bool>{c->sequence.push_back(static_cast<int>(c->sequence.size()));if(c->sequence.size()==2)throw std::runtime_error("upper failed");return true;});
    auto &casts=observations->casts; ordered.cast = CastSupport::CastFactory::make(access,std::make_tuple(bindings.cast,observations),[](PlanningOwnerAccess &,const std::tuple<CastSupport::CastFactory,PlanningBorrow<const Observations>> &c,E e,d::LogicalType t)->PlanningBorrow<const Cast>{++std::get<1>(c)->casts;return std::get<0>(c)(std::move(e),std::move(t));});
    rejects([&] { planning_node<WindowFrameTypeCoercion>(ordered)->apply(original); }, "upper failed");
    check(sequence.size() == 2 && casts == 1 && !planning_cast<const Cast>(frame(original)->lower()), "source lower-before-upper failure leaves original immutable");
    auto fractional = planning_node<SpecifiedWindowFrame>(RangeFrame,
        planning_node<Literal>(d::Value::DOUBLE(-1.5)),bigint(2))->with_native_range_semantics();
    auto native_spec = planning_node<WindowSpecDefinition>(Expression::Children{},
        SortOrder::Ordering{order(compiler,d::LogicalType::INTEGER)},fractional);
    check(planning_node<WindowFrameTypeCoercion>()->apply(native_spec)==native_spec &&
        planning_node<WindowFrameTypeCoercion>(bindings)->apply(native_spec)==native_spec,
        "native RANGE offsets retain their actual types and fraction instead of acquiring Spark's ORDER cast");
    const auto qualified_native = compiler.bind_window_spec(native_spec);
    check(qualified_native->resolved() && qualified_native->binding_matches_input() &&
        planning_cast<const SpecifiedWindowFrame>(qualified_native->frame_specification())->lower()->data_type()==d::LogicalType::DOUBLE,
        "the native arithmetic binder consumes fractional offsets against an INTEGER order without narrowing");
    auto narrowing = spec({order(compiler,d::LogicalType::INTEGER)}, bigint(-1), current());
    rejects([&] { planning_node<WindowFrameTypeCoercion>(bindings)->apply(narrowing); }, "domain is not qualified");
    auto bad = compiler.bind_cast(planning_node<Cast>(planning_node<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto bad_spec = as<WindowSpecDefinition>(planning_node<WindowFrameTypeCoercion>(bindings)->apply(spec({long_order},bad,current())));
    rejects([&] { compiler.evaluate_constant(frame(bad_spec)->lower()); }, "bad");
    Expression::Rule retained;
    { auto h=planning_node<WindowFrameTypeCoercion>(bindings); retained=planning_node<WindowFrameCoercion>(h,true)->transform(); }
    check(retained(original).has_value(), "transform retains helper lifetime");
    d::CastFunctionSet::Get(*connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::BIGINT,d::BoundCastInfo(never_execute));
    rejects([&] { planning_node<WindowFrameTypeCoercion>(bindings)->apply(original); }, "domain is not qualified");
}
void producer_lifetime(){
    lemo::execution::PlanningHeapHost host;lemo::execution::PlanningRoot<const Expression> descriptor;std::weak_ptr<d::Connection> producer;
    {d::DuckDB old(nullptr);host.invoke([&](PlanningOwnerAccess &access){auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(old));producer=owner.get();lemo::CatalystExpressionCompiler binder(*owner.get(),AttributeSeq({}));auto helper=planning_node<WindowFrameTypeCoercion>(lemo::native_window_frame_type_coercion_bindings(access,owner));descriptor=access.export_root(frame(as<WindowSpecDefinition>(helper->apply(spec({order(binder,d::LogicalType::BIGINT)},integer(-3),current()))))->lower());});host.collect();check(producer.expired(),"Window boundary descriptor releases producer Connection after owner-frame collection");}
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB database(nullptr);d::Connection connection(database);lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));check(compiler.evaluate_constant(access.borrow(descriptor))==d::Value::BIGINT(-3),"Cast descriptor rebinds after originating instance destruction");});descriptor.reset();host.collect();host.close();
}
} // namespace
int main() {
    try { lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{source_gate_and_native_handoff(); qualification_failures_and_lifetime();});producer_lifetime(); std::cout << "Window frame type coercion contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
