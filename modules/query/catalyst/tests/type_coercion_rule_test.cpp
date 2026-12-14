#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/type_coercion_rule.hpp"
#include "lemo/catalyst/analysis/collation_type_casts.hpp"
#include "lemo/catalyst/analysis/resolve_aliases.hpp"
#include "lemo/catalyst/analysis/alias_resolution.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <atomic>
#include <iostream>

namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected coercion contract rejection");
}
// Distinct fixtures need distinct rule identities: a shared tree may retain
// ineffective bits from earlier assertions. These names allocate registry IDs
// only; fixtures do not implement the corresponding upstream type rules.
size_t fixture_name_index = 0;
std::string fixture_name() {
    static const std::vector<std::string> names{
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CaseWhenCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ConcatCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$Division",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$EltCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$FunctionArgumentConversion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IfCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ImplicitTypeCasts",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$InConversion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IntegralDivision",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$MapZipWithCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StackCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StringLiteralCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$WindowFrameCoercion",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercion$PromoteStrings",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercion$BooleanEquality",
        "org.apache.spark.sql.catalyst.analysis.TypeCoercion$DateTimeOperations",
        "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$DateTimeOperations",
        "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$GetDateFieldOperations",
        "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$PromoteStringLiterals",
        "org.apache.spark.sql.catalyst.analysis.DecimalPrecision"};
    return names.at(fixture_name_index++);
}
// Fixed structural substitutions only. No C++ cast/type-promotion kernel.
class TransformRule final : public TypeCoercionRule {
public:using Body=PlanningClosure<std::optional<Expression::Ptr>(const Expression::Ptr &)>;
private:
    using Stored=typename FieldCodec<Body>::Stored;
    struct GCArgs {std::string name;std::tuple<Stored,size_t,size_t,bool> fields;};friend struct NodeFactory<TransformRule>;
    static GCArgs prepare(PlanningOwnerAccess &access,Body function,std::string name=fixture_name(),bool track_finalization=false) {return {std::move(name),{FieldCodec<Body>::store(access,function),0,0,track_finalization}};}
public:
    TransformRule(PlanningOwnerAccess &access,GCArgs &&args) noexcept : TypeCoercionRule(access,std::move(args.name),true),fields_(std::move(args.fields)) {}
    ~TransformRule() noexcept override {if(fields_.get<3>())++finalized;}
    inline static std::atomic<size_t> finalized{0};
    void Trace(cppgc::Visitor *v) const override {TypeCoercionRule::Trace(v);fields_.Trace(v);}
    Expression::Rule transform() const override {
        ++fields_.get<1>();auto access=CurrentAccess::get();auto function=FieldRead<Stored>::read(access,fields_.get<0>());
        if(!function)return {};
        return [function](const Expression::Ptr &e){return function(e);};
    }
    Ptr apply(const Ptr &plan) const override {++fields_.get<2>();return TypeCoercionRule::apply(plan);}
    size_t transform_reads() const {return fields_.get<1>();}
    size_t plan_calls() const {return fields_.get<2>();}
private:mutable PlanningFields<Stored,size_t,size_t,bool> fields_;
};
using Body=TransformRule::Body;
Body replacement(Expression::Ptr before,Expression::Ptr after) {
    using Captures=std::pair<Expression::Ptr,Expression::Ptr>;
    return closure<Body>(Captures{before,after},[](PlanningOwnerAccess &,const Captures &c,const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        return e==c.first?std::optional<Expression::Ptr>(c.second):std::nullopt;
    });
}
auto replacing(Expression::Ptr before,Expression::Ptr after) {return make<TransformRule>(replacement(before,after));}
Body noop() {return closure<Body>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &)->std::optional<Expression::Ptr>{return {};});}
class Probe final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<size_t,std::vector<int>,std::vector<cppgc::Member<const Expression>>> fields;};friend struct NodeFactory<Probe>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {{0,{},{}}};}
public:
    Probe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void count() const {++fields_.get<0>();}size_t calls() const {return fields_.get<0>();}
    void event(int value) const {fields_.get<1>().push_back(value);}std::vector<int> order() const {return fields_.get<1>();}
    void input(Expression::Ptr value) const {auto access=CurrentAccess::get();fields_.get<2>().push_back(access.member(value));}
    auto inputs() const {auto access=CurrentAccess::get();return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access,fields_.get<2>());}
private:mutable PlanningFields<size_t,std::vector<int>,std::vector<cppgc::Member<const Expression>>> fields_;
};
using ProbePtr=PlanningBorrow<const Probe>;
using Rules=CombinedTypeCoercionRule::Rules;
void run() {
    // Each invocation owns fresh trees; keep fixture identities distinct within
    // this invocation without exhausting the finite registry on test repeats.
    fixture_name_index = 0;
    auto leaf = make<OneRowRelation>();
    auto one = make<Literal>(d::Value(1));
    auto wide = make<Literal>(d::Value::BIGINT(1));
    auto named = make<Alias>(one, "v");
    auto old = named->to_attribute();
    auto child = make<Project>(Project::ProjectList{named}, leaf);
    auto filter = make<Filter>(make<IsNotNull>(old), child);
    auto root = make<Project>(Project::ProjectList{old}, filter);
    const TreeNodeTag<std::string> tag{"coercion-test"}; root->set_tag_value(tag, std::string("keep"));
    auto rule = replacing(one, wide);
    auto result = cast<const Project>(rule->apply(root));
    check(result->output()[0]->data_type() == d::LogicalType::BIGINT && result->output()[0]->expr_id() == old->expr_id(), "type changes propagate through multiple parents with stable ExprId");
    auto rewritten_filter = cast<const Filter>(result->child());
    check(rewritten_filter->condition()->children()[0]->data_type() == d::LogicalType::BIGINT && result->missing_input().empty(), "parent expression references updated before local coercion");
    check(result->get_tag_value(tag) == "keep" && rule->transform_reads() == 1, "before/after traversal preserves tags and captures transform once");
    auto null_literal = make<Literal>(d::Value(d::LogicalType::INTEGER));
    auto nullable_root = make<Project>(Project::ProjectList{old}, child);
    auto nullable_result = replacing(one, null_literal)->apply(nullable_root);
    check(nullable_result->output()[0]->nullable() && nullable_result->output()[0]->data_type() == d::LogicalType::INTEGER, "nullability changes alone propagate");
    auto unchanged = make<TransformRule>(noop());
    auto stale = old->with_data_type(d::LogicalType::BIGINT);
    auto stale_root = make<Project>(Project::ProjectList{stale}, child);
    check(unchanged->apply(stale_root) == stale_root && stale_root->output()[0] == stale, "unchanged child does not trigger unsolicited type repair");
    auto renamed = make<Alias>(one, "renamed", named->expr_id(), std::vector<std::string>{}, MetadataBuilder().put("root", true).build());
    auto rename_root = make<Project>(Project::ProjectList{old}, child);
    auto rename_result = cast<const Project>(replacing(named, renamed)->apply(rename_root));
    check(rename_result->project_list()[0] == old && rename_result->child()->output()[0]->name() == "renamed", "name and root metadata alone do not trigger type propagation");
    auto struct_type = d::LogicalType::STRUCT({{"n", d::LogicalType::INTEGER}});
    auto before_facts = TypeAnnotations::struct_type(struct_type, {{"n", d::LogicalType::INTEGER, true, {}, {}}});
    auto after_facts = TypeAnnotations::struct_type(struct_type, {{"n", d::LogicalType::INTEGER, false, MetadataBuilder().put("nested", true).build(), {}}});
    auto object = make<AttributeReference>("s", struct_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, before_facts);
    auto object_leaf = make<LocalRelation>(LogicalPlan::Attributes{object});
    auto object_alias = make<Alias>(object, "obj");
    auto object_child = make<Project>(Project::ProjectList{object_alias}, object_leaf);
    auto object_root = make<Project>(Project::ProjectList{object_alias->to_attribute()}, object_child);
    auto replacement_object = object->with_type_annotations(after_facts);
    auto replacement_alias = make<Alias>(replacement_object, object_alias->name(), object_alias->expr_id());
    auto object_result = replacing(object_alias, replacement_alias)->apply(object_root);
    check(same_type_annotations(object_result->output()[0]->type_annotations(), after_facts), "nested schema facts participate in full type comparison");
    auto foreign_id = old->expr_id(); foreign_id.process_id[0] ^= 1;
    auto foreign = make<AttributeReference>("foreign", d::LogicalType::INTEGER, false, Metadata{}, foreign_id);
    auto foreign_root = make<Project>(Project::ProjectList{foreign}, child);
    auto foreign_result = cast<const Project>(replacing(one, wide)->apply(foreign_root));
    check(foreign_result->project_list()[0] == foreign, "numeric ExprId collision across UUIDs does not propagate");
    auto unknown = UnresolvedAttribute::quoted("unknown");
    auto mixed_root = make<Project>(Project::ProjectList{old, unknown}, child);
    auto mixed_result = cast<const Project>(replacing(one, wide)->apply(mixed_root));
    check(mixed_result->project_list()[1] == unknown && mixed_result->project_list()[0]->data_type() == d::LogicalType::BIGINT, "unresolved references ignored without reading their unavailable types");
    auto blocked_child = make<Project>(Project::ProjectList{unknown}, leaf);
    auto blocked_root = make<Project>(Project::ProjectList{make<Alias>(one, "blocked")}, blocked_child);
    check(replacing(one, wide)->apply(blocked_root) == blocked_root, "unresolved plan children block current operator transforms");
    auto analyzed = make<Project>(Project::ProjectList{make<Alias>(one, "done")}, leaf);
    analyzed->set_analyzed();
    check(replacing(one, wide)->apply(analyzed) == analyzed, "analyzed subtree skipped");
    auto subquery = make<ScalarSubquery>(child);
    auto subquery_root = make<Project>(Project::ProjectList{make<Alias>(subquery, "sq")}, leaf);
    auto subquery_result = replacing(one, wide)->apply(subquery_root);
    check(subquery_result == subquery_root && subquery->plan() == child, "ordinary coercion traversal does not enter subquery LP");
    auto calls=make<Probe>();
    auto no_change=make<TransformRule>(closure<Body>(calls,[](PlanningOwnerAccess &,const ProbePtr &p,const Expression::Ptr &)->std::optional<Expression::Ptr>{p->count();return {};}));
    auto stable=make<Project>(Project::ProjectList{make<Alias>(one,"stable")},leaf);
    no_change->apply(stable);const auto first_calls=calls->calls();no_change->apply(stable);
    check(first_calls>0 && calls->calls()==first_calls,"known RuleId retains ineffective subtree pruning");
    auto two=make<Literal>(d::Value(2));auto three=make<Literal>(d::Value(3));auto order=make<Probe>();
    using Captures=std::tuple<ProbePtr,Expression::Ptr,Expression::Ptr>;
    auto first=make<TransformRule>(closure<Body>(Captures{order,one,two},[](PlanningOwnerAccess &,const Captures &c,const Expression::Ptr &e)->std::optional<Expression::Ptr>{std::get<0>(c)->event(1);return e==std::get<1>(c)?std::optional<Expression::Ptr>(std::get<2>(c)):std::nullopt;}));
    auto second=make<TransformRule>(closure<Body>(Captures{order,two,three},[](PlanningOwnerAccess &,const Captures &c,const Expression::Ptr &e)->std::optional<Expression::Ptr>{std::get<0>(c)->event(2);return e==std::get<1>(c)?std::optional<Expression::Ptr>(std::get<2>(c)):std::nullopt;}),"org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ImplicitTypeCasts");
    auto combined=make<CombinedTypeCoercionRule>(Rules{first,second});
    auto combined_input = make<Project>(Project::ProjectList{make<Alias>(one, "combined")}, leaf);
    auto combined_result = cast<const Project>(combined->apply(combined_input));
    check(cast<const Alias>(combined_result->project_list()[0])->child() == three, "combined transforms see preceding result within one expression visit");
    check(first->plan_calls() == 0 && second->plan_calls() == 0 && first->transform_reads() == 1 && second->transform_reads() == 1, "combined captures transforms once instead of invoking each plan rule");
    const auto ordered_events=order->order();
    for (size_t i = 0; i < ordered_events.size(); i += 2) check(ordered_events.at(i) == 1 && ordered_events.at(i + 1) == 2, "per-expression transform order");
    check(!make<CombinedTypeCoercionRule>(Rules{})->transform()(one), "empty train returns undefined transform");
    auto clone_rule = make<TransformRule>(closure<Body>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &e)->std::optional<Expression::Ptr>{return e->clone();}));
    auto cloned = make<CombinedTypeCoercionRule>(Rules{clone_rule})->transform()(one);
    check(cloned && *cloned != one && (*cloned)->fast_equals(*one), "combined unlift uses reference identity, not structural equality");
    // The returned std::function stays in this invocation. A separate rooted
    // train below checks traced rule reachability after the outer frame exits.
    Expression::Rule retained;
    {auto owned=replacing(one,two);retained=make<CombinedTypeCoercionRule>(Rules{owned})->transform();}
    check(retained(one).value()==two,"temporary train callable keeps exact substitution identity in its live frame");
    retained={};
    auto null_transform = make<TransformRule>(closure<Body>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &)->std::optional<Expression::Ptr>{return Expression::Ptr{};}));
    rejects([&] { make<CombinedTypeCoercionRule>(Rules{null_transform})->transform()(one); });
    {
        AnalysisHelperContext::TestingScope testing(true);
        auto guarded_input = make<Project>(Project::ProjectList{make<Alias>(one, "guarded")}, leaf);
        auto guarded_rule = replacing(one, wide);
        auto guarded = AnalysisHelperContext::mark_in_analyzer([&] { return guarded_rule->apply(guarded_input); });
        check(guarded->output()[0]->data_type() == d::LogicalType::BIGINT, "source before/after traversal remains legal in Analyzer transform guard");
    }
    auto native_inputs=make<Probe>();
    auto casts=make<CollationTypeCasts>(closure<CollationTypeCasts::NativeCoercion>(native_inputs,[](PlanningOwnerAccess &,const ProbePtr &p,const Expression::Ptr &e){p->input(e);return e;}));
    auto unready = make<IsNotNull>(unknown);
    auto gate_plan = make<Project>(Project::ProjectList{make<Alias>(unready, "gate")}, leaf);
    casts->apply(gate_plan);
    const auto observed_inputs=native_inputs->inputs();
    check(std::find(observed_inputs.begin(), observed_inputs.end(), unready) == observed_inputs.end() &&
        std::find(observed_inputs.begin(), observed_inputs.end(), unknown) != observed_inputs.end(), "collation gate checks childrenResolved rather than expression resolved");
    rejects([&] { make<CollationTypeCasts>(CollationTypeCasts::NativeCoercion{}); });
    rejects([&] { make<CollationTypeCasts>(closure<CollationTypeCasts::NativeCoercion>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &)->Expression::Ptr{return {};}))->apply(child); });
    rejects([&] { make<CombinedTypeCoercionRule>(Rules{nullptr}); });
    rejects([&] { make<TransformRule>(Body{})->apply(child); });
    auto text = make<Literal>(d::Value("native-name"));
    auto prepass_default = make<TransformRule>(noop());
    auto prepass_casts = make<CollationTypeCasts>(closure<CollationTypeCasts::NativeCoercion>(std::pair<Expression::Ptr,Expression::Ptr>{one,text},[](PlanningOwnerAccess &,const std::pair<Expression::Ptr,Expression::Ptr> &c,const Expression::Ptr &e)->Expression::Ptr{return e==c.first?c.second:e;}));
    auto runner = make<CollationRulesRunner>(prepass_default, prepass_casts);
    auto alias_input = make<Project>(Project::ProjectList{make<UnresolvedAlias>(one)}, leaf);
    auto alias_result = make<ResolveAliases>(runner)->apply(alias_input);
    check(alias_result->output()[0]->name() == "native-name", "concrete CollationTypeCasts prepass runs before actual alias naming");
}
void retained_owner_lifecycle(lemo::execution::PlanningHeapHost &heap) {
    const auto baseline=TransformRule::finalized.load();
    auto one=heap.export_root([](PlanningOwnerAccess &){return make<Literal>(d::Value(1));});
    auto two=heap.export_root([](PlanningOwnerAccess &){return make<Literal>(d::Value(2));});
    auto train=heap.export_root([&](PlanningOwnerAccess &access) {
        auto owned=make<TransformRule>(replacement(access.borrow(one),access.borrow(two)),"org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StringLiteralCoercion",true);
        return make<CombinedTypeCoercionRule>(Rules{owned});
    });
    heap.collect();
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto retained=access.borrow(train)->transform();
        check(TransformRule::finalized.load()==baseline && retained(access.borrow(one)).value()==access.borrow(two),"explicit Root train retains its traced rules across outer frame exit and collection");
    });
    train.reset();heap.collect();
    check(TransformRule::finalized.load()==baseline+1,"dropping the final train Root permits rule collection after outer frame exit");
}
}

TEST(CatalystTypeCoercionRule, SourceTypeCoercion) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { run(); });
}

TEST(CatalystTypeCoercionRule, RetainedOwnerLifecycle) {
    lemo::execution::PlanningHeapHost heap;
    retained_owner_lifecycle(heap);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
