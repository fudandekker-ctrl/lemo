#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/resolve_aliases.hpp"
#include "lemo/catalyst/analysis/alias_resolution.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>

namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected contract rejection");
}
PlanningBorrow<const UnresolvedAlias> unresolved(Expression::Ptr expression) { return make<UnresolvedAlias>(std::move(expression)); }
class Hint final : public AggregateHint {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Hint>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Hint(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateHint(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateHint::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
class Calls final : public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<std::vector<int>>fields;};friend struct NodeFactory<Calls>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{std::vector<int>{}}};}
public:
    Calls(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void push_back(int value)const{fields_.get<0>().push_back(value);}
    void clear()const{fields_.get<0>().clear();}bool empty()const{return fields_.get<0>().empty();}
    const std::vector<int>&values()const{return fields_.get<0>();}
private:mutable PlanningFields<std::vector<int>>fields_;
};
// Control-flow contract fixtures, not native collation implementations.
class ProbeRule final : public Rule<LogicalPlan> {
public:using Function=PlanningClosure<Ptr(const Ptr &)>;
private:
    using FunctionStored=typename FieldCodec<Function>::Stored;
    struct GCArgs{std::string name;std::tuple<FunctionStored>fields;};friend struct NodeFactory<ProbeRule>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::string name,Function function){return {std::move(name),{FieldCodec<Function>::store(access,std::move(function))}};}
public:
    ProbeRule(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule<LogicalPlan>::Trace(v);fields_.Trace(v);}
    Ptr apply(const Ptr &plan)const override{auto access=CurrentAccess::get();return FieldRead<FunctionStored>::read(access,fields_.get<0>())(plan);}
private:PlanningFields<FunctionStored>fields_;
};
void run() {
    auto rule=make<ResolveAliases>(PlanningBorrow<const CollationRulesRunner>{},false);
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", d::LogicalType::VARCHAR);
    auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto one = make<Literal>(d::Value(1));
    auto text = make<Literal>(d::Value("x"));
    auto raw = unresolved(one);
    auto pivot = make<Pivot>(Pivot::NamedList{a}, b, LogicalPlan::Expressions{text, text}, LogicalPlan::Expressions{one}, leaf);
    check(!pivot->resolved() && pivot->metadata_output().empty(), "Pivot is an unresolved lowering node with no metadata output");
    auto output = pivot->output();
    check(output.size() == 3 && output[0] == a && output[1]->name() == "x" && output[2]->name() == "x", "single aggregate output is group columns then value names, including duplicates");
    check(output[1]->nullable() && output[1]->metadata().empty() && output[1]->data_type() == one->data_type(), "generated Pivot output retains source default root flags");
    check(output[1]->expr_id() != output[2]->expr_id() && output[1]->expr_id() != pivot->output()[1]->expr_id(), "source output getter creates fresh generated attributes on every call");
    const auto struct_type = d::LogicalType::STRUCT({{"nested", d::LogicalType::INTEGER}});
    const auto annotations = TypeAnnotations::struct_type(struct_type,
        {{"nested", d::LogicalType::INTEGER, false, MetadataBuilder().put("keep", true).build(), {}}});
    auto complex_aggregate = make<AttributeReference>("complex", struct_type, false, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
    auto complex_pivot = make<Pivot>(std::nullopt, b, LogicalPlan::Expressions{text}, LogicalPlan::Expressions{complex_aggregate}, leaf);
    check(same_type_annotations(complex_pivot->output()[0]->type_annotations(), annotations), "generated attribute preserves the native aggregate result's nested schema facts");
    auto multi = make<Pivot>(std::nullopt, b, LogicalPlan::Expressions{text, one}, LogicalPlan::Expressions{one, text}, leaf);
    output = multi->output();
    check(output.size() == 4 && output[0]->name() == "x_1" && output[1]->name() == "x_'x'" && output[2]->name() == "1_1", "multiple aggregate naming preserves value-major ordering and aggregate SQL");
    auto none = make<Pivot>(std::nullopt, b, LogicalPlan::Expressions{}, LogicalPlan::Expressions{}, leaf);
    auto empty = make<Pivot>(Pivot::NamedList{}, b, LogicalPlan::Expressions{}, LogicalPlan::Expressions{}, leaf);
    check(!none->fast_equals(*empty) && none->output().empty(), "None differs from empty group list and empty aggregate/value lists remain legal node shapes");
    check(pivot->clone()->fast_equals(*pivot) && pivot->clone()->hash_code() == pivot->hash_code(), "Pivot structural copy does not depend on fresh output identity");
    check(pivot->expressions().to_vector() == LogicalPlan::Expressions({a, b, text, text, one}), "expression traversal preserves product field order");
    rejects([&] { pivot->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr { return e == a ? one : e; }); });
    check(pivot->tree_pattern_bits().contains_pattern(TreePattern::PIVOT), "Pivot intrinsic pattern");
    for (const bool cbo : {false, true}) {
        StatisticsOptions options; options.cbo_enabled = cbo;
        const auto stats = pivot->clone()->stats(options);
        check(stats.row_count == (cbo ? std::optional<BigInt>(BigInt(1)) : std::nullopt) && stats.attribute_stats.size() == 0,
            "Pivot uses source default statistics: CBO positive row-count product, size-only unknown rows");
    }
    StatisticsOptions unknown_rows; unknown_rows.cbo_enabled = true; unknown_rows.testing = true;
    auto unknown_child = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto unknown_pivot = make<Pivot>(std::nullopt, b, LogicalPlan::Expressions{text}, LogicalPlan::Expressions{one}, unknown_child);
    check(!unknown_pivot->stats(unknown_rows).row_count, "CBO default preserves unknown child row-count");
    check(pivot->distinct_keys(DistinctKeyOptions{}).empty(), "Pivot uses source default distinct-key result");
    auto project = make<Project>(Project::ProjectList{raw}, leaf);
    auto resolved_project = cast<const Project>(rule->apply(project));
    check(resolved_project->resolved() && cast<const Alias>(resolved_project->project_list()[0])->child() == one, "Project resolves literal aliases");
    check(rule->apply(resolved_project) == resolved_project, "no unresolved pattern skips work");
    auto parent = make<Project>(Project::ProjectList{unresolved(text)}, project);
    check(rule->apply(parent)->resolved(), "bottom-up traversal resolves parent after child becomes ready in the same pass");
    auto unresolved_leaf = none; // Pivot is an actual unresolved child, unlike LocalRelation.
    auto waiting = make<Project>(Project::ProjectList{raw}, unresolved_leaf);
    check(rule->apply(waiting) == waiting, "unresolved child blocks node alias assignment");
    auto hint = make<Hint>();
    auto aggregate = make<Aggregate>(LogicalPlan::Expressions{raw}, Aggregate::AggregateList{raw}, leaf, hint);
    auto resolved_aggregate = cast<const Aggregate>(rule->apply(aggregate));
    check(resolved_aggregate->grouping_expressions()[0] == raw && !resolved_aggregate->hint(), "Aggregate preserves groups but source reconstruction resets the hint");
    check(!cast<const UnresolvedAlias>(resolved_aggregate->aggregate_expressions()[0]), "Aggregate only assigns output aliases");
    auto raw_pivot = make<Pivot>(Pivot::NamedList{raw}, b, LogicalPlan::Expressions{raw}, LogicalPlan::Expressions{raw}, leaf);
    auto resolved_pivot = cast<const Pivot>(rule->apply(raw_pivot));
    check(!cast<const UnresolvedAlias>(resolved_pivot->group_by_expressions()->at(0)) &&
        resolved_pivot->pivot_values()[0] == raw && resolved_pivot->aggregates()[0] == raw && !resolved_pivot->resolved(), "Pivot only assigns group names; no pivot lowering or value/aggregate assignment");
    check(rule->apply(make<Pivot>(std::nullopt, b, LogicalPlan::Expressions{raw}, LogicalPlan::Expressions{one}, leaf))->fast_equals(
        *make<Pivot>(std::nullopt, b, LogicalPlan::Expressions{raw}, LogicalPlan::Expressions{one}, leaf)), "missing group list is not inferred by ResolveAliases");
    auto unpivot = make<Unpivot>(Unpivot::NamedList{raw}, Unpivot::Values{{raw, a}, {raw}}, Unpivot::Aliases{std::string("x"), {}}, "name", std::vector<std::string>{"v"}, leaf);
    auto resolved_unpivot = cast<const Unpivot>(rule->apply(unpivot));
    check(resolved_unpivot->aliases() == unpivot->aliases() && resolved_unpivot->value_column_names() == unpivot->value_column_names() &&
        resolved_unpivot->values()->at(0).size() == 2 && resolved_unpivot->values()->at(1).size() == 1 &&
        !cast<const UnresolvedAlias>(resolved_unpivot->ids()->at(0)) &&
        !cast<const UnresolvedAlias>(resolved_unpivot->values()->at(1)[0]), "Unpivot optional nested layout and unrelated fields survive assignment");
    auto metrics = make<CollectMetrics>("metrics", CollectMetrics::Metrics{raw}, leaf, 17);
    auto resolved_metrics = cast<const CollectMetrics>(rule->apply(metrics));
    check(resolved_metrics->name() == "metrics" && resolved_metrics->dataframe_id() == 17 &&
        !cast<const UnresolvedAlias>(resolved_metrics->metrics()[0]), "CollectMetrics retains copied fields");
    auto analyzed = make<Project>(Project::ProjectList{raw}, leaf);
    analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "analyzed operator skipped");
    auto calls=make<Calls>();
    auto after_default=make<Project>(Project::ProjectList{a},leaf);
    using DefaultCaptures=std::tuple<PlanningBorrow<const Calls>,PlanningBorrow<const Project>>;
    auto defaults=make<ProbeRule>("default",closure<ProbeRule::Function>(DefaultCaptures{calls,after_default},[](PlanningOwnerAccess &,const DefaultCaptures &captures,const LogicalPlan::Ptr &)->LogicalPlan::Ptr{std::get<0>(captures)->push_back(1);return std::get<1>(captures);}));
    using CastCaptures=std::tuple<PlanningBorrow<const Calls>,PlanningBorrow<const Project>,PlanningBorrow<const Literal>,PlanningBorrow<const LocalRelation>>;
    auto casts=make<ProbeRule>("casts",closure<ProbeRule::Function>(CastCaptures{calls,after_default,text,leaf},[](PlanningOwnerAccess &,const CastCaptures &captures,const LogicalPlan::Ptr &p)->LogicalPlan::Ptr{
        check(p==std::get<1>(captures),"second collation rule consumes first rule output");
        std::get<0>(captures)->push_back(2);
        return make<Project>(Project::ProjectList{unresolved(std::get<2>(captures))},std::get<3>(captures));
    }));
    auto runner = make<CollationRulesRunner>(defaults, casts);
    auto with_collation=make<ResolveAliases>(runner);
    auto after_collation = cast<const Project>(with_collation->apply(leaf));
    check(calls->values() == std::vector<int>({1, 2}) && after_collation->output()[0]->name() == "x", "default true prepass runs in fixed order before alias pattern pruning and assignment");
    calls->clear();
    auto disabled=make<ResolveAliases>(runner,false);
    check(disabled->apply(leaf) == leaf && calls->empty(), "explicit disabled option skips both backend rules");
    rejects([&] { make<ResolveAliases>(PlanningBorrow<const CollationRulesRunner>{}); });
    rejects([&] { make<CollationRulesRunner>(defaults,PlanningBorrow<const Rule<LogicalPlan>>{}); });
    auto failure = make<ProbeRule>("fail",closure<ProbeRule::Function>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const LogicalPlan::Ptr &)->LogicalPlan::Ptr{throw std::runtime_error("native collation failed");}));
    auto failing = make<CollationRulesRunner>(defaults, failure);
    rejects([&] { make<ResolveAliases>(failing)->apply(project); });
    auto null_rule = make<ProbeRule>("null",closure<ProbeRule::Function>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const LogicalPlan::Ptr &)->LogicalPlan::Ptr{return {};}));
    rejects([&] { make<CollationRulesRunner>(defaults,null_rule)->apply(project); });
}
}

static int run_contract() {
    try { lemo::execution::PlanningHeapHost heap;heap.invoke([&](PlanningOwnerAccess &){run();}); std::cout << "ResolveAliases and Pivot contracts passed\n"; return 0; }
    catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveAliases, AliasAndPivotBinding) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
