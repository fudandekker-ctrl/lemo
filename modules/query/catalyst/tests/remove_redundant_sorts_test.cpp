#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/remove_redundant_sorts.hpp"
#include "lemo/catalyst/optimizer/eliminate_sorts.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea: RemoveRedundantSorts.scala:29-62;
// EliminateSortsSuite:431-449 and Optimizer.scala:238-240.
namespace {
using namespace lemo::catalyst;
using LP = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class T> auto as(const LP &plan) {
    auto result = cast<const T>(plan); check(bool(result),"unexpected logical node"); return result;
}
struct Fixture {
    AttributePtr a = make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = make<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    AttributePtr c = make<AttributeReference>("c",duckdb::LogicalType::INTEGER);
    LP input = make<LocalRelation>(LogicalPlan::Attributes{a,b,c});
};
auto asc(Expression::Ptr e) { return make<SortOrder>(std::move(e),SortDirection::ascending()); }
auto sorted(const LP &child, SortOrder::Ordering orders, bool global) {
    return make<Sort>(std::move(orders),global,child);
}
void direct_rule() {
    Fixture f; auto rule=make<RemoveRedundantSorts>(PartitionExpressionOptions{13});
    auto a = asc(f.a), b = asc(f.b), c = asc(f.c);
    auto global = sorted(f.input,{a,b},true);
    auto redundant = sorted(global,{a},false);
    check(rule->apply(redundant) == global,"available prefix removes local but retains global sort");
    check(rule->apply(sorted(global,{},false)) == global,"empty required ordering removes local sort");
    auto top_global = sorted(global,{a},true);
    check(rule->apply(top_global) == top_global,"global sort is never discarded by outputOrdering satisfaction");
    auto equivalent = f.c->with_expr_id(f.a->expr_id())->with_qualifier({"qualified"});
    auto available = make<SortOrder>(f.b,SortDirection::ascending(),Expression::Children{f.a});
    auto same_order = sorted(f.input,{available},true);
    check(rule->apply(sorted(same_order,{asc(equivalent)},false)) == same_order,
        "satisfaction uses semantic identity and sameOrderExpressions, not names or primary child only");
    for (const auto &required : SortOrder::Ordering{
            make<SortOrder>(f.a,SortDirection::descending()),
            make<SortOrder>(f.a,SortDirection::ascending(),NullOrdering::nulls_last()),c}) {
        auto local = sorted(global,{required},false); auto result = as<Sort>(rule->apply(local));
        auto repartition = as<RepartitionByExpression>(result->child());
        check(result->order() == local->order() && !result->global() && repartition->child() == f.input,
            "unsatisfied local keeps own order and replaces direct global child");
        check(repartition->partition_expressions() == LogicalPlan::Expressions({a,b}) &&
            !repartition->opt_num_partitions() && !repartition->opt_advisory_partition_size() && repartition->num_partitions() == 13,
            "original order objects and query count retained with None for AQE coalescing");
        auto range = cast<const RangePartitioning>(repartition->partitioning());
        check(bool(range) && range->num_partitions() == 13 && repartition->output_ordering().empty(),
            "replacement retains range distribution without inventing row ordering");
        check(rule->apply(result) == result,"repeated direct rewrite is stable");
    }
    auto too_long = sorted(sorted(f.input,{a},true),{a,b},false);
    check(bool(cast<const RepartitionByExpression>(as<Sort>(rule->apply(too_long))->child())),
        "required ordering longer than available is unsatisfied");
    auto project = make<Project>(Project::ProjectList{f.a,f.b,f.c},global);
    auto across_project = sorted(project,{c},false);
    check(rule->apply(across_project) == across_project,"ordinary Project resets optimizeGlobalSort instead of forwarding it");
    auto filter = make<Filter>(make<IsNotNull>(f.a),global);
    auto across_filter = sorted(filter,{c},false);
    check(rule->apply(across_filter) == across_filter,"ordinary Filter resets optimizeGlobalSort");
    auto nested_global = sorted(sorted(f.input,{a},true),{b},true);
    auto changed = as<RepartitionByExpression>(as<Sort>(rule->apply(sorted(nested_global,{c},false)))->child());
    check(bool(cast<const Sort>(changed->child())),"global case resets flag for its own child");
    bool rejected = false;
    try { rule->apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected,"null native plan rejected");
}
// Source permits a custom defaultBatches fixture. It calls the actual factory;
// this is not a partial production default or an injected replacement rule list.
class SortingOptimizer final : public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<SortingOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    SortingOptimizer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
public:
    std::vector<Batch> default_batches() const override { return {eliminate_sorts_batch()}; }
};
class UnassembledOptimizer final : public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<UnassembledOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    UnassembledOptimizer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
public:
};
auto original_batch() {
    Fixture f; duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({f.a,f.b,f.c}));
    auto a = compiler.bind_order(asc(f.a)), b = compiler.bind_order(asc(f.b)), c = compiler.bind_order(asc(f.c));
    OptimizerServices::Arguments arguments;arguments.partition_expression_options.num_shuffle_partitions=17;
    auto services=make<OptimizerServices>(arguments);
    OptimizerSettings settings; settings.services = services;
    auto optimizer=make<SortingOptimizer>(settings);const auto batches=optimizer->default_batches();
    check(batches.size() == 1 && batches[0].name == "Eliminate Sorts" && batches[0].strategy.kind == Optimizer::Strategy::Kind::Once &&
        batches[0].rules.size() == 2 && dynamic_cast<const EliminateSorts *>(batches[0].rules[0].operator->()) &&
        dynamic_cast<const RemoveRedundantSorts *>(batches[0].rules[1].operator->()),"original factory installs the actual two rules in source Once order");
    for (int shape = 0; shape < 3; ++shape) {
        LP inner = f.input;
        if (shape == 1) inner = sorted(inner,{a},true);
        if (shape == 2) inner = sorted(inner,{a},false);
        auto global = sorted(inner,{b},true); auto original = sorted(global,{c},false);
        auto actual = as<Sort>(optimizer->execute(original)); auto repartition = as<RepartitionByExpression>(actual->child());
        check(repartition->child() == f.input && repartition->partition_expressions() == LogicalPlan::Expressions{b} &&
            !repartition->opt_num_partitions() && repartition->num_partitions() == 17,
            "SPARK-39835 source three cases combine elimination and range preservation");
        check(actual->order() == original->order() && actual->output()[0]->expr_id() == f.a->expr_id(),
            "original batch preserves outer order and output identity");
    }
    auto original = sorted(sorted(f.input,{a},true),{b},false);
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.RemoveRedundantSorts");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(make<SortingOptimizer>(settings)->execute(original)->fast_equals(*original),"optional rewrite excluded leaves valid original sort structure");
        });
    }
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.EliminateSorts");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(bool(cast<const RepartitionByExpression>(as<Sort>(make<SortingOptimizer>(settings)->execute(original))->child())),
                "remaining original rule executes when other optional optimization is excluded");
        });
    }
    bool rejected = false;
    try { make<UnassembledOptimizer>(settings)->default_batches(); }
    catch (const std::invalid_argument &error) {
        rejected = std::string(error.what()) == "EliminateOuterJoin requires native constant evaluation";
    }
    check(rejected,"one complete source batch does not open incomplete full default optimizer");
    return original;
}
}

TEST(RemoveRedundantSorts, DirectRule) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { direct_rule(); });
}

TEST(RemoveRedundantSorts, OriginalBatchAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){return original_batch();});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto sort=access.borrow(root);auto result=as<Sort>(make<RemoveRedundantSorts>(PartitionExpressionOptions{17})->apply(sort));check(!result->global() && as<RepartitionByExpression>(result->child())->num_partitions()==17 && result->order()==sort->order(),"Root retains original sort fields for actual redundant-sort consumer across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
