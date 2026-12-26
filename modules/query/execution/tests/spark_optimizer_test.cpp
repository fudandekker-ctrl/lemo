#include "../../../../tests/experimental_methods_access.hpp"
#include "gtest_runner.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/optimizer/optimizer_assembly_trace.hpp"
#include "lemo/catalyst/optimizer/check_cartesian_products.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <atomic>
#include <iostream>
#include <future>
#include "managed_physical_fixture.hpp"
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace s = lemo::sql;
using lemo::test::physical::make;
using lemo::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const c::UnsupportedOptimizerPath &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("missing required rejection: ") + text);
}
class Strategy final : public e::SparkStrategy {
    struct GCArgs {};
    friend struct c::NodeFactory<Strategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Strategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkStrategy(access) {}
    Candidates apply(const c::LogicalPlan::Ptr &) const override { return {}; }
};
class Host final : public e::SparkOptimizer {
public:
    enum class Selection { Full, User, Pushdown, Cleanup };
private:
    struct GCArgs { GCBase base; std::tuple<Selection> fields; };
    friend struct c::NodeFactory<Host>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, s::ExperimentalMethods::Ptr methods,
        c::OptimizerSettings settings = {}, Selection selection = Selection::Full) {
        return {prepare_optimizer(access, {}, {}, methods, std::move(settings)), {selection}};
    }
public:
    Host(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkOptimizer(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { SparkOptimizer::Trace(visitor); fields_.Trace(visitor); }
    std::vector<Batch> default_batches() const override {
        if (fields_.get<0>() == Selection::User) return {user_provided_optimizers_batch()};
        if (fields_.get<0>() == Selection::Pushdown) return {pushdown_partition_pruning_filters_batch()};
        if (fields_.get<0>() == Selection::Cleanup) return {cleanup_partition_pruning_filters_batch()};
        return SparkOptimizer::default_batches();
    }
    using c::Optimizer::batches;
    using SparkOptimizer::optimize_metadata_only_query_batch;
    using SparkOptimizer::partition_pruning_batch;
    using SparkOptimizer::pushdown_partition_pruning_filters_batch;
    using SparkOptimizer::inject_runtime_filter_batch;
    using SparkOptimizer::merge_scalar_subqueries_batch;
    using SparkOptimizer::cleanup_partition_pruning_filters_batch;
    using SparkOptimizer::extract_native_scalar_udfs_batch;
    using SparkOptimizer::infer_window_group_limit_batch;
    using SparkOptimizer::replace_cte_with_repartition_batch;
private:
    c::PlanningFields<Selection> fields_;
};
void clone_and_live_consumer() {
    auto methods = make<s::ExperimentalMethods>();
    auto first = make<Strategy>(), second = make<Strategy>();
    auto rule = make<c::RemoveNoopOperators>();
    lemo::test::ExperimentalMethodsAccess::set_extra_strategies(methods, {first, second, first});
    lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(methods, {rule, rule});
    auto fork = methods->clone();
    check(fork != methods && fork->extra_strategies() == methods->extra_strategies() &&
        fork->extra_optimizations() == methods->extra_optimizations(), "clone preserves order, duplicates and item identities");
    lemo::test::ExperimentalMethodsAccess::set_extra_strategies(fork, {second}); lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(fork, {});
    check(methods->extra_strategies().size() == 3 && methods->extra_optimizations().size() == 2,
        "fork changes do not mutate original volatile sequences");
    lemo::test::ExperimentalMethodsAccess::set_extra_strategies(methods, {first});
    check(fork->extra_strategies() == s::ExperimentalMethods::Strategies{second}, "original later updates do not mutate fork");
    auto one = make<c::OneRowRelation>();
    auto project = make<c::Project>(c::Project::ProjectList{}, one);
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "7");
    c::OptimizerSettings settings;
    settings.rule_executor.testing = true;
    auto optimizer = make<Host>(methods, settings, Host::Selection::User);
    auto batch = optimizer->default_batches().at(0);
    check(batch.name == "User Provided Optimizers" && batch.strategy.max_iterations == 7 && batch.rules.size() == 2,
        "source user batch uses optimizer fixed point and current ordered sequence");
    check(optimizer->execute(project) == one, "actual RuleExecutor consumes source user batch and real RemoveNoopOperators");
    lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(methods, {});
    check(optimizer->execute(project) == project && batch.rules.size() == 2,
        "subsequent assembly reads latest list while existing batch keeps immutable snapshot");
    lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(fork, {rule});
    auto forked = make<Host>(fork, settings, Host::Selection::User);
    check(forked->execute(project) == one && optimizer->execute(project) == project, "cloned optimizer state remains independent");
    const auto configuration = lemo::sql::internal::SQLConf::get();
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", rule->rule_name());
    check(forked->execute(project) == project, "inherited real rule exclusion applies to experimental batch");
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", "missing.rule");
    check(forked->execute(project) == one,
        "same SparkOptimizer reads updated exclusions when reassembling the experimental batch");
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", rule->rule_name());
    check(forked->execute(project) == project, "same SparkOptimizer can exclude the rule again");
    configuration->unset_conf("spark.sql.optimizer.excludedRules");
    check(forked->execute(project) == one,
        "clearing exclusions restores real experimental rule execution on the same SparkOptimizer");
}
thread_local c::OptimizerAssemblyTrace::Record shared_batch_trace;
void record_shared_batch(const c::OptimizerAssemblyTrace::Record &record) noexcept { shared_batch_trace = record; }
void original_pushdown_and_guards() {
    auto methods = make<s::ExperimentalMethods>();
    c::OptimizerServices::Arguments args;
    args.collapse_project.always_inline=true;
    args.limit_push_down.projection={7,true};
    args.column_pruning.projection = {17, true};
    c::OptimizerSettings settings; settings.services = make<c::OptimizerServices>(std::move(args));
    auto pushdown = make<Host>(methods, settings, Host::Selection::Pushdown);
    auto one = make<c::OneRowRelation>();
    auto project = make<c::Project>(c::Project::ProjectList{}, one);
    auto predicate = c::Literal::false_literal();
    auto filter = make<c::Filter>(predicate, project);
    auto result = pushdown->execute(filter);
    auto rewritten = cast<c::Project>(result);
    auto pushed = rewritten ? cast<c::Filter>(rewritten->child()) : e::PlanningBorrow<const c::Filter>{};
    check(pushed && pushed->condition() == predicate && pushed->child() == one,
        "original post-partition-pruning fixed-point batch executes real predicate pushdown");
    auto full = make<Host>(methods, settings);
    check(full->pre_optimization_batches().empty() && full->post_hoc_optimization_batches().empty(), "only original optional hooks default to empty");
    const std::string missing_service = "EliminateOuterJoin requires native constant evaluation";
    bool rejected_assembly = false;
    try { full->default_batches(); }
    catch (const std::invalid_argument &error) {
        rejected_assembly = error.what() == missing_service;
        if (!rejected_assembly) throw;
    }
    check(rejected_assembly, "full assembly requires the native evaluator for EliminateOuterJoin");
    const auto before_failure = c::Optimizer::get_current_metrics().num_runs;
    rejected_assembly = false;
    try { (void)full->execute(filter); }
    catch (const std::invalid_argument &error) {
        rejected_assembly = error.what() == missing_service;
        if (!rejected_assembly) throw;
    }
    check(rejected_assembly && c::Optimizer::get_current_metrics().num_runs == before_failure,
        "an incomplete full optimizer cannot apply rules from a partially assembled pipeline");
    const auto assert_names = [&](const c::Optimizer::RuleList &rules, const std::vector<std::string> &expected) {
        check(rules.size() == expected.size(), "source group rule arity");
        for (size_t i=0; i<expected.size(); ++i) check(rules[i]->rule_name() == expected[i], "source group rule order and identity");
    };
    const std::string cp="org.apache.spark.sql.catalyst.optimizer.", ep="org.apache.spark.sql.execution.";
    // Only scan rules participate in early pushdown.
    const auto scan_rules=full->early_scan_push_down_rules();
    assert_names(scan_rules, {ep+"datasources.SchemaPruning",
        ep+"datasources.v2.GroupBasedRowLevelOperationScanPlanning",
        ep+"datasources.v2.V2ScanRelationPushDown", ep+"datasources.v2.V2ScanPartitioningAndOrdering",
        ep+"datasources.PruneFileSourcePartitions", ep+"datasources.PushVariantIntoScan"});
    const auto compat = s::internal::SQLConf::get()->clone();
    for (const bool enabled : {false, true}) {
        compat->set_conf_string("spark.sql.optimizer.plannedWrite.enabled", enabled ? "true" : "false");
        s::internal::SQLConf::with_existing_conf(compat, [&] {
            check(compat->planned_write_enabled() == enabled, "plannedWrite remains a readable setting");
            check(full->early_scan_push_down_rules().size() == scan_rules.size(),
                "plannedWrite does not activate a file writer");
        });
    }
    for(const size_t index:{1u,2u,4u,5u}) {
        auto unrelated=make<c::OneRowRelation>();
        check(scan_rules.at(index)->apply(unrelated)==unrelated,
            "scan-preparation consumers retain their legal no-provider, inapplicable path");
    }

    assert_names(full->pre_cbo_rules(), {ep+"datasources.v2.OptimizeMetadataOnlyDeleteFromTable"});
    assert_names(full->optimize_metadata_only_query_batch().rules, {ep+"OptimizeMetadataOnlyQuery"});
    assert_names(full->partition_pruning_batch().rules, {ep+"dynamicpruning.PartitionPruning",
        ep+"dynamicpruning.RowLevelOperationRuntimeGroupFiltering"});
    c::OptimizerAssemblyTrace::Scope observer(record_shared_batch);
    const auto runtime = [&] { c::OptimizerAssemblyTrace trace; return full->inject_runtime_filter_batch(); }();
    check(shared_batch_trace.completed && shared_batch_trace.services.calls == 0 && shared_batch_trace.values_expression.calls == 0,
        "runtime filter reads only its statistics and default-literal dependencies");
    check(runtime.rules[0]->apply(one) == one, "runtime filter retains legal noncandidate path without active backend");
    assert_names(runtime.rules, {cp+"InjectRuntimeFilter"});
    check(runtime.strategy.kind == Host::Strategy::Kind::FixedPoint && runtime.strategy.max_iterations == 1,
        "runtime filtering retains FixedPoint(1), not Once");
    assert_names(full->merge_scalar_subqueries_batch().rules, {cp+"MergeScalarSubqueries",cp+"RewriteDistinctAggregates"});
    assert_names(full->cleanup_partition_pruning_filters_batch().rules, {ep+"dynamicpruning.CleanupDynamicPruningFilters",
        cp+"BooleanSimplification",cp+"PruneFilters"});
    const auto native_scalar_batch = [&] { c::OptimizerAssemblyTrace trace; return full->extract_native_scalar_udfs_batch(); }();
    check(shared_batch_trace.completed && shared_batch_trace.services.calls == 0 && shared_batch_trace.values_expression.calls == 0,
        "native scalar extraction has no full-service reads after Cartesian policy migration");
    auto unused_column = make<c::AttributeReference>("unused", duckdb::LogicalType::INTEGER);
    auto kept_column = make<c::AttributeReference>("kept", duckdb::LogicalType::INTEGER);
    auto wide_leaf = make<c::LocalRelation>(c::LogicalPlan::Attributes{kept_column, unused_column});
    auto wide_sort = make<c::Sort>(c::SortOrder::Ordering{make<c::SortOrder>(kept_column, c::SortDirection::ascending())}, false, wide_leaf);
    auto trimmed = cast<const c::Project>(native_scalar_batch.rules[5]->apply(make<c::Project>(c::Project::ProjectList{kept_column}, wide_sort)));
    auto trimmed_sort = trimmed ? cast<const c::Sort>(trimmed->child()) : e::PlanningBorrow<const c::Sort>{};
    auto trim = trimmed_sort ? cast<const c::Project>(trimmed_sort->child()) : e::PlanningBorrow<const c::Project>{};
    check(trim && trim->project_list().size() == 1 && trim->project_list()[0] == kept_column &&
        trim->projection_options().candidate_limit == 17 && !trim->projection_options().empty_to_null_ordering_compatible,
        "actual native scalar extraction ColumnPruning keeps nondefault configuration and ordering override");
    assert_names(native_scalar_batch.rules, {cp+"ExtractNativeScalarUDFFromJoinCondition",cp+"CheckCartesianProducts",
        ep+"native_scalar.ExtractNativeScalarUDFFromAggregate",ep+"native_scalar.ExtractGroupingNativeScalarUDFFromAggregate",
        ep+"native_scalar.ExtractNativeScalarUDFs",cp+"ColumnPruning",cp+"LimitPushDown",
        cp+"PushPredicateThroughNonJoin",cp+"PushProjectionThroughLimit",cp+"RemoveNoopOperators"});
    auto key=make<c::AttributeReference>("key",duckdb::LogicalType::INTEGER);
    auto leaf=make<c::LocalRelation>(c::LogicalPlan::Attributes{key});
    auto aggregate=make<c::Aggregate>(c::Expression::Children{key},c::Aggregate::AggregateList{key},leaf);
    auto count=make<c::Literal>(duckdb::Value::INTEGER(1));
    auto limited=cast<c::GlobalLimit>(native_scalar_batch.rules.at(6)->apply(c::Limit::apply(count,aggregate)));
    const auto pair=limited ? c::Limit::unapply(*limited) : std::nullopt;
    auto projection=pair ? cast<c::Project>(pair->second) : e::PlanningBorrow<const c::Project>{};
    check(projection && projection->projection_options().candidate_limit==7 &&
        !projection->projection_options().empty_to_null_ordering_compatible,
        "post-native-scalar LimitPushDown uses supplied options without changing its group-only rewrite");
    rejects([&] { full->infer_window_group_limit_batch(); }, "requires native constant evaluation");
    c::OptimizerServices::Arguments invalid_window;
    invalid_window.window_group_limit.threshold=-2;
    c::OptimizerSettings invalid_settings;
    invalid_settings.services=make<c::OptimizerServices>(invalid_window);
    auto invalid_host=make<Host>(methods,invalid_settings);
    auto excluded_conf=s::internal::SQLConf::get()->clone();
    excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules",
        cp+"ConstantFolding,"+cp+"InferWindowGroupLimit");
    s::internal::SQLConf::with_existing_conf(excluded_conf,[&] {
        rejects([&]{invalid_host->infer_window_group_limit_batch();},"requires native constant evaluation");
    });
    auto access=c::CurrentAccess::get();
    invalid_window.constant_evaluator=c::ConstantEvaluator::make(access,std::tuple<>{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,const c::Expression::Ptr &) {return c::ConstantEvaluation::not_foldable();});
    invalid_settings.services=make<c::OptimizerServices>(std::move(invalid_window));
    bool invalid_threshold=false;
    try {make<Host>(methods,invalid_settings)->infer_window_group_limit_batch();}
    catch(const std::invalid_argument &error) {
        invalid_threshold=std::string(error.what())=="The threshold of window group limit must be -1, 0 or positive integer.";
    }
    check(invalid_threshold,"window threshold validation follows the mandatory evaluator gate");
    auto cte_batch = full->replace_cte_with_repartition_batch();
    check(cte_batch.name == "Replace CTE with Repartition" && cte_batch.rules.size() == 1 && cte_batch.strategy.kind == Host::Strategy::Kind::Once, "source final CTE batch is fully assembled");
    auto protected_rules = full->non_excludable_rules();
    auto base_rules = full->lemo::catalyst::Optimizer::non_excludable_rules();
    check(protected_rules.size() == base_rules.size() + 8 &&
        std::equal(base_rules.begin(), base_rules.end(), protected_rules.begin()) &&
        protected_rules[base_rules.size()] == "org.apache.spark.sql.catalyst.optimizer.ExtractNativeScalarUDFFromJoinCondition" &&
        protected_rules.back() == "org.apache.spark.sql.catalyst.optimizer.ReplaceCTERefWithRepartition", "eight non-excludable additions preserve base and full rule identity");
}
// Spark 4.0.1 BooleanSimplificationSuite's DeMorgan law and
// FilterPushdownSuite's grouped-key case supply the rewrite expectations.
// The existing CommutativeExpression contract uses MultiCommutativeOp at >= threshold.
void simple_configuration_across_collection() {
    e::PlanningHeapHost heap;
    for (bool enabled : {false, true}) {
        const int partitions = enabled ? 17 : 13;
        for (bool cte : {false, true}) {
            auto root = heap.export_root([&](e::PlanningOwnerAccess &) {
                using Conf = s::internal::SQLConf;
                Conf::ExistingScope scope(Conf::create_native_safe());
                c::OptimizerServices::Arguments args;
                args.cross_join_enabled = enabled;
                args.partition_expression_options.num_shuffle_partitions = partitions;
                c::OptimizerSettings settings;
                settings.services = make<c::OptimizerServices>(args);
                args.cross_join_enabled = !enabled;
                args.partition_expression_options.num_shuffle_partitions = 99;
                auto optimizer = make<Host>(make<s::ExperimentalMethods>(), settings);
                c::OptimizerAssemblyTrace::Scope observer(record_shared_batch);
                auto batch = [&] {
                    c::OptimizerAssemblyTrace trace;
                    return cte ? optimizer->replace_cte_with_repartition_batch() : optimizer->extract_native_scalar_udfs_batch();
                }();
                check(shared_batch_trace.completed && shared_batch_trace.services.calls == 0 &&
                    shared_batch_trace.values_expression.calls == 0,
                    "both Spark configuration batches have no full-service expansion");
                check(batch.strategy.kind == Host::Strategy::Kind::Once && batch.rules.size() == (cte ? 1u : 10u),
                    "Spark configuration migration preserves source batch strategy and arity");
                return batch.rules[cte ? 0 : 1];
            });
            heap.collect();
            heap.invoke([&](e::PlanningOwnerAccess &access) {
                auto rule = access.borrow(root);
                auto a = make<c::AttributeReference>("a", duckdb::LogicalType::INTEGER);
                auto leaf = make<c::LocalRelation>(c::LogicalPlan::Attributes{a});
                if (!cte) {
                    auto b = make<c::AttributeReference>("b", duckdb::LogicalType::INTEGER);
                    auto join = make<c::Join>(leaf, make<c::LocalRelation>(c::LogicalPlan::Attributes{b}),
                        make<c::Inner>(), std::nullopt, c::JoinHint{});
                    bool rejected = false;
                    try { rule->apply(join); } catch (const c::CartesianProductError &) { rejected = true; }
                    check(rejected == !enabled, "actual native scalar batch check preserves Cartesian switch after GC");
                } else {
                    auto definition = make<c::CTERelationDef>(leaf);
                    auto reference = make<c::CTERelationRef>(definition->id(), definition->resolved(), definition->output(), definition->is_streaming());
                    auto main = make<c::Union>(c::LogicalPlan::Children{reference, reference});
                    auto input = make<c::WithCTE>(main, c::WithCTE::Definitions{definition});
                    auto result = cast<const c::Union>(rule->apply(input));
                    auto partitioned = result ? cast<const c::RepartitionByExpression>(result->children()[0]) : e::PlanningBorrow<const c::RepartitionByExpression>{};
                    check(partitioned && result->children()[0] == result->children()[1] && partitioned->child() == leaf &&
                        partitioned->num_partitions() == partitions && partitioned->partition_expressions().empty() &&
                        !partitioned->opt_num_partitions() && !partitioned->opt_advisory_partition_size() &&
                        cast<const c::RoundRobinPartitioning>(partitioned->partitioning()),
                        "actual CTE batch shares one RoundRobin producer using captured nondefault partition count after GC");
                }
            });
            root.reset();
            heap.collect();
        }
    }
    heap.close();
}

void predicate_options_across_collection(int threshold, size_t selection) {
    e::PlanningHeapHost host;
    auto rule = host.export_root([&](e::PlanningOwnerAccess &) {
        c::OptimizerServices::Arguments args;
        args.predicate_comparisons.multi_commutative_op_threshold = threshold;
        c::OptimizerSettings settings;
        settings.services = make<c::OptimizerServices>(args);
        auto optimizer = make<Host>(make<s::ExperimentalMethods>(), settings);
        // Mutating caller-owned arguments cannot change the captured value.
        args.predicate_comparisons.multi_commutative_op_threshold = 3;
        if (selection == 0) return optimizer->pushdown_partition_pruning_filters_batch().rules.at(0);
        if (selection == 1) return optimizer->cleanup_partition_pruning_filters_batch().rules.at(1);
        return optimizer->extract_native_scalar_udfs_batch().rules.at(7);
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto a = make<c::AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
        auto b = make<c::AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
        auto leaf = make<c::LocalRelation>(c::LogicalPlan::Attributes{a, b});
        c::LogicalPlan::Ptr input;
        if (selection == 1) {
            input = make<c::Filter>(make<c::Not>(make<c::Or>(a, b)), leaf);
        } else {
            auto grouped = make<c::Aggregate>(c::Expression::Children{a, b},
                c::Aggregate::AggregateList{a, b}, leaf);
            input = make<c::Filter>(make<c::And>(a, b), grouped);
        }
        auto result = access.borrow(rule)->apply(input);
        e::PlanningBorrow<const c::Filter> filtered;
        if (selection == 1) {
            filtered = cast<c::Filter>(result);
            auto condition = filtered ? cast<c::And>(filtered->condition()) : e::PlanningBorrow<const c::And>{};
            check(condition && cast<c::Not>(condition->left()) && cast<c::Not>(condition->right()),
                "cleanup BooleanSimplification preserves DeMorgan's rewrite after optimizer collection");
        } else {
            auto grouped = cast<c::Aggregate>(result);
            filtered = grouped ? cast<c::Filter>(grouped->child()) : e::PlanningBorrow<const c::Filter>{};
            auto condition = filtered ? cast<c::And>(filtered->condition()) : e::PlanningBorrow<const c::And>{};
            check(condition && filtered->child() == leaf && condition->left() == a && condition->right() == b,
                "both predicate consumers push grouped-key conjunctions after optimizer collection");
        }
        const auto canonical = filtered->condition()->canonicalized();
        check(bool(cast<c::MultiCommutativeOp>(canonical)) == (threshold == 2),
            "generated conjunction retains the supplied threshold instead of the default");
    });
    rule.reset();
    host.collect();
    host.close();
}
auto cleanup_optimizer(c::PruneFiltersOptions options = {}) {
    c::OptimizerServices::Arguments args;
    args.prune_filters = std::move(options);
    c::OptimizerSettings settings;
    settings.services = make<c::OptimizerServices>(std::move(args));
    return make<Host>(make<s::ExperimentalMethods>(), settings, Host::Selection::Cleanup);
}
// Expected cases follow Spark 4.0.1 PruneFilters and PruneFiltersSuite.
void cleanup_literals(bool allow_streaming) {
    c::PruneFiltersOptions options;
    options.can_prune_streaming_subplan = allow_streaming;
    auto optimizer = cleanup_optimizer(options);
    auto a = make<c::AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    for (bool streaming : {false, true}) {
        for (int value : {0, 1, 2}) {
            auto child = make<c::LocalRelation>(c::LogicalPlan::Attributes{a}, nullptr, streaming);
            auto predicate = make<c::Literal>(value == 2 ? duckdb::Value(duckdb::LogicalType::BOOLEAN) : duckdb::Value::BOOLEAN(value == 1));
            auto input = make<c::Filter>(predicate, child);
            auto result = optimizer->execute(input);
            if (value == 1) check(result == child, "TRUE removes Filter including streaming input");
            else if (streaming && !allow_streaming) check(result == input, "streaming FALSE/NULL keeps original Filter by default");
            else {
                auto empty = cast<c::LocalRelation>(result);
                check(empty && result != child && empty->is_streaming() == streaming && empty->output() == child->output() && empty->max_rows() == 0,
                    "FALSE/NULL replaces input with empty relation preserving streaming and output identity");
            }
        }
    }
    auto child = make<c::OneRowRelation>();
    auto input = make<c::Filter>(c::Literal::true_literal(), child);
    auto conf = s::internal::SQLConf::get();
    conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.PruneFilters");
    check(optimizer->execute(input) == input, "central exclusion disables cleanup pruning");
    conf->unset_conf("spark.sql.optimizer.excludedRules");
    check(optimizer->execute(input) == child, "clearing exclusion restores cleanup pruning");
}
void cleanup_constraints(bool enabled, int threshold) {
    c::PruneFiltersOptions options;
    options.constraints.constraint_propagation_enabled = enabled;
    options.conjunction.multi_commutative_op_threshold = threshold;
    auto optimizer = cleanup_optimizer(options);
    auto a = make<c::AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = make<c::AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    auto d = make<c::AttributeReference>("d", duckdb::LogicalType::BOOLEAN);
    auto leaf = make<c::LocalRelation>(c::LogicalPlan::Attributes{a, b, d});
    auto child = make<c::Filter>(a, leaf);
    auto input = make<c::Filter>(make<c::And>(a, make<c::And>(b, d)), child);
    auto result = optimizer->execute(input);
    if (!enabled) {
        check(result == input, "disabled constraint propagation preserves redundant filter");
        return;
    }
    auto filter = cast<c::Filter>(result);
    auto remaining = filter ? cast<c::And>(filter->condition()) : e::PlanningBorrow<const c::And>{};
    check(remaining && filter->child() == child && remaining->left() == b && remaining->right() == d,
        "partial pruning removes only the predicate guaranteed by the child");
    check(bool(cast<c::MultiCommutativeOp>(remaining->canonicalized())) == (threshold == 2),
        "rebuilt remainder uses the supplied conjunction threshold");
    check(optimizer->execute(make<c::Filter>(a, child)) == child, "all implied predicates remove the outer Filter");
    auto untouched = make<c::Filter>(b, child);
    check(optimizer->execute(untouched) == untouched, "unproven predicate stays intact");
}
void cleanup_callback_across_collection() {
    e::PlanningHeapHost host;
    auto rule = host.export_root([&](e::PlanningOwnerAccess &access) {
        c::PruneFiltersOptions options;
        auto marker = make<c::Literal>(duckdb::Value("retained constraint binder failure"));
        options.constraints.null_safe_equality = c::ConstraintOptions::EqualityFactory::make(access,
            std::tuple<c::Expression::Ptr>{marker},
            [](e::PlanningOwnerAccess &access, const std::tuple<c::Expression::Ptr> &stored,
                const c::Expression::Ptr &, const c::Expression::Ptr &) -> e::PlanningBorrow<const c::EqualNullSafe> {
                auto retained = access.cast<const c::Literal>(std::get<0>(stored));
                throw std::runtime_error(retained->value().GetValue<std::string>());
            });
        auto optimizer = cleanup_optimizer(options);
        return optimizer->batches().at(0).rules.at(2);
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto literal = make<c::Alias>(make<c::Literal>(duckdb::Value::BOOLEAN(true)), "constant");
        auto child = make<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{literal}, make<c::OneRowRelation>());
        auto nondeterministic = make<c::IsNull>(c::Rand::from_seed(10));
        auto input = make<c::Filter>(nondeterministic, child);
        check(access.borrow(rule)->apply(input) == input,
            "nondeterministic predicate short-circuits child constraint inference and its failing binder");
        bool rejected = false;
        try { (void)access.borrow(rule)->apply(make<c::Filter>(make<c::IsNull>(literal->to_attribute()), child)); }
        catch (const std::runtime_error &error) { rejected = std::string(error.what()) == "retained constraint binder failure"; }
        check(rejected, "deterministic predicate invokes retained binder after GC and preserves its failure");
    });
    rule.reset();
    host.collect();
    host.close();
}
// SparkOptimizer.scala:32-60 fixes these groups' arity and order. Export
// each actual rule independently so its stored dependencies outlive assembly.
void supplemental_batches_across_collection() {
    e::PlanningHeapHost heap;
    for (size_t group = 0; group < 4; ++group) {
        const size_t counts[] = {6, 2, 1, 2};
        for (size_t index = 0; index < counts[group]; ++index) {
            auto root = heap.export_root([&](e::PlanningOwnerAccess &) {
                c::OptimizerServices::Arguments args;
                args.collapse_project.always_inline = true;
                c::OptimizerSettings settings;
                settings.services = make<c::OptimizerServices>(args);
                auto optimizer = make<Host>(make<s::ExperimentalMethods>(), settings);
                c::OptimizerAssemblyTrace::Scope observer(record_shared_batch);
                auto rules = [&] {
                    c::OptimizerAssemblyTrace trace;
                    if (group == 0) return optimizer->early_scan_push_down_rules();
                    if (group == 1) return optimizer->partition_pruning_batch().rules;
                    if (group == 2) return optimizer->inject_runtime_filter_batch().rules;
                    return optimizer->merge_scalar_subqueries_batch().rules;
                }();
                check(shared_batch_trace.completed && shared_batch_trace.services.calls == 0 &&
                    shared_batch_trace.values_expression.calls == 0,
                    "all supplemental groups avoid full-service expansion");
                check(rules.size() == counts[group], "supplemental group preserves the registered rules");
                return rules.at(index);
            });
            heap.collect();
            heap.invoke([&](e::PlanningOwnerAccess &access) {
                auto input = make<c::OneRowRelation>();
                check(access.borrow(root)->apply(input) == input,
                    "independent supplemental rule retains legal noncandidate path after collection");
            });
            root.reset();
            heap.collect();
        }
    }
    heap.close();
}
void publication() {
    e::PlanningHeapHost host;
    auto methods = host.export_root([](e::PlanningOwnerAccess &access) { return c::NodeFactory<s::ExperimentalMethods>::make(access); });
    auto rule = host.export_root([](e::PlanningOwnerAccess &access) { return c::NodeFactory<c::RemoveNoopOperators>::make(access); });
    auto strategy = host.export_root([](e::PlanningOwnerAccess &access) { return c::NodeFactory<Strategy>::make(access); });
    std::atomic<bool> valid{true};
    auto writer = std::async(std::launch::async, [&] { for (int i = 0; i < 300; ++i) {
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto local = access.borrow(methods);
            lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(local, i % 2 ? s::ExperimentalMethods::Optimizations{access.borrow(rule)} : s::ExperimentalMethods::Optimizations{});
        });
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto local = access.borrow(methods);
            lemo::test::ExperimentalMethodsAccess::set_extra_strategies(local, i % 2 ? s::ExperimentalMethods::Strategies{access.borrow(strategy)} : s::ExperimentalMethods::Strategies{});
        });
    }});
    auto reader = std::async(std::launch::async, [&] { for (int i = 0; i < 300; ++i) {
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto snapshot = access.borrow(methods)->clone(); auto rules = snapshot->extra_optimizations(); auto strategies = snapshot->extra_strategies();
            if (rules.size() > 1 || (!rules.empty() && rules.front() != access.borrow(rule)) || strategies.size() > 1 || (!strategies.empty() && strategies.front() != access.borrow(strategy))) valid = false;
        });
    }});
    writer.get(); reader.get();
    check(valid, "per-sequence volatile publication is coherent; no cross-sequence atomicity assumed");
    methods.reset(); rule.reset(); strategy.reset();
    host.collect(); host.close();
}
}

static int run_contract() {
    try {
        lemo::test::initialize_planner_conf();
        using Conf = lemo::sql::internal::SQLConf;
        for (const auto scenario : {clone_and_live_consumer, original_pushdown_and_guards}) {
            lemo::test::physical::owner_run([&] { Conf::with_existing_conf(Conf::create_native_safe(), scenario); });
        }
        publication();
    }
    catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
    return 0;
}

TEST(SparkOptimizer, CleanupStreamingProtected) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] { s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(), [] { cleanup_literals(false); }); });
}
TEST(SparkOptimizer, CleanupStreamingAllowed) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] { s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(), [] { cleanup_literals(true); }); });
}
TEST(SparkOptimizer, CleanupConstraintsDisabled) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] { s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(), [] { cleanup_constraints(false, 2); }); });
}
TEST(SparkOptimizer, CleanupConstraintsThreshold2) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] { s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(), [] { cleanup_constraints(true, 2); }); });
}
TEST(SparkOptimizer, CleanupConstraintsThreshold99) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] { s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(), [] { cleanup_constraints(true, 99); }); });
}
TEST(SparkOptimizer, CleanupCallbackAcrossCollection) {
    lemo::test::initialize_planner_conf();
    s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(), cleanup_callback_across_collection);
}

class SparkPredicateOptions : public testing::TestWithParam<std::pair<int, size_t>> {};
TEST_P(SparkPredicateOptions, AcrossCollection) {
    lemo::test::initialize_planner_conf();
    using Conf = lemo::sql::internal::SQLConf;
    const auto parameter = GetParam();
    Conf::with_existing_conf(Conf::create_native_safe(), [&] {
        predicate_options_across_collection(parameter.first, parameter.second);
    });
}
INSTANTIATE_TEST_SUITE_P(ScopedDependencies, SparkPredicateOptions,
    testing::Values(std::make_pair(2, size_t(0)), std::make_pair(99, size_t(0)),
        std::make_pair(2, size_t(1)), std::make_pair(99, size_t(1)),
        std::make_pair(2, size_t(2)), std::make_pair(99, size_t(2))),
    ([](const testing::TestParamInfo<SparkPredicateOptions::ParamType> &info) {
        const std::string consumers[] = {"Pushdown", "Cleanup", "PostNativeScalar"};
        return consumers[info.param.second] + "Threshold" + std::to_string(info.param.first);
    }));

TEST(SparkOptimizer, OptimizerRulePublicationAndCanonicalBatches) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}

TEST(SparkOptimizer, SimpleConfigurationConsumersAcrossCollection) {
    lemo::test::initialize_planner_conf();
    EXPECT_NO_THROW(simple_configuration_across_collection());
}

TEST(SparkOptimizer, SupplementalBatchesAcrossCollection) {
    lemo::test::initialize_planner_conf();
    s::internal::SQLConf::with_existing_conf(s::internal::SQLConf::create_native_safe(),
        supplemental_batches_across_collection);
}

TEST(SparkOptimizer, DefaultLiteralFieldAcrossCollection) {
    lemo::test::initialize_planner_conf();
    e::PlanningHeapHost heap;
    auto root = heap.export_root([](e::PlanningOwnerAccess &access) {
        c::OptimizerServices::Arguments args;
        auto marker = make<c::Literal>(duckdb::Value::INTEGER(41));
        args.normalize_floating_numbers.default_literal = c::DefaultLiteralFactory::make(access,
            std::tuple<e::PlanningBorrow<const c::Literal>>{marker},
            [](e::PlanningOwnerAccess &, const std::tuple<e::PlanningBorrow<const c::Literal>> &stored,
                const c::Expression::Ptr &) { return std::get<0>(stored); });
        auto services = make<c::OptimizerServices>(args);
        return services->default_literal_factory().state();
    });
    heap.collect();
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        c::DefaultLiteralFactory factory(access.borrow(root));
        auto result = cast<const c::Literal>(factory(make<c::Literal>(duckdb::Value::INTEGER(7))));
        check(result && result->value().GetValue<int32_t>() == 41,
            "narrow default-literal field preserves captured callback after service collection");
    });
    root.reset();
    heap.collect();
    heap.close();
}
