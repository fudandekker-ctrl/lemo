#include "cspark/execution/spark_optimizer.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include <atomic>
#include <iostream>
#include <thread>
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace s = cspark::sql;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const c::UnsupportedOptimizerPath &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("missing required rejection: ") + text);
}
class Strategy final : public e::SparkStrategy {
public:
    Candidates apply(const c::LogicalPlan::Ptr &) const override { return {}; }
};
class Host final : public e::SparkOptimizer {
public:
    enum class Selection { Full, User, Pushdown };
    Host(std::shared_ptr<s::ExperimentalMethods> methods, c::OptimizerSettings settings = {}, Selection selection = Selection::Full)
        : SparkOptimizer(nullptr, nullptr, std::move(methods), std::move(settings)), selection_(selection) {}
    std::vector<Batch> default_batches() const override {
        if (selection_ == Selection::User) return {user_provided_optimizers_batch()};
        if (selection_ == Selection::Pushdown) return {pushdown_partition_pruning_filters_batch()};
        return SparkOptimizer::default_batches();
    }
    using SparkOptimizer::optimize_metadata_only_query_batch;
    using SparkOptimizer::partition_pruning_batch;
    using SparkOptimizer::inject_runtime_filter_batch;
    using SparkOptimizer::merge_scalar_subqueries_batch;
    using SparkOptimizer::cleanup_partition_pruning_filters_batch;
    using SparkOptimizer::extract_python_udfs_batch;
    using SparkOptimizer::infer_window_group_limit_batch;
    using SparkOptimizer::replace_cte_with_repartition_batch;
private:
    const Selection selection_;
};
void clone_and_live_consumer() {
    auto methods = std::make_shared<s::ExperimentalMethods>();
    auto first = std::make_shared<Strategy>(), second = std::make_shared<Strategy>();
    auto rule = std::make_shared<c::RemoveNoopOperators>();
    methods->set_extra_strategies({first, second, first});
    methods->set_extra_optimizations({rule, rule});
    auto fork = methods->clone();
    check(fork != methods && fork->extra_strategies() == methods->extra_strategies() &&
        fork->extra_optimizations() == methods->extra_optimizations(), "clone preserves order, duplicates and item identities");
    fork->set_extra_strategies({second}); fork->set_extra_optimizations({});
    check(methods->extra_strategies().size() == 3 && methods->extra_optimizations().size() == 2,
        "fork changes do not mutate original volatile sequences");
    methods->set_extra_strategies({first});
    check(fork->extra_strategies() == s::ExperimentalMethods::Strategies{second}, "original later updates do not mutate fork");
    auto one = std::make_shared<c::OneRowRelation>();
    auto project = std::make_shared<c::Project>(c::Project::ProjectList{}, one);
    cspark::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "7");
    c::OptimizerSettings settings;
    settings.rule_executor.testing = true;
    Host optimizer(methods, settings, Host::Selection::User);
    auto batch = optimizer.default_batches().at(0);
    check(batch.name == "User Provided Optimizers" && batch.strategy.max_iterations == 7 && batch.rules.size() == 2,
        "source user batch uses optimizer fixed point and current ordered sequence");
    check(optimizer.execute(project) == one, "actual RuleExecutor consumes source user batch and real RemoveNoopOperators");
    methods->set_extra_optimizations({});
    check(optimizer.execute(project) == project && batch.rules.size() == 2,
        "subsequent assembly reads latest list while existing batch keeps immutable snapshot");
    fork->set_extra_optimizations({rule});
    Host forked(fork, settings, Host::Selection::User);
    check(forked.execute(project) == one && optimizer.execute(project) == project, "cloned optimizer state remains independent");
    const auto configuration = cspark::sql::internal::SQLConf::get();
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", rule->rule_name());
    check(forked.execute(project) == project, "inherited real rule exclusion applies to experimental batch");
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", "missing.rule");
    check(forked.execute(project) == one,
        "same SparkOptimizer reads updated exclusions when reassembling the experimental batch");
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", rule->rule_name());
    check(forked.execute(project) == project, "same SparkOptimizer can exclude the rule again");
    configuration->unset_conf("spark.sql.optimizer.excludedRules");
    check(forked.execute(project) == one,
        "clearing exclusions restores real experimental rule execution on the same SparkOptimizer");
}
void original_pushdown_and_guards() {
    auto methods = std::make_shared<s::ExperimentalMethods>();
    c::OptimizerSettings settings; settings.services = std::make_shared<c::OptimizerServices>();
    Host pushdown(methods, settings, Host::Selection::Pushdown);
    auto one = std::make_shared<c::OneRowRelation>();
    auto project = std::make_shared<c::Project>(c::Project::ProjectList{}, one);
    auto predicate = c::Literal::false_literal();
    auto filter = std::make_shared<c::Filter>(predicate, project);
    auto result = pushdown.execute(filter);
    auto rewritten = std::dynamic_pointer_cast<const c::Project>(result);
    auto pushed = rewritten ? std::dynamic_pointer_cast<const c::Filter>(rewritten->child()) : nullptr;
    check(pushed && pushed->condition() == predicate && pushed->child() == one,
        "original post-partition-pruning fixed-point batch executes real predicate pushdown");
    Host full(methods, settings);
    check(full.pre_optimization_batches().empty() && full.post_hoc_optimization_batches().empty(), "only original optional hooks default to empty");
    rejects([&] { full.default_batches(); }, "Operator Optimization");
    rejects([&] { full.early_scan_push_down_rules(); }, "SchemaPruning");
    rejects([&] { full.pre_cbo_rules(); }, "OptimizeMetadataOnlyDeleteFromTable");
    rejects([&] { full.optimize_metadata_only_query_batch(); }, "OptimizeMetadataOnlyQuery");
    rejects([&] { full.partition_pruning_batch(); }, "RowLevelOperationRuntimeGroupFiltering");
    rejects([&] { full.inject_runtime_filter_batch(); }, "FixedPoint(1)");
    rejects([&] { full.merge_scalar_subqueries_batch(); }, "MergeScalarSubqueries");
    rejects([&] { full.cleanup_partition_pruning_filters_batch(); }, "CleanupDynamicPruningFilters");
    rejects([&] { full.extract_python_udfs_batch(); }, "ExtractPythonUDTFs");
    rejects([&] { full.infer_window_group_limit_batch(); }, "requires native constant evaluation");
    auto cte_batch = full.replace_cte_with_repartition_batch();
    check(cte_batch.name == "Replace CTE with Repartition" && cte_batch.rules.size() == 1 && cte_batch.strategy.kind == Host::Strategy::Kind::Once, "source final CTE batch is fully assembled");
    auto protected_rules = full.non_excludable_rules();
    auto base_rules = full.cspark::catalyst::Optimizer::non_excludable_rules();
    check(protected_rules.size() == base_rules.size() + 9 &&
        std::equal(base_rules.begin(), base_rules.end(), protected_rules.begin()) &&
        protected_rules[base_rules.size()] == "org.apache.spark.sql.catalyst.optimizer.ExtractPythonUDFFromJoinCondition" &&
        protected_rules.back() == "org.apache.spark.sql.catalyst.optimizer.ReplaceCTERefWithRepartition", "source nine non-excludable additions preserve base and full rule identity");
}
void publication() {
    auto methods = std::make_shared<s::ExperimentalMethods>();
    auto rule = std::make_shared<c::RemoveNoopOperators>();
    auto strategy = std::make_shared<Strategy>();
    std::atomic<bool> valid{true};
    std::thread writer([&] { for (int i = 0; i < 300; ++i) {
        methods->set_extra_optimizations(i % 2 ? s::ExperimentalMethods::Optimizations{rule} : s::ExperimentalMethods::Optimizations{});
        methods->set_extra_strategies(i % 2 ? s::ExperimentalMethods::Strategies{strategy} : s::ExperimentalMethods::Strategies{});
    }});
    std::thread reader([&] { for (int i = 0; i < 300; ++i) {
        auto snapshot = methods->clone(); auto rules = snapshot->extra_optimizations(); auto strategies = snapshot->extra_strategies();
        if (rules.size() > 1 || (!rules.empty() && rules.front() != rule) || strategies.size() > 1 || (!strategies.empty() && strategies.front() != strategy)) valid = false;
    }});
    writer.join(); reader.join();
    check(valid, "per-sequence volatile publication is coherent; no cross-sequence atomicity assumed");
}
}
int main() {
    try {
        cspark::test::initialize_planner_conf();
        using Conf = cspark::sql::internal::SQLConf;
        for (const auto scenario : {clone_and_live_consumer, original_pushdown_and_guards, publication}) {
            Conf::with_existing_conf(std::make_shared<Conf>(), scenario);
        }
    }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
    return 0;
}
