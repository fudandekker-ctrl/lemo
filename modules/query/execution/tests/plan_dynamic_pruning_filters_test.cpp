#include "lemo/catalyst/connector/read/push_down_interfaces.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/execution/datasources/v2/group_based_row_level_operation_scan_planning.hpp"
#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/execution/dynamicpruning/plan_dynamic_pruning_filters.hpp"
#include "lemo/execution/dynamicpruning/partition_pruning.hpp"
#include "lemo/execution/dynamicpruning/cleanup_dynamic_pruning_filters.hpp"
#include "lemo/execution/dynamicpruning/row_level_operation_runtime_group_filtering.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/planning/group_based_row_level_operation.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/rdd/thread_context.hpp"
#include <iostream>
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// DynamicPruning.scala and PlanDynamicPruningFilters.scala, complete nodes/rule;
// DynamicPartitionPruningSuite.scala:758-818 and 1241-1280.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using PP = e::SparkPlan::Ptr;
using LP = c::LogicalPlan::Ptr;
template<class T> using Borrow = e::PlanningBorrow<const T>;
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> Borrow<T> cast(e::PlanningBorrow<U> node) {
    auto access = e::CurrentAccess::get(); return access.cast<const T>(node);
}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("required DPP refusal was not preserved");
}
class Strategy final : public e::SparkStrategy {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<Strategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Strategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkStrategy(access) {}
    mutable int calls = 0;
    mutable bool fail = false;
    Candidates apply(const LP &plan) const override {
        ++calls;
        if (fail) throw std::runtime_error("actual DPP planning failure");
        const auto answer = cast<c::ReturnAnswer>(plan);
        const auto input = answer ? answer->child() : plan;
        // The fixture has a real empty logical relation, no data computation.
        if (cast<c::LocalRelation>(input)) return {make<e::EmptyRelationExec>(input)};
        return {};
    }
};
class Planner final : public e::SparkPlanner {
    using GCArgs = std::tuple<cppgc::Member<const Strategy>>;
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {access.member(make<Strategy>())}; }
public:
    Planner(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanner(access), rule_(std::get<0>(args)) {}
    std::vector<StrategyPtr> strategies() const override { return {e::CurrentAccess::get().local(rule_)}; }
    Borrow<Strategy> strategy() const { return e::CurrentAccess::get().local(rule_); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanner::Trace(visitor); visitor->Trace(rule_); }
private:
    cppgc::Member<const Strategy> rule_;
};
class Session final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Planner>>;
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        return {c::qualify_native(c::NativeSQLConfLease::create()), access.member(make<Planner>())};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    std::shared_ptr<lemo::sql::internal::SQLConf> configuration() const { return fields_.get<0>().get().get(); }
    Borrow<Planner> planning() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return configuration(); }
    struct Scope final : ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf) : conf_(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope conf_;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(configuration()); }
    Borrow<c::Analyzer> analyzer() const override { throw std::logic_error("DPP must not re-analyze its build plan"); }
    Borrow<c::Optimizer> optimizer() const override { throw std::logic_error("DPP must not re-optimize its build plan"); }
    Borrow<e::SparkPlanner> planner() const override { return planning(); }
    LogicalRules plan_normalization_rules() const override { throw std::logic_error("DPP does not normalize cached data"); }
    LP use_cached_data(LP) const override { throw std::logic_error("DPP does not re-enter cache analysis"); }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LP) const override { throw std::logic_error("DPP input is already optimized"); }
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override { throw std::logic_error("unexpected analysis"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Planner>> fields_;
};
struct Inputs {
    Borrow<c::AttributeReference> key = make<c::AttributeReference>("probe", duckdb::LogicalType::BIGINT);
    Borrow<c::AttributeReference> build = make<c::AttributeReference>("build", duckdb::LogicalType::BIGINT);
    LP logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{build});
    PP physical = make<e::EmptyRelationExec>(logical);
    PP probe = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{key}));
    Borrow<c::DynamicPruningSubquery> pruning(bool only = false, c::ExprId id = c::ExprId(71)) const {
        return make<c::DynamicPruningSubquery>(key, logical, c::Expression::Children{build}, std::vector<int32_t>{0}, only, id);
    }
};
void logical_contracts() {
    Inputs input;
    auto node = input.pruning();
    check(node->resolved() && !node->nullable() && node->data_type() == duckdb::LogicalType::BOOLEAN &&
        node->children().size() == 1 && node->references().contains(*input.key) &&
        !node->references().contains(*input.build), "DPP retains its separate pruning and build scopes");
    check(node->has_own_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY), "DPP source tree pattern is required");
    auto copied = cast<c::DynamicPruningSubquery>(node->clone());
    check(copied && copied->expr_id() == node->expr_id() && copied->build_plan() == node->build_plan() &&
        copied->build_keys() == node->build_keys(), "DPP clone preserves its separate build metadata and identity");
    auto outer = cast<c::DynamicPruningSubquery>(node->with_new_outer_attrs({input.key->clone()}));
    check(outer && outer->child() == node->child(), "outer attribute refresh must not replace the pruning key");
    rejects<c::CatalystInternalError>([&] { node->with_new_outer_attrs({input.build}); });
    auto bad_index = make<c::DynamicPruningSubquery>(input.key, input.logical, c::Expression::Children{input.build},
        std::vector<int32_t>{1}, false);
    auto multi_index = make<c::DynamicPruningSubquery>(input.key, input.logical, c::Expression::Children{input.build},
        std::vector<int32_t>{0, 0}, false);
    auto foreign = make<c::DynamicPruningSubquery>(input.key, input.logical, c::Expression::Children{input.key},
        std::vector<int32_t>{0}, false);
    check(!bad_index->resolved() && !multi_index->resolved() && !foreign->resolved(), "DPP checks key index, arity and build reference domain");
    auto hint = std::make_shared<c::HintInfo>(); hint->strategy = c::BROADCAST;
    auto hinted = cast<c::DynamicPruningSubquery>(node->with_new_hint(hint));
    auto replacement = make<c::LocalRelation>(c::LogicalPlan::Attributes{input.build});
    auto rebound = cast<c::DynamicPruningSubquery>(hinted->with_new_plan(replacement));
    check(rebound->build_plan() == replacement && rebound->child() == node->child() &&
        rebound->expr_id() == node->expr_id() && rebound->hint() && *rebound->hint() == *hint,
        "DPP plan/hint replacement preserves key, identity and owned hint");
    auto literal_key = make<c::Literal>(duckdb::Value::BIGINT(1));
    auto multiple_build_keys = make<c::DynamicPruningSubquery>(literal_key, input.logical,
        c::Expression::Children{make<c::Literal>(duckdb::Value::INTEGER(0)), literal_key}, std::vector<int32_t>{1}, false);
    auto wrong_type = make<c::DynamicPruningSubquery>(make<c::Literal>(duckdb::Value::BOOLEAN(true)), input.logical,
        c::Expression::Children{literal_key}, std::vector<int32_t>{0}, false);
    check(multiple_build_keys->resolved() && !wrong_type->resolved(),
        "DPP compares the selected build-key type and permits other keys in the build tuple");
    auto canonical = cast<c::DynamicPruningSubquery>(node->canonicalized());
    check(canonical && canonical->expr_id() == c::ExprId(0), "DPP canonicalization clears expression identity");
}
void planning_branches() {
    Inputs input; auto session = make<Session>();
    auto rule = make<e::dynamicpruning::PlanDynamicPruningFilters>(session);
    const auto filter = [&](bool only, PP child) { return make<e::FilterExec>(input.pruning(only), child); };
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "false");
    auto disabled = filter(false, input.probe);
    check(rule->apply(disabled) == disabled && session->planning()->strategy()->calls == 0,
        "disabled DPP must not plan the build side");
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true");
    auto only = cast<e::FilterExec>(rule->apply(filter(true, input.probe)));
    auto only_marker = cast<c::DynamicPruningExpression>(only->condition());
    auto truth = cast<c::Literal>(only_marker->child());
    check(truth && truth->value().GetValue<bool>(), "non-reusable broadcast-only DPP becomes true");
    auto fallback = cast<e::FilterExec>(rule->apply(filter(false, input.probe)));
    auto marker = cast<c::DynamicPruningExpression>(fallback->condition());
    auto in = cast<c::InSubquery>(marker->child());
    auto aggregate = in ? cast<c::Aggregate>(in->query()->plan()) : Borrow<c::Aggregate>{};
    check(aggregate && in->values().size() == 1 && in->values()[0] == input.key && in->query()->num_cols() == 1 &&
        aggregate->grouping_expressions().size() == 1 && aggregate->aggregate_expressions().size() == 1 &&
        aggregate->grouping_expressions()[0] == aggregate->aggregate_expressions()[0] && aggregate->child() == input.logical,
        "independent DPP fallback constructs the source Aggregate/Alias/ListQuery for PlanSubqueries");
    for (auto side : {c::BuildLeft, c::BuildRight}) {
        auto left = side == c::BuildLeft ? input.physical : input.probe;
        auto right = side == c::BuildRight ? input.physical : input.probe;
        auto join = make<e::joins::BroadcastHashJoinExec>(c::Expression::Children{left->output()[0]},
            c::Expression::Children{right->output()[0]}, make<c::Inner>(), side,
            std::optional<c::Expression::Ptr>{}, left, right);
        auto reused = cast<e::FilterExec>(rule->apply(filter(false, join)));
        auto predicate = cast<c::DynamicPruningExpression>(reused->condition());
        auto values = cast<e::InSubqueryExec>(predicate->child());
        auto subquery = values ? cast<e::SubqueryBroadcastExec>(values->plan()) : Borrow<e::SubqueryBroadcastExec>{};
        check(subquery && values->expr_id() == c::ExprId(71) && values->is_dynamic_pruning() &&
            subquery->indices() == std::vector<int32_t>{0} && cast<e::exchange::BroadcastExchangeExec>(subquery->child()),
            "DPP reuses either legal broadcast build side with original key indices and ExprId");
    }
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "false");
    const auto planning_calls = session->planning()->strategy()->calls;
    auto no_reuse = cast<e::FilterExec>(rule->apply(filter(true, input.probe)));
    auto no_reuse_marker = cast<c::DynamicPruningExpression>(no_reuse->condition());
    check(cast<c::Literal>(no_reuse_marker->child())->value().GetValue<bool>() &&
        session->planning()->strategy()->calls == planning_calls,
        "disabled Exchange reuse keeps the broadcast-only fallback without planning the build side");
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "true");
    session->planning()->strategy()->fail = true;
    bool failed = false;
    try { (void)rule->apply(filter(true, input.probe)); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "actual DPP planning failure"; }
    check(failed, "DPP must propagate actual build planning failures");
}
void retained_graph() {
    e::PlanningHeapHost host;
    auto root = host.export_root([](e::PlanningOwnerAccess &) {
        Inputs input; return input.pruning();
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto node = access.borrow(root);
        check(node->resolved() && node->build_keys()[0]->references().subset_of(node->build_plan()->output_set()),
            "DPP Member fields retain pruning key, build LP and build keys across collection");
    });
    root.reset(); host.collect(); host.close();
}
}

TEST(SparkPlanDynamicPruningFilters, LogicalContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        logical_contracts();
    });
}

TEST(SparkPlanDynamicPruningFilters, PlanningBranches) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        planning_branches();
    });
}

TEST(SparkPlanDynamicPruningFilters, RetainedGraph) {
    retained_graph();
}

namespace {
template<class Inspect> void logical_dpp(Inspect inspect) {
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto root=lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto conf=lemo::sql::internal::SQLConf::create_native_safe();
        lemo::sql::internal::SQLConf::ExistingScope scope(conf);
        duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
        inspect(conf,connection);
    });
}
LP hive_pruning_leaf(Borrow<c::AttributeReference> key, c::Statistics stats = c::Statistics(10000)) {
    const c::PlanSchema schema{{{key->name(), key->data_type(), key->nullable(), {}, key->type_annotations()}}};
    const c::CatalogTable table(c::TableIdentifier("pruning","db","spark_catalog"),
        c::CatalogTableType::EXTERNAL,c::CatalogStorageFormat{},schema,std::string("hive"),
        {key->name()}, {},"",0,0,"",{},{},{},{},{},{},false,true,{},{});
    return make<c::HiveTableRelation>(table,c::LogicalPlan::Attributes{},c::LogicalPlan::Attributes{key},
        std::optional<c::Statistics>{std::move(stats)});
}
class UnexpectedGroupOptimization final : public c::Rule<c::LogicalPlan> {
    struct GCArgs {}; friend struct c::NodeFactory<UnexpectedGroupOptimization>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    UnexpectedGroupOptimization(e::PlanningOwnerAccess &access,GCArgs &&) noexcept
        : Rule(access,"unexpected group-filter optimizer") {}
    Ptr apply(const Ptr &) const override { throw std::logic_error("nonmatching input invoked group-filter optimizer"); }
};
}

TEST(SparkPlanDynamicPruningFilters, DistinctCountsAndFallbackMustBeatPreparationCost) {
    logical_dpp([](const auto &conf, auto &connection) {
        conf->set_conf_string("spark.sql.exchange.reuse", "false");
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "false");
        Inputs input;
        c::StatisticsOptions stats;
        stats.cbo_enabled = true;
        auto rule = make<e::dynamicpruning::PartitionPruning>(stats);
        lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({input.key, input.build}));
        auto equality = compiler.bind_equality(make<c::EqualTo>(input.key, input.build));
        auto selective = compiler.bind_comparison(make<c::GreaterThan>(
            input.build, make<c::Literal>(duckdb::Value::BIGINT(0))));
        c::ColumnStat column;
        column.distinct_count = 25;
        column.null_count = 0;
        auto dimension = hive_pruning_leaf(input.build,
            c::Statistics(5000, c::BigInt(100), c::AttributeMap<c::ColumnStat>({{input.build, column}})));
        auto build = make<c::Filter>(selective, dimension);
        const auto filtered = build->stats(stats).attribute_stats.get(*input.build);
        ASSERT_TRUE(filtered && filtered->distinct_count == 25);
        const auto inserts = [&](int probe_distinct, bool use_stats, const char *fallback) {
            conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.useStats", use_stats ? "true" : "false");
            conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio", fallback);
            auto scan = hive_pruning_leaf(input.key);
            if (probe_distinct > 0) {
                c::ColumnStat probe;
                probe.distinct_count = probe_distinct;
                scan = hive_pruning_leaf(input.key,
                    c::Statistics(10000, c::BigInt(200), c::AttributeMap<c::ColumnStat>({{input.key, probe}})));
            }
            auto joined = make<c::Join>(scan, build, make<c::Inner>(), std::optional<c::Expression::Ptr>{equality});
            auto result = cast<c::Join>(rule->apply(joined));
            auto filter = cast<c::Filter>(result->left());
            if (!filter) return false;
            auto marker = cast<c::DynamicPruningSubquery>(filter->condition());
            return marker && !marker->only_in_broadcast();
        };
        // Probe 10,000 bytes, preparation 5,000. NDV 100 vs 25 saves 7,500.
        EXPECT_TRUE(inserts(100, true, "0.25"));
        EXPECT_FALSE(inserts(100, false, "0.25"));
        EXPECT_FALSE(inserts(50, true, "0.75"));
        EXPECT_FALSE(inserts(0, true, "0.5"));
        EXPECT_TRUE(inserts(0, true, "0.51"));
        EXPECT_TRUE(inserts(25, true, "0.75"));
        EXPECT_FALSE(inserts(10, true, "0.25"));
    });
}

TEST(SparkPlanDynamicPruningFilters, LogicalPartitionPruningInsertsOnlyAtLegalScanBoundary) {
    logical_dpp([](const auto &conf,auto &connection) {
        Inputs input;
        auto scan=hive_pruning_leaf(input.key);
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({input.key,input.build}));
        auto equality=compiler.bind_equality(make<c::EqualTo>(input.key,input.build));
        auto selective=compiler.bind_comparison(make<c::GreaterThan>(input.build,make<c::Literal>(duckdb::Value::BIGINT(0))));
        auto build=make<c::Filter>(selective,input.logical);
        auto joined=make<c::Join>(scan,build,make<c::Inner>(),std::optional<c::Expression::Ptr>{equality});
        auto rule=make<e::dynamicpruning::PartitionPruning>();
        EXPECT_THROW(rule->apply({}),std::invalid_argument);
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled","false");
        EXPECT_EQ(rule->apply(joined),joined);
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled","true");
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.useStats","false");
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly","false");
        conf->set_conf_string("spark.sql.exchange.reuse","false");
        EXPECT_EQ(e::dynamicpruning::PartitionPruning::get_filterable_table_scan(input.key,scan),std::optional<LP>{scan});
        EXPECT_FALSE(e::dynamicpruning::PartitionPruning::get_filterable_table_scan(input.build,scan));
        auto result=cast<c::Join>(rule->apply(joined)); ASSERT_TRUE(result);
        auto filter=cast<c::Filter>(result->left()); ASSERT_TRUE(filter);
        auto marker=cast<c::DynamicPruningSubquery>(filter->condition()); ASSERT_TRUE(marker);
        EXPECT_EQ(filter->child(),scan); EXPECT_EQ(result->right(),build);
        EXPECT_EQ(marker->pruning_key(),input.key); EXPECT_EQ(marker->build_plan(),build);
        EXPECT_EQ(marker->build_keys(),(c::Expression::Children{input.build}));
        EXPECT_EQ(marker->broadcast_key_indices(),(std::vector<int32_t>{0}));
        EXPECT_FALSE(marker->only_in_broadcast()); EXPECT_TRUE(marker->resolved());
        EXPECT_TRUE(rule->apply(result)->fast_equals(*result));
        auto correlated=make<c::Subquery>(joined,true);
        EXPECT_EQ(rule->apply(correlated),correlated);
        auto outer=make<c::Join>(scan,build,make<c::LeftOuter>(),std::optional<c::Expression::Ptr>{equality});
        EXPECT_TRUE(rule->apply(outer)->fast_equals(*outer));
    });
}

TEST(SparkPlanDynamicPruningFilters, SkipOnlyPruningWhenNestedJoinKeyAnnotationsDiffer) {
    logical_dpp([](const auto &conf, auto &connection) {
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true");
        conf->set_conf_string("spark.sql.exchange.reuse", "true");
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "true");
        const auto list = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
        const auto key = make<c::AttributeReference>("probe", list);
        const auto scan = hive_pruning_leaf(key);
        const auto rule = make<e::dynamicpruning::PartitionPruning>();
        for (bool contains_null : {true, false}) {
            const auto build = make<c::AttributeReference>("build", list)->with_type_annotations(
                c::TypeAnnotations::collection(list, contains_null));
            const auto score = make<c::AttributeReference>("score", duckdb::LogicalType::BIGINT);
            lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({key, build, score}));
            const auto equality = compiler.bind_equality(make<c::EqualTo>(key, build));
            const auto selective = compiler.bind_comparison(make<c::GreaterThan>(score,
                make<c::Literal>(duckdb::Value::BIGINT(0))));
            const auto filtered = make<c::Filter>(selective,
                make<c::LocalRelation>(c::LogicalPlan::Attributes{build, score}));
            const auto joined = make<c::Join>(scan, filtered, make<c::Inner>(), std::optional<c::Expression::Ptr>{equality});
            ASSERT_TRUE(joined->resolved());
            const auto result = cast<c::Join>(rule->apply(joined));
            ASSERT_TRUE(result);
            EXPECT_TRUE(result->resolved());
            EXPECT_EQ(result->right(), filtered);
            if (contains_null) {
                const auto filter = cast<c::Filter>(result->left());
                ASSERT_TRUE(filter);
                EXPECT_TRUE(cast<c::DynamicPruningSubquery>(filter->condition()));
            } else {
                EXPECT_EQ(result->left(), scan);
                EXPECT_TRUE(result->fast_equals(*joined));
            }
        }
    });
}

TEST(SparkPlanDynamicPruningFilters, LogicalCleanupPreservesUsefulScanPruningAndDropsRedundantMarkers) {
    logical_dpp([](const auto &conf,auto &connection) {
        Inputs input; auto scan=hive_pruning_leaf(input.key);
        auto rule=make<e::dynamicpruning::CleanupDynamicPruningFilters>();
        EXPECT_THROW(rule->apply({}),std::invalid_argument);
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled","false");
        auto original=make<c::Filter>(input.pruning(),scan);
        EXPECT_EQ(rule->apply(original),original);
        conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled","true");
        auto useful=cast<c::Filter>(rule->apply(original)); ASSERT_TRUE(useful);
        EXPECT_EQ(useful->condition(),original->condition()); EXPECT_EQ(useful->child(),scan);
        auto unsupported=make<c::Filter>(input.pruning(),make<c::LocalRelation>(c::LogicalPlan::Attributes{input.key}));
        auto removed=cast<c::Filter>(rule->apply(unsupported)); ASSERT_TRUE(removed);
        EXPECT_TRUE(removed->condition()->fast_equals(*c::Literal::true_literal()));
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({input.key}));
        auto fixed=compiler.bind_equality(make<c::EqualTo>(input.key,make<c::Literal>(duckdb::Value::BIGINT(7))));
        auto redundant=make<c::Filter>(make<c::And>(fixed,input.pruning()),scan);
        auto cleaned=cast<c::Filter>(rule->apply(redundant)); ASSERT_TRUE(cleaned);
        auto conjunction=cast<c::And>(cleaned->condition()); ASSERT_TRUE(conjunction);
        EXPECT_EQ(conjunction->left(),fixed);
        EXPECT_TRUE(conjunction->right()->fast_equals(*c::Literal::true_literal()));
        auto constant=make<c::DynamicPruningSubquery>(make<c::Literal>(duckdb::Value::BIGINT(1)),
            input.logical,c::Expression::Children{input.build},std::vector<int32_t>{0},false);
        auto constant_result=cast<c::Filter>(rule->apply(make<c::Filter>(constant,scan))); ASSERT_TRUE(constant_result);
        EXPECT_TRUE(constant_result->condition()->fast_equals(*c::Literal::true_literal()));
    });
}

TEST(SparkPlanDynamicPruningFilters, RowLevelGroupFilteringRequiresOptimizerAndLeavesOtherPlansAlone) {
    logical_dpp([](const auto &,auto &) {
        using Rule=e::dynamicpruning::RowLevelOperationRuntimeGroupFiltering;
        EXPECT_THROW(make<Rule>(Borrow<c::Rule<c::LogicalPlan>>{},c::PredicateSubqueryRewriteOptions{}),std::invalid_argument);
        auto rule=make<Rule>(make<UnexpectedGroupOptimization>(),c::PredicateSubqueryRewriteOptions{});
        EXPECT_THROW(rule->apply({}),std::invalid_argument);
        Inputs input;
        EXPECT_EQ(rule->apply(input.logical),input.logical);
        auto ordinary=make<c::Filter>(make<c::IsNotNull>(input.build),input.logical);
        EXPECT_EQ(rule->apply(ordinary),ordinary);
    });
}

namespace {
using GroupCommand = c::connector::RowLevelOperation::Command;
c::PlanSchema group_schema() { return {{{"key", duckdb::LogicalType::BIGINT, true, {}, {}}}}; }
class GroupTable final : public c::Table, public c::SupportsRowLevelOperations {
    struct GCArgs {}; friend struct c::NodeFactory<GroupTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    GroupTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Table(access) {}
    std::string name() const override { return "group-target"; }
    c::PlanSchema schema() const override { return group_schema(); }
    std::set<c::TableCapability> capabilities() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { c::Table::Trace(v); c::SupportsRowLevelOperations::Trace(v); }
    c::connector::RowLevelOperationBuilder::Ptr new_row_level_operation_builder(c::connector::RowLevelOperationInfo::Ptr) const override {
        throw std::logic_error("metadata rule must not build another operation");
    }
};
class GroupOperation final : public c::connector::RowLevelOperation {
    struct GCArgs { Command command; cppgc::Member<const c::ScanBuilder> builder; }; friend struct c::NodeFactory<GroupOperation>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Command command, Borrow<c::ScanBuilder> builder = {}) { return {command, access.member(builder)}; }
public:
    GroupOperation(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : RowLevelOperation(access), command_(args.command), builder_(args.builder) {}
    Command command() const override { return command_; }
    Borrow<c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &) const override {
        ++factory_calls;
        if (null_builder) return {};
        if (builder_) return e::CurrentAccess::get().local(builder_);
        throw std::logic_error("metadata rule must not build an operation scan");
    }
    void Trace(cppgc::Visitor *visitor) const override { RowLevelOperation::Trace(visitor); visitor->Trace(builder_); }
    mutable int factory_calls = 0;
    mutable bool null_builder = false;
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr) const override {
        throw std::logic_error("metadata rule must not build a writer");
    }
private:
    Command command_;
    cppgc::Member<const c::ScanBuilder> builder_;
};
class GroupScan final : public c::SupportsRuntimeV2Filtering {
    struct GCArgs { cppgc::Member<const c::connector::NamedReference> key; bool empty; };
    friend struct c::NodeFactory<GroupScan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, bool empty = false) {
        return {access.member(make<c::connector::FieldReference>(std::vector<std::string>{"key"})), empty};
    }
public:
    GroupScan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SupportsRuntimeV2Filtering(access), key_(args.key), empty_(args.empty) {}
    c::PlanSchema read_schema() const override { return group_schema(); }
    References filter_attributes() const override {
        return empty_ ? References{} : References{e::CurrentAccess::get().local(key_)};
    }
    void filter(const Predicates &) const override { throw std::logic_error("logical rule must not apply a runtime filter"); }
    void Trace(cppgc::Visitor *v) const override { c::Scan::Trace(v); v->Trace(key_); }
private:
    cppgc::Member<const c::connector::NamedReference> key_;
    bool empty_;
};
class GroupScanBuilder final : public c::ScanBuilder, public c::SupportsPushDownV2Filters {
    struct GCArgs { cppgc::Member<const c::Scan> scan; };
    friend struct c::NodeFactory<GroupScanBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {access.member(make<GroupScan>())}; }
public:
    GroupScanBuilder(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::ScanBuilder(access), scan_(args.scan) {}
    Borrow<c::Scan> build() const override { ++build_calls; return null_scan ? Borrow<c::Scan>{} : e::CurrentAccess::get().local(scan_); }
    Predicates push_predicates(const Predicates &predicates) const override { ++push_calls; return accept_filters ? Predicates{} : predicates; }
    Predicates pushed_predicates() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { c::ScanBuilder::Trace(visitor); c::SupportsPushDownV2Filters::Trace(visitor); visitor->Trace(scan_); }
    mutable bool accept_filters = false;
    mutable int push_calls = 0;
    mutable int build_calls = 0;
    mutable bool null_scan = false;
private:
    cppgc::Member<const c::Scan> scan_;
};
class ObserveGroupOptimization final : public c::Rule<c::LogicalPlan> {
    struct GCArgs {}; friend struct c::NodeFactory<ObserveGroupOptimization>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    ObserveGroupOptimization(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Rule(access, "observe group subquery input") {}
    Ptr apply(const Ptr &plan) const override {
        ++calls;
        input_ = e::CurrentAccess::get().member(plan);
        return plan; // Component observer; no optimizer semantics are simulated.
    }
    Ptr input() const { return e::CurrentAccess::get().local(input_); }
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v); v->Trace(input_); }
    mutable int calls = 0;
private:
    mutable cppgc::Member<const c::LogicalPlan> input_;
};
struct GroupInput {
    Borrow<c::AttributeReference> table_key, read_key;
    Borrow<GroupTable> original_table;
    Borrow<GroupOperation> operation;
    Borrow<c::DataSourceRelation> original, target;
    Borrow<c::DataSourceScanRelation> read;
    GroupInput(GroupCommand command, bool empty_keys = false, const std::string &read_name = "key", Borrow<c::ScanBuilder> builder = {}) {
        table_key = make<c::AttributeReference>("key", duckdb::LogicalType::BIGINT);
        read_key = command == GroupCommand::UPDATE ? make<c::AttributeReference>(read_name, duckdb::LogicalType::BIGINT) : table_key;
        original_table = make<GroupTable>();
        original = make<c::DataSourceRelation>(original_table, c::LogicalPlan::Attributes{table_key});
        operation = make<GroupOperation>(command, builder);
        auto operation_table = make<c::connector::RowLevelOperationTable>(original_table, operation);
        target = make<c::DataSourceRelation>(operation_table, c::LogicalPlan::Attributes{table_key});
        const auto read_relation = make<c::DataSourceRelation>(operation_table, c::LogicalPlan::Attributes{read_key});
        read = make<c::DataSourceScanRelation>(read_relation, make<GroupScan>(empty_keys), c::LogicalPlan::Attributes{read_key});
    }
    Borrow<c::ReplaceData> replace(std::optional<c::Expression::Ptr> condition) const {
        const auto operation = make<c::Alias>(make<c::Literal>(duckdb::Value::INTEGER(c::RowDeltaUtils::WRITE_OPERATION)),
            c::RowDeltaUtils::OPERATION_COLUMN);
        const auto query = make<c::Project>(c::Project::ProjectList{operation, read_key}, read);
        return make<c::ReplaceData>(target, c::Literal::true_literal(), query, original,
            c::ReplaceDataProjections{c::ProjectingInternalRow(group_schema(), {1}), {}}, condition);
    }
};
}

TEST(SparkPlanDynamicPruningFilters, RowLevelPruningReadsOriginalTableAndFreshensBuildAttributes) {
    logical_dpp([](const auto &conf, auto &connection) {
        conf->set_conf_string("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled", "true");
        for (const auto command : {GroupCommand::DELETE, GroupCommand::UPDATE}) {
            GroupInput input(command);
            const auto original = input.replace(make<c::IsNotNull>(input.table_key));
            ASSERT_TRUE(original->resolved());
            const auto optimizer = make<ObserveGroupOptimization>();
            const auto rule = make<e::dynamicpruning::RowLevelOperationRuntimeGroupFiltering>(optimizer, c::PredicateSubqueryRewriteOptions{});
            const auto result = cast<c::ReplaceData>(rule->apply(original)); ASSERT_TRUE(result);
            EXPECT_EQ(result->table(), input.target);
            EXPECT_EQ(result->original_table(), input.original);
            EXPECT_EQ(result->group_filter_condition(), original->group_filter_condition());
            EXPECT_EQ(optimizer->calls, 1);
            EXPECT_EQ(result->query(), optimizer->input());
            const auto project = cast<c::Project>(result->query()); ASSERT_TRUE(project);
            const auto filter = cast<c::Filter>(project->child()); ASSERT_TRUE(filter);
            EXPECT_EQ(filter->child(), input.read);
            const auto marker = cast<c::DynamicPruningExpression>(filter->condition()); ASSERT_TRUE(marker);
            const auto membership = cast<c::InSubquery>(marker->child()); ASSERT_TRUE(membership);
            ASSERT_EQ(membership->values().size(), 1U);
            EXPECT_EQ(membership->values()[0], input.read_key);
            const auto aggregate = cast<c::Aggregate>(membership->query()->plan()); ASSERT_TRUE(aggregate);
            ASSERT_EQ(aggregate->grouping_expressions().size(), 1U);
            const auto matching = cast<c::Filter>(aggregate->child()); ASSERT_TRUE(matching);
            const auto batch = cast<c::DataSourceRelation>(matching->child()); ASSERT_TRUE(batch);
            EXPECT_EQ(batch->table(), input.original_table);
            ASSERT_EQ(batch->output().size(), 1U);
            const auto fresh = batch->output()[0];
            EXPECT_NE(fresh->expr_id(), input.table_key->expr_id());
            EXPECT_NE(fresh->expr_id(), input.read_key->expr_id());
            EXPECT_EQ(aggregate->grouping_expressions()[0], fresh);
            ASSERT_EQ(aggregate->output().size(), 1U);
            EXPECT_EQ(aggregate->output()[0]->expr_id(), fresh->expr_id());
            const auto predicate = cast<c::IsNotNull>(matching->condition()); ASSERT_TRUE(predicate);
            const auto predicate_key = cast<c::AttributeReference>(predicate->child()); ASSERT_TRUE(predicate_key);
            EXPECT_EQ(predicate_key->expr_id(), fresh->expr_id());
            // The observer does not run OptimizeSubqueries/native binding.
            // Qualify the new IN through the real adapter before claiming a
            // resolved output; the logical rewrite alone does not grant it.
            lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({input.read_key}));
            const auto bound = compiler.bind_in_subquery(membership);
            const auto bound_filter = make<c::Filter>(make<c::DynamicPruningExpression>(bound), input.read);
            const auto bound_project = make<c::Project>(project->project_list().to_vector(), bound_filter);
            EXPECT_TRUE(result->with_new_query(bound_project)->resolved());
        }
    });
}

TEST(SparkPlanDynamicPruningFilters, RowLevelPruningGatesDoNotInvokeOptimizerOrRuntimeScan) {
    logical_dpp([](const auto &conf, auto &) {
        const auto optimizer = make<UnexpectedGroupOptimization>();
        const auto rule = make<e::dynamicpruning::RowLevelOperationRuntimeGroupFiltering>(optimizer, c::PredicateSubqueryRewriteOptions{});
        GroupInput input(GroupCommand::DELETE);
        const auto absent = input.replace({});
        EXPECT_EQ(rule->apply(absent), absent);
        const auto all_groups = input.replace(c::Literal::true_literal());
        EXPECT_EQ(rule->apply(all_groups), all_groups);
        conf->set_conf_string("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled", "false");
        const auto disabled = input.replace(make<c::IsNotNull>(input.table_key));
        EXPECT_EQ(rule->apply(disabled), disabled);
        conf->set_conf_string("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled", "true");
        GroupInput no_keys(GroupCommand::DELETE, true);
        const auto empty = no_keys.replace(make<c::IsNotNull>(no_keys.table_key));
        EXPECT_EQ(rule->apply(empty), empty);
    });
}

TEST(SparkPlanDynamicPruningFilters, RowLevelUpdateRejectsUnmappedOriginalAttribute) {
    logical_dpp([](const auto &conf, auto &) {
        conf->set_conf_string("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled", "true");
        GroupInput input(GroupCommand::UPDATE, false, "different");
        const auto rule = make<e::dynamicpruning::RowLevelOperationRuntimeGroupFiltering>(
            make<UnexpectedGroupOptimization>(), c::PredicateSubqueryRewriteOptions{});
        const auto original = input.replace(make<c::IsNotNull>(input.table_key));
        std::string condition;
        try { (void)rule->apply(original); }
        catch (const c::AnalysisException &error) { condition = error.condition; }
        EXPECT_EQ(condition, "_LEGACY_ERROR_TEMP_3075");
    });
}

TEST(SparkPlanDynamicPruningFilters, MergeGroupFilterRewritesPulledExistsBeforeBuildingMembership) {
    logical_dpp([](const auto &conf, auto &connection) {
        conf->set_conf_string("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled", "true");
        GroupInput input(GroupCommand::MERGE);
        const auto build_key = make<c::AttributeReference>("build", duckdb::LogicalType::BIGINT);
        const auto build = make<c::LocalRelation>(c::LogicalPlan::Attributes{build_key});
        lemo::CatalystExpressionCompiler comparisons(connection, c::AttributeSeq({input.table_key, build_key}));
        const auto equality = comparisons.bind_equality(make<c::EqualTo>(input.table_key, build_key));
        const auto exists = make<c::Exists>(build, c::Expression::Children{input.table_key},
            c::ExprId::new_expr_id(), c::Expression::Children{equality});
        const auto original = input.replace(exists);
        ASSERT_TRUE(original->resolved());
        const auto optimizer = make<ObserveGroupOptimization>();
        const auto rule = make<e::dynamicpruning::RowLevelOperationRuntimeGroupFiltering>(optimizer,
            c::PredicateSubqueryRewriteOptions{});
        const auto result = cast<c::ReplaceData>(rule->apply(original)); ASSERT_TRUE(result);
        const auto project = cast<c::Project>(result->query()); ASSERT_TRUE(project);
        const auto filter = cast<c::Filter>(project->child()); ASSERT_TRUE(filter);
        const auto marker = cast<c::DynamicPruningExpression>(filter->condition()); ASSERT_TRUE(marker);
        const auto membership = cast<c::InSubquery>(marker->child()); ASSERT_TRUE(membership);
        const auto aggregate = cast<c::Aggregate>(membership->query()->plan()); ASSERT_TRUE(aggregate);
        const auto matching = cast<c::Project>(aggregate->child()); ASSERT_TRUE(matching);
        const auto join = cast<c::Join>(matching->child()); ASSERT_TRUE(join);
        EXPECT_TRUE(cast<c::LeftSemi>(join->join_type()));
        EXPECT_EQ(join->right(), build);
        const auto batch = cast<c::DataSourceRelation>(join->left()); ASSERT_TRUE(batch);
        EXPECT_EQ(batch->table(), input.original_table);
        ASSERT_TRUE(join->condition());
        const auto rewritten = cast<c::EqualTo>(*join->condition()); ASSERT_TRUE(rewritten);
        const auto key = cast<c::AttributeReference>(rewritten->left()); ASSERT_TRUE(key);
        EXPECT_NE(key->expr_id(), input.table_key->expr_id());
        EXPECT_EQ(key->expr_id(), batch->output()[0]->expr_id());
        EXPECT_EQ(rewritten->right(), build_key);
        EXPECT_TRUE(aggregate->grouping_expressions()[0]->fast_equals(*batch->output()[0]));
        EXPECT_EQ(optimizer->calls, 1);
        EXPECT_EQ(optimizer->input(), result->query());
        // Binding is a separate real native adapter step, as in DELETE/UPDATE.
        lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({input.read_key}));
        const auto bound = compiler.bind_in_subquery(membership);
        const auto bound_filter = make<c::Filter>(make<c::DynamicPruningExpression>(bound), input.read);
        const auto bound_project = make<c::Project>(project->project_list().to_vector(), bound_filter);
        EXPECT_TRUE(result->with_new_query(bound_project)->resolved());
    });
}

TEST(SparkPlanDynamicPruningFilters, GroupBasedReadMatchingCountsOccurrencesAndRequiresSharedScan) {
    logical_dpp([](const auto &, auto &) {
        for (const auto command : {GroupCommand::DELETE, GroupCommand::UPDATE, GroupCommand::MERGE}) {
            GroupInput input(command);
            const auto original = input.replace(make<c::IsNotNull>(input.table_key));
            const auto single = c::GroupBasedRowLevelOperation::unapply(original);
            ASSERT_TRUE(single);
            EXPECT_EQ(single->command, original);
            EXPECT_EQ(single->read_relation, input.read);
            const auto no_read = original->with_new_query(make<c::LocalRelation>(original->query()->output()));
            EXPECT_FALSE(c::GroupBasedRowLevelOperation::unapply(no_read));
            const auto repeated = original->with_new_query(make<c::Union>(c::LogicalPlan::Children{
                original->query(), original->query()}));
            if (command == GroupCommand::UPDATE) {
                const auto accepted = c::GroupBasedRowLevelOperation::unapply(repeated);
                ASSERT_TRUE(accepted);
                EXPECT_EQ(accepted->read_relation, input.read);
            } else {
                std::string condition, allow_multiple;
                try { (void)c::GroupBasedRowLevelOperation::unapply(repeated); }
                catch (const c::AnalysisException &error) {
                    condition = error.condition; allow_multiple = error.parameters.at("allowMultipleReads");
                }
                EXPECT_EQ(condition, "_LEGACY_ERROR_TEMP_3056");
                EXPECT_EQ(allow_multiple, "false");
            }
        }
        GroupInput update(GroupCommand::UPDATE);
        const auto original = update.replace(make<c::IsNotNull>(update.table_key));
        const auto project = cast<c::Project>(original->query()); ASSERT_TRUE(project);
        const auto second_scan = make<c::DataSourceScanRelation>(update.read->relation(), make<GroupScan>(),
            c::LogicalPlan::Attributes{update.read_key});
        const auto second_query = make<c::Project>(project->project_list().to_vector(), second_scan);
        const auto unplanned = make<c::Project>(project->project_list().to_vector(), update.read->relation());
        const auto unplanned_pair = original->with_new_query(make<c::Union>(c::LogicalPlan::Children{unplanned, unplanned}));
        EXPECT_TRUE(c::GroupBasedRowLevelOperation::unapply(unplanned_pair));
        const std::vector<c::LogicalPlan::Children> invalid_reads{
            {original->query(), second_query}, {original->query(), unplanned},
            {original->query(), original->query(), original->query()}};
        for (const auto &reads : invalid_reads) {
            const auto invalid = original->with_new_query(make<c::Union>(reads));
            std::string condition, allow_multiple;
            try { (void)c::GroupBasedRowLevelOperation::unapply(invalid); }
            catch (const c::AnalysisException &error) {
                condition = error.condition; allow_multiple = error.parameters.at("allowMultipleReads");
            }
            EXPECT_EQ(condition, "_LEGACY_ERROR_TEMP_3056");
            EXPECT_EQ(allow_multiple, "true");
        }
    });
}


TEST(SparkPlanDynamicPruningFilters, GroupScanPlanningSkipsAlreadyPlannedReadsAndPropagatesBuilderFailure) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto rule = make<e::datasources::v2::GroupBasedRowLevelOperationScanPlanning>();
        EXPECT_THROW(rule->apply({}), std::invalid_argument);
        const auto unrelated = make<c::OneRowRelation>();
        EXPECT_EQ(rule->apply(unrelated), unrelated);
        GroupInput input(GroupCommand::UPDATE);
        const auto planned = input.replace(std::nullopt);
        EXPECT_EQ(rule->apply(planned), planned);
        const auto query = planned->query()->transform_down([&](const c::LogicalPlan::Ptr &node)
                -> std::optional<c::LogicalPlan::Ptr> {
            return node == input.read ? std::optional<c::LogicalPlan::Ptr>(input.read->relation()) : std::nullopt;
        });
        const auto unplanned = cast<c::ReplaceData>(planned->with_new_query(query));
        ASSERT_TRUE(unplanned);
        try {
            rule->apply(unplanned);
            FAIL() << "operation builder failure was swallowed";
        } catch (const std::logic_error &error) {
            EXPECT_EQ(std::string(error.what()), "metadata rule must not build an operation scan");
        }
        EXPECT_EQ(planned->query()->children()[0], input.read);
        EXPECT_EQ(unplanned->query(), query);
    });
}


TEST(SparkPlanDynamicPruningFilters, GroupScanPlanningBuildsOneScanForTwoUpdateReadOccurrences) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto builder = make<GroupScanBuilder>();
        GroupInput input(GroupCommand::UPDATE, false, "key", builder);
        const auto original = input.replace(std::nullopt);
        const auto project = cast<c::Project>(original->query()); ASSERT_TRUE(project);
        const auto first = make<c::Project>(project->project_list().to_vector(), input.read->relation());
        const auto second_key = make<c::AttributeReference>("key", duckdb::LogicalType::BIGINT);
        const auto second_relation = make<c::DataSourceRelation>(input.target->table(), c::LogicalPlan::Attributes{second_key});
        const auto second = make<c::Project>(c::Project::ProjectList{project->project_list()[0], second_key}, second_relation);
        const auto pair = cast<c::ReplaceData>(original->with_new_query(make<c::Union>(c::LogicalPlan::Children{first, second})));
        ASSERT_TRUE(pair);
        const auto rule = make<e::datasources::v2::GroupBasedRowLevelOperationScanPlanning>();
        const auto planned = cast<c::ReplaceData>(rule->apply(pair)); ASSERT_TRUE(planned);
        const auto left = cast<c::DataSourceScanRelation>(planned->query()->children()[0]->children()[0]);
        const auto right = cast<c::DataSourceScanRelation>(planned->query()->children()[1]->children()[0]);
        ASSERT_TRUE(left); ASSERT_TRUE(right);
        EXPECT_EQ(input.operation->factory_calls, 1);
        EXPECT_EQ(builder->build_calls, 1);
        EXPECT_EQ(left->scan(), right->scan());
        EXPECT_EQ(left->output()[0]->expr_id(), input.read_key->expr_id());
        EXPECT_EQ(right->output()[0]->expr_id(), second_key->expr_id());
        EXPECT_NE(left->output()[0]->expr_id(), right->output()[0]->expr_id());
        builder->null_scan = true;
        EXPECT_THROW(rule->apply(pair), std::logic_error);
        input.operation->null_builder = true;
        EXPECT_THROW(rule->apply(pair), std::logic_error);
        EXPECT_EQ(pair->query()->children()[0], first);
        EXPECT_EQ(pair->query()->children()[1], second);
    });
}


TEST(SparkPlanDynamicPruningFilters, GroupScanRejectsNondeterministicConditionBeforeProviderAcquisition) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto builder = make<GroupScanBuilder>();
        GroupInput input(GroupCommand::DELETE, false, "key", builder);
        const auto original = input.replace(std::nullopt);
        const auto project = cast<c::Project>(original->query()); ASSERT_TRUE(project);
        const auto query = make<c::Project>(project->project_list().to_vector(), input.read->relation());
        const auto random = make<c::Rand>(make<c::Literal>(duckdb::Value::BIGINT(7)));
        const auto condition = make<c::IsNotNull>(random);
        ASSERT_FALSE(condition->deterministic());
        const auto rejected = make<c::ReplaceData>(input.target, condition, query, input.original,
            original->projections(), std::nullopt);
        const auto rule = make<e::datasources::v2::GroupBasedRowLevelOperationScanPlanning>();
        try {
            rule->apply(rejected);
            FAIL() << "nondeterministic row-level condition accepted";
        } catch (const std::logic_error &error) {
            EXPECT_EQ(std::string(error.what()), "row-level operation conditions must be deterministic");
        }
        EXPECT_EQ(input.operation->factory_calls, 0);
        EXPECT_EQ(builder->build_calls, 0);
        EXPECT_EQ(rejected->condition(), condition);
        const auto accepted = rule->apply(original->with_new_query(query));
        EXPECT_TRUE(accepted);
        EXPECT_EQ(input.operation->factory_calls, 1);
        EXPECT_EQ(builder->build_calls, 1);
    });
}


TEST(SparkPlanDynamicPruningFilters, MergeGroupScanRemovesOnlyProviderEvaluatedTargetPredicates) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        for (bool accepted : {false, true}) for (bool extra : {false, true}) {
            const auto builder = make<GroupScanBuilder>();
            builder->accept_filters = accepted;
            GroupInput input(GroupCommand::MERGE, false, "key", builder);
            const auto original = input.replace(std::nullopt);
            const auto project = cast<c::Project>(original->query()); ASSERT_TRUE(project);
            const auto target_filter = make<c::IsNotNull>(input.read_key);
            const auto source_key = make<c::AttributeReference>("source_key", duckdb::LogicalType::BIGINT);
            const auto source_filter = make<c::IsNotNull>(source_key);
            const c::Expression::Ptr condition = extra ? c::Expression::Ptr(make<c::And>(target_filter, source_filter))
                                                      : c::Expression::Ptr(target_filter);
            const auto join = make<c::Join>(input.read->relation(), make<c::LocalRelation>(c::LogicalPlan::Attributes{source_key}),
                make<c::Inner>(), std::optional<c::Expression::Ptr>{condition});
            const auto query = make<c::Project>(project->project_list().to_vector(), join);
            const auto command = make<c::ReplaceData>(input.target, target_filter, query, input.original,
                original->projections(), std::nullopt);
            const auto planned = cast<c::ReplaceData>(
                make<e::datasources::v2::GroupBasedRowLevelOperationScanPlanning>()->apply(command));
            ASSERT_TRUE(planned);
            const auto actual_join = cast<c::Join>(planned->query()->children()[0]); ASSERT_TRUE(actual_join);
            ASSERT_TRUE(actual_join->condition());
            if (!accepted) EXPECT_EQ(*actual_join->condition(), condition);
            else if (extra) EXPECT_EQ(*actual_join->condition(), source_filter);
            else {
                const auto truth = cast<c::Literal>(*actual_join->condition()); ASSERT_TRUE(truth);
                EXPECT_EQ(truth->value(), duckdb::Value::BOOLEAN(true));
            }
            const auto scan = cast<c::DataSourceScanRelation>(actual_join->left()); ASSERT_TRUE(scan);
            EXPECT_EQ(scan->output()[0]->expr_id(), input.read_key->expr_id());
            EXPECT_EQ(builder->push_calls, 1);
            EXPECT_EQ(builder->build_calls, 1);
            EXPECT_EQ(*join->condition(), condition);
        }
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
