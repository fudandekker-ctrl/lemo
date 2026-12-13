#include "gtest_runner.hpp"
// Source oracle: Spark 4.0.1 AQEOptimizer.scala and AdaptiveQueryExecSuite
// SPARK-32717 (29434ea766b0fc3c3bf6eaadb43a8f931133649e).
#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <iostream>
namespace fixture {
namespace c = lemo::catalyst;
namespace aq = lemo::execution::adaptive;
using Access = lemo::execution::PlanningOwnerAccess;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Probe final : public aq::AQEOptimizer {
    friend struct c::NodeFactory<Probe>;
    static GCArgs prepare(Access &access, c::NativeSQLConfLease conf, aq::AQEOptimizerInputs inputs,
            std::vector<Batch::RulePtr> extensions = {}) {
        return AQEOptimizer::prepare(access, std::move(conf), std::move(inputs), std::move(extensions));
    }
public:
    Probe(Access &access, GCArgs &&args) noexcept : AQEOptimizer(access, std::move(args)) {}
    std::vector<Batch> inspect() const { return batches(); }
    std::optional<std::string> full(const Ptr &a, const Ptr &b) const { return validate_plan_changes(a, b); }
    std::optional<std::string> light(const Ptr &a, const Ptr &b) const { return validate_plan_changes_lightweight(a, b); }
};
class Extension final : public c::Rule<c::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct c::NodeFactory<Extension>;
    static GCArgs prepare(Access &) { return {"aqe.fixture.Extension"}; }
public:
    Extension(Access &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name), true) {}
    Ptr apply(const Ptr &plan) const override { return plan; }
};
void run() {
    using Conf = lemo::sql::internal::SQLConf;
    auto conf = Conf::create_native_safe();
    conf->set_conf_string("spark.sql.optimizer.maxIterations", "7");
    duckdb::DuckDB database(nullptr);
    auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    aq::AQEOptimizerInputs inputs;
    inputs.local_relations = make<lemo::NativeLocalRelationEvaluator>(connection);
    auto access = c::CurrentAccess::get();
    using Captures = std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>>;
    inputs.limits.evaluate = c::ConstantEvaluator::make(access, Captures{c::qualify_native(connection)},
        +[](Access &, const Captures &captures, const c::Expression::Ptr &expression) {
            return c::ConstantEvaluation::evaluated(lemo::CatalystExpressionCompiler(
                *std::get<0>(captures).get().get(), c::AttributeSeq({})).evaluate_constant(expression));
        });
    auto extension = make<Extension>();
    auto optimizer = make<Probe>(c::NativeSQLConfLease::acquire(conf), inputs,
        std::vector<Probe::Batch::RulePtr>{extension});
    auto batches = optimizer->inspect();
    const std::vector<std::string> names{"Propagate Empty Relations", "Dynamic Join Selection", "Eliminate Limits",
        "Optimize One Row Plan", "User Provided Runtime Optimizers"};
    const std::vector<std::vector<std::string>> rules{
        {"org.apache.spark.sql.execution.adaptive.AQEPropagateEmptyRelation",
         "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation",
         "org.apache.spark.sql.catalyst.analysis.UpdateAttributeNullability"},
        {"org.apache.spark.sql.execution.adaptive.DynamicJoinSelection"},
        {"org.apache.spark.sql.catalyst.optimizer.EliminateLimits"},
        {"org.apache.spark.sql.catalyst.optimizer.OptimizeOneRowPlan"}, {"aqe.fixture.Extension"}};
    check(batches.size() == names.size(), "all five source batches must be assembled");
    for (size_t i = 0; i < names.size(); ++i) {
        check(batches[i].name == names[i] && batches[i].rules.size() == rules[i].size(), "source batch structure");
        for (size_t j = 0; j < rules[i].size(); ++j)
            check(batches[i].rules[j]->rule_name() == rules[i][j], "source concrete rule order");
        check(batches[i].strategy.kind == (i == 1 ? Probe::Strategy::Kind::Once : Probe::Strategy::Kind::FixedPoint),
            "source Once and FixedPoint strategy order");
        if (i != 1) check(batches[i].strategy.max_iterations == 7 &&
            batches[i].strategy.max_iterations_setting == "spark.sql.optimizer.maxIterations", "source iteration diagnostics");
    }
    conf->set_conf_string("spark.sql.optimizer.maxIterations", "2");
    check(optimizer->inspect()[0].strategy.max_iterations == 7, "defaultBatches captures strategies during construction");
    conf->set_conf_string("spark.sql.adaptive.optimizer.excludedRules",
        " , org.apache.spark.sql.execution.adaptive.DynamicJoinSelection, org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation, aqe.fixture.Extension, ");
    batches = optimizer->inspect();
    check(batches.size() == 3 && batches[0].rules.size() == 2 && batches[1].name == "Eliminate Limits",
        "live exclusions trim names, preserve partial batches and remove entirely excluded batches");
    conf->set_conf_string("spark.sql.adaptive.optimizer.excludedRules", "");
    check(optimizer->inspect().size() == 5, "exclusions are re-read from the exact supplied SQLConf");
    auto no_extensions = make<Probe>(c::NativeSQLConfLease::acquire(conf), inputs);
    check(no_extensions->inspect().size() == 5 && no_extensions->inspect().back().rules.empty(),
        "originally empty extension batch is retained");
    auto row = make<c::OneRowRelation>();
    auto limit = make<c::GlobalLimit>(make<c::Literal>(duckdb::Value::INTEGER(1)), row);
    const auto ambient = Conf::get();
    check(optimizer->execute(limit)->fast_equals(*row), "real EliminateLimits batch executes through the original RuleExecutor");
    check(Conf::get() == ambient, "native explicit SQLConf scope restores caller configuration");
    check(!optimizer->full(row, row) && !optimizer->light(row, row), "both validation hooks accept an unchanged legal plan");
    bool missing = false;
    try { make<Probe>(c::NativeSQLConfLease::acquire(conf), aq::AQEOptimizerInputs{}); }
    catch (const std::invalid_argument &) { missing = true; }
    check(missing, "missing native evaluator must not silently omit a default rule");
}
} // namespace fixture

TEST(SparkAqeOptimizer, AdaptiveOptimizerRuleAssemblyAndLifetime) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](fixture::Access &) { fixture::run(); });
    heap.collect();
    heap.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
