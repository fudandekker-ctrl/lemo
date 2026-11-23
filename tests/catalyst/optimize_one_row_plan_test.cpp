#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/optimize_one_row_plan.hpp"
#include "cspark/catalyst/optimizer/replace_distinct_with_aggregate.hpp"
#include "cspark/catalyst/optimizer/eliminate_sorts.hpp"
#include "cspark/catalyst/optimizer/convert_to_local_relation.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/sql/internal/sql_conf_module.hpp"
#include <iostream>

// Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// OptimizeOneRowPlan.scala and OptimizeOneRowPlanSuite.scala.
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
namespace sql = cspark::sql::internal;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto result = std::dynamic_pointer_cast<const T>(plan);
    check(bool(result), "unexpected logical node");
    return result;
}
auto number(int n) { return std::make_shared<Literal>(d::Value::INTEGER(n)); }
auto sorted(LP child, bool global = true) {
    auto order = std::make_shared<SortOrder>(child->output().at(0), SortDirection::ascending());
    return std::make_shared<Sort>(SortOrder::Ordering{order}, global, std::move(child));
}
// Metadata-only bound fixture. It is never passed to a native executor.
class BoundSource final : public LeafNode {
public:
    BoundSource(AttributePtr a, std::optional<int64_t> total, std::optional<int64_t> per_partition,
                bool streaming = false)
        : a_(std::move(a)), total_(total), per_partition_(per_partition), streaming_(streaming) {}
    Attributes output() const override { return {a_}; }
    std::optional<int64_t> max_rows() const override { return total_; }
    std::optional<int64_t> max_rows_per_partition() const override { return per_partition_; }
    bool is_streaming() const override { return streaming_; }
    std::string node_name() const override { return "OneRowBoundFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "bound source has no children");
        return std::make_shared<BoundSource>(a_, total_, per_partition_, streaming_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "bound source has no expressions");
        return std::make_shared<BoundSource>(a_, total_, per_partition_, streaming_);
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &source = static_cast<const BoundSource &>(other);
        return a_->fast_equals(*source.a_) && total_ == source.total_ &&
            per_partition_ == source.per_partition_ && streaming_ == source.streaming_;
    }
    size_t parameter_hash() const override { return a_->hash_code(); }
private:
    const AttributePtr a_;
    const std::optional<int64_t> total_, per_partition_;
    const bool streaming_;
};
class Hint final : public AggregateHint {};
class SourceBatch final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "OptimizeOneRowSourceBatch"; }
    std::vector<Batch> batches() const override {
        return {{"Replace Operators", once, {std::make_shared<ReplaceDistinctWithAggregate>()}},
            {"Eliminate Sorts", once, {std::make_shared<EliminateSorts>()}},
            {"Optimize One Row Plan", fixed_point(10), {std::make_shared<OptimizeOneRowPlan>()}}};
    }
};
struct Fixture {
    d::DuckDB database{nullptr};
    std::shared_ptr<d::Connection> connection = std::make_shared<d::Connection>(database);
    AttributePtr a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    std::shared_ptr<const LocalRelationData> data(const std::string &query) {
        auto result = connection->Query(query);
        if (result->HasError()) throw std::runtime_error(result->GetError());
        std::vector<d::unique_ptr<d::DataChunk>> chunks;
        while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
        std::vector<std::reference_wrapper<d::DataChunk>> refs;
        for (auto &chunk : chunks) refs.push_back(*chunk);
        return cspark::catalyst_local_relation_data(
            std::make_shared<cspark::NativeLocalRelationData>(connection, result->GetTypes(), refs));
    }
    LP relation(const std::string &query, bool streaming = false) {
        return std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}, data(query), streaming);
    }
    LP bound(std::optional<int64_t> total, std::optional<int64_t> per_partition = {}, bool streaming = false) {
        return std::make_shared<BoundSource>(a, total, per_partition, streaming);
    }
    auto grouped(LP child) {
        return std::make_shared<Aggregate>(LogicalPlan::Expressions{a}, Aggregate::AggregateList{a}, std::move(child));
    }
};
void sort_bounds_and_order() {
    Fixture f; OptimizeOneRowPlan rule;
    auto irrelevant = f.bound({});
    check(rule.apply(irrelevant) == irrelevant, "irrelevant tree retains identity");
    for (int64_t count : {0, 1}) for (bool global : {false, true}) {
        auto input = f.bound(count);
        check(rule.apply(sorted(input, global)) == input, "total zero/one removes both sort kinds");
        check(rule.apply(sorted(sorted(input, global), global)) == input, "bottom-up removes nested sorts in one pass");
    }
    for (auto total : {std::optional<int64_t>{}, std::optional<int64_t>{2}}) {
        auto input = f.bound(total, 1);
        auto global = sorted(input);
        check(rule.apply(global) == global, "partition bound alone never removes global sort");
        check(rule.apply(sorted(input, false)) == input, "partition one removes local sort");
    }
    for (auto per_partition : {std::optional<int64_t>{}, std::optional<int64_t>{2}}) {
        auto input = f.bound({}, per_partition);
        auto local = sorted(input, false);
        check(rule.apply(local) == local, "unknown or large partition bound retains local sort");
    }
    auto empty_union = std::make_shared<Union>(LogicalPlan::Children{
        std::make_shared<LocalLimit>(number(0), f.bound({})),
        std::make_shared<LocalLimit>(number(0), f.bound(2))});
    check(rule.apply(sorted(empty_union, false)) == empty_union,
        "source union of local zero limits carries partition bound");
    auto limited = std::make_shared<GlobalLimit>(number(1), f.bound(2));
    check(SourceBatch().execute(sorted(sorted(limited))) == limited,
        "source batch removes nested order by above global limit one");
    bool rejected = false;
    try { rule.apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "null input rejects explicitly");
}
void grouping_and_native_projection() {
    Fixture f; OptimizeOneRowPlan rule;
    auto alias = std::make_shared<Alias>(f.a, "renamed");
    for (const auto &query : {"SELECT 7::INTEGER AS a", "SELECT NULL::INTEGER AS a", "SELECT 7::INTEGER AS a WHERE FALSE"}) {
        auto input = f.relation(query);
        auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a},
            Aggregate::AggregateList{alias}, input, std::make_shared<Hint>());
        auto project = as<Project>(rule.apply(aggregate));
        check(project->child() == input && project->project_list().at(0) == alias && project->same_output(*aggregate),
            "group-only project preserves output alias and ExprId on zero/one rows");
        auto converted = as<LocalRelation>(ConvertToLocalRelation(
            std::make_shared<cspark::NativeLocalRelationEvaluator>(f.connection)).apply(project));
        check(converted->data() && converted->data()->equals(*f.data(query)),
            "existing native project consumer preserves empty/value/NULL rows");
        auto distinct = std::make_shared<Distinct>(input);
        check(as<Project>(SourceBatch().execute(distinct))->same_output(*distinct),
            "real ReplaceDistinctWithAggregate feeds grouping-only branch");
        auto complex = sorted(f.grouped(input));
        check(bool(std::dynamic_pointer_cast<const Project>(SourceBatch().execute(complex))),
            "source grouping and order by compose in real batch");
    }
    auto computed = cspark::bind_native_binary_arithmetic(*f.connection, std::make_shared<Add>(f.a, number(1)));
    auto computed_alias = std::make_shared<Alias>(computed, "incremented");
    auto computed_group = std::make_shared<Aggregate>(LogicalPlan::Expressions{computed},
        Aggregate::AggregateList{computed_alias}, f.relation("SELECT 7::INTEGER AS a"));
    auto computed_project = as<Project>(rule.apply(computed_group));
    check(computed_project->project_list().at(0) == computed_alias && computed_project->same_output(*computed_group),
        "source computed grouping expression keeps its original alias identity");
    auto computed_rows = as<LocalRelation>(ConvertToLocalRelation(
        std::make_shared<cspark::NativeLocalRelationEvaluator>(f.connection)).apply(computed_project));
    check(computed_rows->data() && computed_rows->data()->equals(*f.data("SELECT 8::INTEGER AS incremented")),
        "existing native consumer executes original bound grouping expression");
    auto large = f.grouped(f.bound(2));
    check(rule.apply(large) == large, "group-only aggregate over two rows retained");
    auto unknown = f.grouped(f.bound({}));
    check(rule.apply(unknown) == unknown, "unknown total retains group-only aggregate");
    auto constant = std::make_shared<Alias>(number(1), "constant");
    auto global_constant = std::make_shared<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{constant}, f.bound(0));
    check(rule.apply(global_constant) == global_constant,
        "empty grouping is never converted to project on empty input");
    auto folded_output = std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a},
        Aggregate::AggregateList{constant}, f.bound(1));
    check(as<Project>(rule.apply(folded_output))->project_list().at(0) == constant,
        "source groupOnly permits foldable output");
}
void distinct_copy_contracts() {
    Fixture f; OptimizeOneRowPlan rule;
    const auto sum = cspark::bind_native_sum(*f.connection, f.a);
    auto hint = std::make_shared<Hint>();
    auto predicate = std::make_shared<IsNotNull>(f.a);
    for (auto mode : {AggregateMode::Partial, AggregateMode::PartialMerge, AggregateMode::Final, AggregateMode::Complete}) {
        for (bool grouped : {false, true}) for (int64_t count : {0, 1}) {
            auto call = std::make_shared<AggregateExpression>(sum, mode, true, predicate);
            auto alias = std::make_shared<Alias>(call, "sum_result");
            auto original = std::make_shared<Aggregate>(grouped ? LogicalPlan::Expressions{f.a} : LogicalPlan::Expressions{},
                Aggregate::AggregateList{alias}, f.bound(count), hint);
            auto rewritten = as<Aggregate>(rule.apply(original));
            auto output = std::dynamic_pointer_cast<const Alias>(rewritten->aggregate_expressions().at(0));
            check(bool(output), "aggregate alias retained");
            auto copied = std::dynamic_pointer_cast<const AggregateExpression>(output->child());
            check(copied && !copied->is_distinct() && copied->aggregate_function() == sum && copied->mode() == mode &&
                copied->filter() == call->filter() && copied->result_id() == call->result_id(),
                "only DISTINCT changes; function/mode/filter/resultId remain intact");
            check(output->expr_id() == alias->expr_id() && rewritten->same_output(*original) &&
                rewritten->hint() == hint && rewritten->child() == original->child() &&
                rewritten->grouping_expressions() == original->grouping_expressions(),
                "aggregate output identity, grouping, hint and child survive copying");
            check(rule.apply(rewritten) == rewritten, "already ordinary aggregate is idempotent");
        }
    }
    for (auto total : {std::optional<int64_t>{}, std::optional<int64_t>{2}}) {
        auto call = std::make_shared<AggregateExpression>(sum, AggregateMode::Complete, true);
        auto original = std::make_shared<Aggregate>(LogicalPlan::Expressions{},
            Aggregate::AggregateList{std::make_shared<Alias>(call, "s")}, f.bound(total, 1));
        check(rule.apply(original) == original, "partition-only bound cannot remove aggregate DISTINCT");
    }
    auto call = std::make_shared<AggregateExpression>(sum, AggregateMode::Complete, true);
    auto original = std::make_shared<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{std::make_shared<Alias>(call, "s")}, f.bound(1));
    auto complex = as<Aggregate>(SourceBatch().execute(sorted(original)));
    check(!std::dynamic_pointer_cast<const AggregateExpression>(
        std::dynamic_pointer_cast<const Alias>(complex->aggregate_expressions().at(0))->child())->is_distinct(),
        "source aggregate DISTINCT and global sort removal compose");
    auto large_input = f.bound(2);
    auto global = std::make_shared<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{std::make_shared<Alias>(call, "s")}, large_input);
    check(rule.apply(sorted(global)) == global,
        "global aggregate maxRows one removes sort without changing its many-row DISTINCT");
}
void streaming_scope_and_reapply() {
    Fixture f; OptimizeOneRowPlan rule;
    auto configuration = sql::SQLConf::get();
    const auto key = sql::SQLConfModule::get().streaming_optimize_one_row_plan_enabled->key;
    check(!configuration->get_conf(*sql::SQLConfModule::get().streaming_optimize_one_row_plan_enabled),
        "streaming optimization defaults false");
    auto input = f.bound(1, 1, true);
    auto sort = sorted(input);
    auto group = f.grouped(input);
    auto native = cspark::bind_native_sum(*f.connection, f.a);
    auto call = std::make_shared<AggregateExpression>(native, AggregateMode::Complete, true);
    auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{std::make_shared<Alias>(call, "s")}, input);
    for (const auto &plan : std::vector<LP>{sort, sorted(input, false), group, aggregate})
        check(rule.apply(plan) == plan, "streaming blocks all four branches by default");
    auto enabled = configuration->clone();
    enabled->set_conf_string(key, "true");
    // Fresh plan identities avoid known RuleId negative-cache reuse across conf changes.
    sql::SQLConf::with_existing_conf(enabled, [&] {
        check(rule.apply(sorted(input)) == input, "same rule reads scoped true config at apply time");
        auto partition_only = f.bound({}, 1, true);
        check(rule.apply(sorted(partition_only, false)) == partition_only,
            "enabled partition-only streaming sort returns its original streaming child");
        check(bool(std::dynamic_pointer_cast<const Project>(rule.apply(f.grouped(input)))),
            "explicit streaming opt-in enables grouping conversion");
        auto fresh = std::make_shared<Aggregate>(LogicalPlan::Expressions{},
            Aggregate::AggregateList{std::make_shared<Alias>(call, "s")}, f.bound(1, 1, true));
        auto output = as<Aggregate>(rule.apply(fresh))->aggregate_expressions().at(0);
        check(!std::dynamic_pointer_cast<const AggregateExpression>(
            std::dynamic_pointer_cast<const Alias>(output)->child())->is_distinct(),
            "explicit streaming opt-in enables DISTINCT removal");
    });
    auto restored = sorted(f.bound(1, 1, true));
    check(sql::SQLConf::get() == configuration && rule.apply(restored) == restored,
        "scoped opt-in restores default without leaking into later scenarios");
}
}
int main() {
    try {
        cspark::test::initialize_planner_conf();
        sort_bounds_and_order();
        grouping_and_native_projection();
        distinct_copy_contracts();
        streaming_scope_and_reapply();
        std::cout << "OptimizeOneRowPlan source and native consumer contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
