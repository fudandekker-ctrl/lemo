#include "cspark/execution/window/window_exec.hpp"
#include "cspark/execution/window/window_group_limit_exec.hpp"
#include "cspark/execution/remove_redundant_window_group_limits.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include <iostream>
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// WindowExecBase/WindowExec/WindowGroupLimitExec, SparkStrategies:665-691,
// PhysicalWindow and RemoveRedundantWindowGroupLimitsSuite. Planning only;
// property leaves and rank fixture never evaluate data or implement SQL rank.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace w = e::window;
using PP = e::SparkPlan::Ptr;
using LP = c::LogicalPlan::Ptr;
using Attributes = e::SparkPlan::Attributes;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("expected explicit rejection");
}
class Input final : public e::LeafExecNode {
public:
    explicit Input(Attributes output, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {})
        : output_(std::move(output)), partitioning_(std::move(partitioning)), ordering_(std::move(ordering)) {}
    Attributes output() const override { return output_; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    c::SortOrder::Ordering output_ordering() const override { return ordering_; }
    std::string node_name() const override { return "WindowInputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "fixture is leaf"); return std::make_shared<Input>(output_, partitioning_, ordering_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes output;
        for (const auto &expression : expressions) {
            auto attribute = std::dynamic_pointer_cast<const c::Attribute>(expression);
            check(bool(attribute), "fixture output remains an Attribute"); output.push_back(attribute);
        }
        return std::make_shared<Input>(output, partitioning_, ordering_);
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Input &>(other);
        if (partitioning_ != p.partitioning_ || ordering_ != p.ordering_ || output_.size() != p.output_.size()) return false;
        for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*p.output_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t result = 0; for (const auto &a : output_) result = result * 31 + a->hash_code(); return result; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("fixture has no computation backend"); }
private:
    const Attributes output_;
    const c::PartitioningPtr partitioning_;
    const c::SortOrder::Ordering ordering_;
};
// A typed, unevaluable descriptor stands in for native Rank. It deliberately
// provides no rank kernel, aggregate state, row comparison or evaluator.
class RankFixture final : public c::UnevaluableExpression<c::LeafExpression>, public c::RankLike {
public:
    explicit RankFixture(bool python = false) : python_(python) {}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return false; }
    std::shared_ptr<const c::RankLike> with_order(const Children &) const override { return std::make_shared<RankFixture>(python_); }
    std::string node_name() const override { return "RankDescriptionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return std::make_shared<RankFixture>(python_); }
    bool same_parameters(const c::Expression &e) const override { return python_ == static_cast<const RankFixture &>(e).python_; }
    size_t parameter_hash() const override { return python_; }
    std::vector<c::TreePattern> node_patterns() const override {
        return python_ ? std::vector<c::TreePattern>{c::TreePattern::PYTHON_UDF} : std::vector<c::TreePattern>{};
    }
private:
    bool python_;
};
auto attribute(const char *name) { return std::make_shared<c::AttributeReference>(name, duckdb::LogicalType::INTEGER); }
c::SortOrder::Ordering order(const c::Expression::Ptr &key) {
    return {std::make_shared<c::SortOrder>(key, c::SortDirection::descending())};
}
auto named_window(const c::Expression::Ptr &key) {
    auto rank = std::make_shared<RankFixture>();
    auto spec = std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{key}, order(key), rank->frame());
    return std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(rank, spec), "rank");
}
class RelationStrategy final : public e::SparkStrategy {
public:
    Candidates apply(const LP &plan) const override {
        if (!dynamic_cast<const c::LocalRelation *>(plan.get())) return {};
        return {std::make_shared<Input>(plan->output(), std::make_shared<c::RoundRobinPartitioning>(3))};
    }
};
class Planner final : public e::SparkPlanner {
public:
    std::vector<StrategyPtr> strategies() const override {
        return {std::make_shared<e::Window>(), std::make_shared<e::WindowGroupLimit>(), std::make_shared<RelationStrategy>()};
    }
};
void logical_and_planner() {
    auto key = attribute("k");
    auto relation = std::make_shared<c::LocalRelation>(Attributes{key});
    auto rank = std::make_shared<RankFixture>();
    auto limit = std::make_shared<c::WindowGroupLimit>(c::Expression::Children{key}, order(key), rank, 3, relation);
    check(limit->output() == relation->output() && limit->max_rows() == relation->max_rows() &&
        limit->max_rows_per_partition() == relation->max_rows_per_partition(), "LP delegates child row bounds and output");
    check(limit->tree_pattern_bits().contains_pattern(c::TreePattern::WINDOW_GROUP_LIMIT), "LP has original group-limit tree pattern");
    auto copy = limit->clone();
    check(copy->fast_equals(*limit) && copy->hash_code() == limit->hash_code(), "LP copy keeps complete expression/scalar fields");
    rejects([&] { c::WindowGroupLimit bad({}, {}, rank, 3, relation); });
    rejects([&] { c::WindowGroupLimit bad({}, order(key), rank, 0, relation); });
    auto window = std::make_shared<c::Window>(c::Window::WindowExpressions{named_window(key)},
        c::Expression::Children{key}, order(key), limit);
    auto extracted = c::PhysicalWindow::unapply(window);
    check(extracted && extracted->child == limit && extracted->window_function_type == c::WindowFunctionType::SQL,
        "PhysicalWindow exposes SQL classification and original child");
    check(!c::PhysicalWindow::unapply(relation), "PhysicalWindow leaves other LPs unmatched");
    try {
        c::PhysicalWindow::unapply(std::make_shared<c::Window>(c::Window::WindowExpressions{}, c::Expression::Children{}, order(key), relation));
        throw std::runtime_error("empty Window must fail");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "_LEGACY_ERROR_TEMP_1213" && error.parameters.count("expr"), "source empty Window error identity");
    }
    rejects([&] { c::PhysicalWindow::unapply(std::make_shared<c::Window>(
        c::Window::WindowExpressions{std::make_shared<c::Alias>(std::make_shared<RankFixture>(true), "python")},
        c::Expression::Children{}, order(key), relation)); });
    auto planner = std::make_shared<Planner>();
    auto candidates = planner->plan(window);
    auto physical = candidates.next();
    auto win = std::dynamic_pointer_cast<const w::WindowExec>(physical);
    check(bool(win) && win->output().size() == 2, "real QueryPlanner recursively selects Window");
    auto final = std::dynamic_pointer_cast<const w::WindowGroupLimitExec>(win->child());
    check(final && final->mode() == w::WindowGroupLimitMode::Final, "strategy builds Final above Partial");
    auto partial = std::dynamic_pointer_cast<const w::WindowGroupLimitExec>(final->child());
    check(partial && partial->mode() == w::WindowGroupLimitMode::Partial && dynamic_cast<const Input *>(partial->child().get()),
        "real PlanLater is replaced through two-stage child chain");
    check(e::Window().apply(limit).empty() && e::WindowGroupLimit().apply(window).empty(), "strategies leave other nodes unmatched");
}
void physical_requirements() {
    auto key = attribute("k"), replacement = attribute("replacement");
    auto rank = std::make_shared<RankFixture>();
    auto source = std::make_shared<Input>(Attributes{key}, std::make_shared<c::RoundRobinPartitioning>(3), order(key));
    auto win = std::make_shared<w::WindowExec>(c::Window::WindowExpressions{named_window(key)}, c::Expression::Children{key}, order(key), source);
    auto partial = std::make_shared<w::WindowGroupLimitExec>(c::Expression::Children{key}, order(key), rank, 3, w::WindowGroupLimitMode::Partial, source);
    auto final = std::make_shared<w::WindowGroupLimitExec>(c::Expression::Children{key}, order(key), rank, 3, w::WindowGroupLimitMode::Final, partial);
    check(dynamic_cast<const c::ClusteredDistribution *>(win->required_child_distribution()[0].get()) &&
        dynamic_cast<const c::UnspecifiedDistribution *>(partial->required_child_distribution()[0].get()), "grouped Window clustered; Partial stays distributed");
    auto required = win->required_child_ordering()[0];
    check(required.size() == 2 && required[0]->direction() == c::SortDirection::ascending() &&
        required[1]->direction() == c::SortDirection::descending(), "partition ASC precedes source explicit ordering");
    for (PP node : std::vector<PP>{win, partial, final}) {
        check(node->output_partitioning()->num_partitions() == 3 && node->output_ordering()[0]->fast_equals(*order(key)[0]),
            "output retains child parallelism and ordering");
        rejects([&] { node->execute(); });
        auto cloned = node->clone();
        check(cloned->fast_equals(*node) && cloned->hash_code() == node->hash_code() && cloned->id() != node->id(), "PP clone retains identity fields with fresh runtime");
        auto mapped = node->transform_expressions_down([&](const c::Expression::Ptr &e) -> std::optional<c::Expression::Ptr> {
            return e->fast_equals(*key) ? std::optional<c::Expression::Ptr>(replacement) : std::nullopt;
        });
        check(mapped->references().contains(*replacement) && !mapped->references().contains(*key), "expression rewriting traverses window fields");
    }
    auto prepared = e::exchange::EnsureRequirements().apply(final);
    check(e::exchange::ValidateRequirements::validate(*prepared) && prepared->output_partitioning()->num_partitions() > 1,
        "real EnsureRequirements repairs grouped two-stage plan without Single partition");
    check(e::RemoveRedundantWindowGroupLimits().apply(final) == final, "unclustered input retains Partial");
    auto clustered = std::make_shared<Input>(Attributes{key}, std::make_shared<c::HashPartitioning>(c::Expression::Children{key}, 4));
    auto ready = final->with_new_children({partial->with_new_children({clustered})});
    check(e::RemoveRedundantWindowGroupLimits(false).apply(ready) == ready, "disabled optional cleanup preserves original two-stage plan");
    check(e::exchange::ValidateRequirements::validate(*e::exchange::EnsureRequirements().apply(ready)),
        "required preparation remains legal with optional cleanup disabled");
    auto cleaned = e::RemoveRedundantWindowGroupLimits().apply(ready);
    check(cleaned->children()[0] == clustered && cleaned->output_partitioning()->num_partitions() == 4, "source suite grouped case removes redundant Partial");
    auto global_window = std::make_shared<w::WindowExec>(c::Window::WindowExpressions{named_window(key)},
        c::Expression::Children{}, order(key), source);
    check(dynamic_cast<const c::AllTuples *>(global_window->required_child_distribution()[0].get()),
        "ordinary global Window alone requires AllTuples");
    auto global_partial = std::make_shared<w::WindowGroupLimitExec>(c::Expression::Children{}, order(key), rank, 3, w::WindowGroupLimitMode::Partial, source);
    auto global = std::make_shared<w::WindowGroupLimitExec>(c::Expression::Children{}, order(key), rank, 3, w::WindowGroupLimitMode::Final, global_partial);
    check(dynamic_cast<const c::AllTuples *>(global->required_child_distribution()[0].get()) &&
        e::RemoveRedundantWindowGroupLimits().apply(global) == global, "source suite global case retains both stages before Single exchange");
    auto global_prepared = e::exchange::EnsureRequirements().apply(global);
    check(e::exchange::ValidateRequirements::validate(*global_prepared) && global_prepared->output_partitioning()->num_partitions() == 1,
        "global ranking alone requires Single distribution");
    auto single = std::make_shared<Input>(Attributes{key}, c::SinglePartition::instance());
    auto global_ready = global->with_new_children({global_partial->with_new_children({single})});
    check(e::RemoveRedundantWindowGroupLimits().apply(global_ready)->children()[0] == single, "single input permits global Partial removal");
}
} // namespace
int main() {
    try { logical_and_planner(); physical_requirements(); std::cout << "Window planning contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
