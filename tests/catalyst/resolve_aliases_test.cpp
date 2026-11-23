#include "cspark/catalyst/analysis/resolve_aliases.hpp"
#include "cspark/catalyst/analysis/alias_resolution.hpp"
#include "cspark/catalyst/plans/logical/pivot.hpp"
#include "cspark/catalyst/plans/logical/unpivot.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected contract rejection");
}
std::shared_ptr<const UnresolvedAlias> unresolved(Expression::Ptr expression) { return std::make_shared<UnresolvedAlias>(std::move(expression)); }
class Hint final : public AggregateHint {};
// Control-flow contract fixtures, not native collation implementations.
class ProbeRule final : public Rule<LogicalPlan> {
public:
    using Function = std::function<Ptr(const Ptr &)>;
    ProbeRule(std::string name, Function function) : Rule(std::move(name)), function_(std::move(function)) {}
    Ptr apply(const Ptr &plan) const override { return function_(plan); }
private:
    const Function function_;
};
void run() {
    ResolveAliases rule({}, false);
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::VARCHAR);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto one = std::make_shared<Literal>(d::Value(1));
    auto text = std::make_shared<Literal>(d::Value("x"));
    auto raw = unresolved(one);
    auto pivot = std::make_shared<Pivot>(Pivot::NamedList{a}, b, LogicalPlan::Expressions{text, text}, LogicalPlan::Expressions{one}, leaf);
    check(!pivot->resolved() && pivot->metadata_output().empty(), "Pivot is an unresolved lowering node with no metadata output");
    auto output = pivot->output();
    check(output.size() == 3 && output[0] == a && output[1]->name() == "x" && output[2]->name() == "x", "single aggregate output is group columns then value names, including duplicates");
    check(output[1]->nullable() && output[1]->metadata().empty() && output[1]->data_type() == one->data_type(), "generated Pivot output retains source default root flags");
    check(output[1]->expr_id() != output[2]->expr_id() && output[1]->expr_id() != pivot->output()[1]->expr_id(), "source output getter creates fresh generated attributes on every call");
    const auto struct_type = d::LogicalType::STRUCT({{"nested", d::LogicalType::INTEGER}});
    const auto annotations = TypeAnnotations::struct_type(struct_type,
        {{"nested", d::LogicalType::INTEGER, false, MetadataBuilder().put("keep", true).build(), {}}});
    auto complex_aggregate = std::make_shared<AttributeReference>("complex", struct_type, false, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
    auto complex_pivot = std::make_shared<Pivot>(std::nullopt, b, LogicalPlan::Expressions{text}, LogicalPlan::Expressions{complex_aggregate}, leaf);
    check(same_type_annotations(complex_pivot->output()[0]->type_annotations(), annotations), "generated attribute preserves the native aggregate result's nested schema facts");
    auto multi = std::make_shared<Pivot>(std::nullopt, b, LogicalPlan::Expressions{text, one}, LogicalPlan::Expressions{one, text}, leaf);
    output = multi->output();
    check(output.size() == 4 && output[0]->name() == "x_1" && output[1]->name() == "x_'x'" && output[2]->name() == "1_1", "multiple aggregate naming preserves value-major ordering and aggregate SQL");
    auto none = std::make_shared<Pivot>(std::nullopt, b, LogicalPlan::Expressions{}, LogicalPlan::Expressions{}, leaf);
    auto empty = std::make_shared<Pivot>(Pivot::NamedList{}, b, LogicalPlan::Expressions{}, LogicalPlan::Expressions{}, leaf);
    check(!none->fast_equals(*empty) && none->output().empty(), "None differs from empty group list and empty aggregate/value lists remain legal node shapes");
    check(pivot->clone()->fast_equals(*pivot) && pivot->clone()->hash_code() == pivot->hash_code(), "Pivot structural copy does not depend on fresh output identity");
    check(pivot->expressions() == LogicalPlan::Expressions({a, b, text, text, one}), "expression traversal preserves product field order");
    rejects([&] { pivot->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr { return e == a ? one : e; }); });
    check(pivot->tree_pattern_bits().contains_pattern(TreePattern::PIVOT), "Pivot intrinsic pattern");
    for (const bool cbo : {false, true}) {
        StatisticsOptions options; options.cbo_enabled = cbo;
        const auto stats = pivot->clone()->stats(options);
        check(stats.row_count == (cbo ? std::optional<BigInt>(BigInt(1)) : std::nullopt) && stats.attribute_stats.size() == 0,
            "Pivot uses source default statistics: CBO positive row-count product, size-only unknown rows");
    }
    StatisticsOptions unknown_rows; unknown_rows.cbo_enabled = true; unknown_rows.testing = true;
    auto unknown_child = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto unknown_pivot = std::make_shared<Pivot>(std::nullopt, b, LogicalPlan::Expressions{text}, LogicalPlan::Expressions{one}, unknown_child);
    check(!unknown_pivot->stats(unknown_rows).row_count, "CBO default preserves unknown child row-count");
    check(pivot->distinct_keys(DistinctKeyOptions{}).empty(), "Pivot uses source default distinct-key result");
    auto project = std::make_shared<Project>(Project::ProjectList{raw}, leaf);
    auto resolved_project = std::dynamic_pointer_cast<const Project>(rule.apply(project));
    check(resolved_project->resolved() && std::dynamic_pointer_cast<const Alias>(resolved_project->project_list()[0])->child() == one, "Project resolves literal aliases");
    check(rule.apply(resolved_project) == resolved_project, "no unresolved pattern skips work");
    auto parent = std::make_shared<Project>(Project::ProjectList{unresolved(text)}, project);
    check(rule.apply(parent)->resolved(), "bottom-up traversal resolves parent after child becomes ready in the same pass");
    auto unresolved_leaf = none; // Pivot is an actual unresolved child, unlike LocalRelation.
    auto waiting = std::make_shared<Project>(Project::ProjectList{raw}, unresolved_leaf);
    check(rule.apply(waiting) == waiting, "unresolved child blocks node alias assignment");
    auto hint = std::make_shared<Hint>();
    auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{raw}, Aggregate::AggregateList{raw}, leaf, hint);
    auto resolved_aggregate = std::dynamic_pointer_cast<const Aggregate>(rule.apply(aggregate));
    check(resolved_aggregate->grouping_expressions()[0] == raw && !resolved_aggregate->hint(), "Aggregate preserves groups but source reconstruction resets the hint");
    check(!std::dynamic_pointer_cast<const UnresolvedAlias>(resolved_aggregate->aggregate_expressions()[0]), "Aggregate only assigns output aliases");
    auto raw_pivot = std::make_shared<Pivot>(Pivot::NamedList{raw}, b, LogicalPlan::Expressions{raw}, LogicalPlan::Expressions{raw}, leaf);
    auto resolved_pivot = std::dynamic_pointer_cast<const Pivot>(rule.apply(raw_pivot));
    check(!std::dynamic_pointer_cast<const UnresolvedAlias>(resolved_pivot->group_by_expressions()->at(0)) &&
        resolved_pivot->pivot_values()[0] == raw && resolved_pivot->aggregates()[0] == raw && !resolved_pivot->resolved(), "Pivot only assigns group names; no pivot lowering or value/aggregate assignment");
    check(rule.apply(std::make_shared<Pivot>(std::nullopt, b, LogicalPlan::Expressions{raw}, LogicalPlan::Expressions{one}, leaf))->fast_equals(
        *std::make_shared<Pivot>(std::nullopt, b, LogicalPlan::Expressions{raw}, LogicalPlan::Expressions{one}, leaf)), "missing group list is not inferred by ResolveAliases");
    auto unpivot = std::make_shared<Unpivot>(Unpivot::NamedList{raw}, Unpivot::Values{{raw, a}, {raw}}, Unpivot::Aliases{std::string("x"), {}}, "name", std::vector<std::string>{"v"}, leaf);
    auto resolved_unpivot = std::dynamic_pointer_cast<const Unpivot>(rule.apply(unpivot));
    check(resolved_unpivot->aliases() == unpivot->aliases() && resolved_unpivot->value_column_names() == unpivot->value_column_names() &&
        resolved_unpivot->values()->at(0).size() == 2 && resolved_unpivot->values()->at(1).size() == 1 &&
        !std::dynamic_pointer_cast<const UnresolvedAlias>(resolved_unpivot->ids()->at(0)) &&
        !std::dynamic_pointer_cast<const UnresolvedAlias>(resolved_unpivot->values()->at(1)[0]), "Unpivot optional nested layout and unrelated fields survive assignment");
    auto metrics = std::make_shared<CollectMetrics>("metrics", CollectMetrics::Metrics{raw}, leaf, 17);
    auto resolved_metrics = std::dynamic_pointer_cast<const CollectMetrics>(rule.apply(metrics));
    check(resolved_metrics->name() == "metrics" && resolved_metrics->dataframe_id() == 17 &&
        !std::dynamic_pointer_cast<const UnresolvedAlias>(resolved_metrics->metrics()[0]), "CollectMetrics retains copied fields");
    auto analyzed = std::make_shared<Project>(Project::ProjectList{raw}, leaf);
    analyzed->set_analyzed();
    check(rule.apply(analyzed) == analyzed, "analyzed operator skipped");
    std::vector<int> calls;
    auto after_default = std::make_shared<Project>(Project::ProjectList{a}, leaf);
    auto defaults = std::make_shared<ProbeRule>("default", [&](const LogicalPlan::Ptr &) -> LogicalPlan::Ptr { calls.push_back(1); return after_default; });
    auto casts = std::make_shared<ProbeRule>("casts", [&](const LogicalPlan::Ptr &p) -> LogicalPlan::Ptr {
        check(p == after_default, "second collation rule consumes first rule output");
        calls.push_back(2);
        return std::make_shared<Project>(Project::ProjectList{unresolved(text)}, leaf);
    });
    auto runner = std::make_shared<CollationRulesRunner>(defaults, casts);
    ResolveAliases with_collation(runner);
    auto after_collation = std::dynamic_pointer_cast<const Project>(with_collation.apply(leaf));
    check(calls == std::vector<int>({1, 2}) && after_collation->output()[0]->name() == "x", "default true prepass runs in fixed order before alias pattern pruning and assignment");
    calls.clear();
    ResolveAliases disabled(runner, false);
    check(disabled.apply(leaf) == leaf && calls.empty(), "explicit disabled option skips both backend rules");
    rejects([&] { ResolveAliases missing({}); });
    rejects([&] { CollationRulesRunner missing(defaults, {}); });
    auto failure = std::make_shared<ProbeRule>("fail", [](const LogicalPlan::Ptr &) -> LogicalPlan::Ptr { throw std::runtime_error("native collation failed"); });
    auto failing = std::make_shared<CollationRulesRunner>(defaults, failure);
    rejects([&] { ResolveAliases(failing).apply(project); });
    auto null_rule = std::make_shared<ProbeRule>("null", [](const LogicalPlan::Ptr &) -> LogicalPlan::Ptr { return {}; });
    rejects([&] { CollationRulesRunner(defaults, null_rule).apply(project); });
}
}
int main() {
    try { run(); std::cout << "ResolveAliases and Pivot contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
