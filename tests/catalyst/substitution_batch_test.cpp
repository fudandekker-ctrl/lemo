/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/cte_substitution.hpp"
#include "cspark/catalyst/analysis/windows_substitution.hpp"
#include "cspark/catalyst/analysis/eliminate_unions.hpp"
#include "cspark/catalyst/analysis/eliminate_lazy_expression.hpp"
#include "cspark/catalyst/analysis/lazy_expression.hpp"
#include "cspark/catalyst/analysis/unresolved_ordinal.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/with_window_definition.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
auto integer(int n = 1) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
auto leaf() { return std::make_shared<OneRowRelation>(); }
auto project(Expression::Ptr expression, Plan child = leaf()) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(expression), "x")}, std::move(child));
}
Expression::Ptr projected(const Plan &p) {
    const auto *projection = dynamic_cast<const Project *>(p.get()); check(projection, "expected Project");
    return std::dynamic_pointer_cast<const Alias>(projection->project_list()[0])->child();
}
auto spec(int marker = 1) { return std::make_shared<WindowSpecDefinition>(Expression::Children{integer(marker)}, SortOrder::Ordering{}, std::make_shared<UnspecifiedFrame>()); }
auto window(const std::string &name) { return std::make_shared<UnresolvedWindowExpression>(integer(), WindowSpecReference(name)); }
class BatchHost final : public Analyzer {
public:
    explicit BatchHost(AnalyzerSettings settings = {}) : Analyzer({}, std::move(settings)) {}
    Batch actual_batch() const { return substitution_batch(); }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("batch fixture has no complete CheckAnalysis"); }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("batch fixture has no views"); }
    std::vector<Batch> batches() const override { return {substitution_batch()}; }
};
void window_contract() {
    WindowsSubstitution rule;
    auto definition = spec(); auto input = project(window("w"));
    auto wrapped = std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}}, input, false);
    check(wrapped->expressions().empty(), "source QueryPlan treats map values as opaque expression arguments");
    size_t visits = 0;
    wrapped->map_expressions([&](const Expression::Ptr &e) { ++visits; return e; });
    check(visits == 0 && wrapped->output().size() == input->output().size(), "definition map is not rewritten as ordinary expression fields");
    auto result = rule.apply(wrapped);
    auto resolved = std::dynamic_pointer_cast<const WindowExpression>(projected(result));
    check(resolved && resolved->window_spec() == definition && !result->tree_pattern_bits().contains_pattern(TreePattern::WITH_WINDOW_DEFINITION),
          "named window becomes WindowExpression and wrapper removed despite unresolved frame");
    try { rule.apply(std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"W", definition}}, input, false)); throw std::runtime_error("undefined exact-case window accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "MISSING_WINDOW_SPECIFICATION" && e.sql_state == "42P20" && e.parameters.at("windowName") == "w", "source missing window diagnostic"); }
    auto inner_definition = spec(2);
    auto nested = std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}},
        std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", inner_definition}}, project(window("w")), false), false);
    auto inner = std::dynamic_pointer_cast<const WindowExpression>(projected(rule.apply(nested)));
    check(inner && inner->window_spec() == inner_definition, "postorder gives inner window definition precedence");
    for (bool pipe : {false, true}) {
        auto marked = project(window("w")); marked->set_analyzed();
        auto transformed = rule.apply(std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}}, marked, pipe));
        check(bool(dynamic_cast<const WindowExpression *>(projected(transformed).get())) == pipe,
              "normal path skips analyzed child; pipe transforms current child expression as source");
    }
    auto subtree = std::make_shared<SubqueryAlias>("t", project(window("w")));
    auto pipe = rule.apply(std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}}, subtree, true));
    check(pipe->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WINDOW_EXPRESSION), "pipe transform does not recursively rewrite plan descendants");
}
void ordinals_and_descriptors() {
    auto one = integer(0);
    Origin literal_origin; literal_origin.line = 7;
    one = CurrentOrigin::with_origin(literal_origin, [] { return integer(0); });
    auto big = std::make_shared<Literal>(duckdb::Value::BIGINT(2));
    auto arithmetic = std::make_shared<Add>(integer(1), integer(2));
    Origin order_origin; order_origin.line = 8;
    auto order = CurrentOrigin::with_origin(order_origin, [&] {
        return std::make_shared<SortOrder>(one, SortDirection::descending(), NullOrdering::nulls_first(), Expression::Children{big},
                                          NativeOrderingBinding{duckdb::LogicalType::INTEGER, duckdb::LogicalType::INTEGER});
    });
    auto sort = std::make_shared<Sort>(SortOrder::Ordering{order, std::make_shared<SortOrder>(big, SortDirection::ascending()),
        std::make_shared<SortOrder>(arithmetic, SortDirection::ascending())}, true, leaf());
    auto result = std::dynamic_pointer_cast<const Sort>(SubstituteUnresolvedOrdinals().apply(sort));
    const auto *ordinal = dynamic_cast<const UnresolvedOrdinal *>(result->order()[0]->child().get());
    check(ordinal && ordinal->ordinal() == 0 && !ordinal->resolved() && ordinal->origin().line == 7 && result->order()[0]->origin().line == 8,
          "only INTEGER position substituted, including zero, with literal/order origins preserved");
    check(result->global() && result->child() == sort->child() && result->order()[0]->direction() == order->direction() &&
          result->order()[0]->null_ordering() == order->null_ordering() && result->order()[0]->same_order_expressions() == order->same_order_expressions() &&
          !result->order()[0]->native_binding(), "sort fields preserved and obsolete native binding proof cleared");
    check(result->order()[1] == sort->order()[1] && result->order()[2] == sort->order()[2], "BIGINT and nested arithmetic literals not ordinals");
    SubstituteUnresolvedOrdinalsSettings off; off.order_by_ordinal = false; off.group_by_ordinal = false;
    check(SubstituteUnresolvedOrdinals(off).apply(sort) == sort, "order flag disables substitution");
    auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{integer(-1), big, arithmetic},
        Aggregate::AggregateList{std::make_shared<Alias>(integer(9), "x")}, leaf());
    auto grouped = std::dynamic_pointer_cast<const Aggregate>(SubstituteUnresolvedOrdinals().apply(aggregate));
    check(dynamic_cast<const UnresolvedOrdinal *>(grouped->grouping_expressions()[0].get()) && grouped->grouping_expressions()[1] == big &&
          grouped->aggregate_expressions() == aggregate->aggregate_expressions(), "group positions only; SELECT expressions preserved");
    check(SubstituteUnresolvedOrdinals(off).apply(aggregate) == aggregate, "group flag disables substitution");
    aggregate->set_analyzed(); check(SubstituteUnresolvedOrdinals().apply(aggregate) == aggregate, "already analyzed grouping is not substituted again");
    try { ordinal->data_type(); throw std::runtime_error("unresolved ordinal exposed a type"); } catch (const std::logic_error &) {}
    auto nullable_int = std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto null_sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(nullable_int, SortDirection::ascending())}, false, leaf());
    auto null_result = std::dynamic_pointer_cast<const Sort>(SubstituteUnresolvedOrdinals().apply(null_sort));
    check(null_result->order()[0]->child() == nullable_int, "typed NULL integer is not a numeric ordinal");
}
void lazy_and_union() {
    auto value = integer();
    auto lazy = std::make_shared<LazyExpression>(std::make_shared<LazyExpression>(value));
    check(!lazy->resolved() && lazy->data_type() == value->data_type() && lazy->nullable() == value->nullable(), "lazy marker delegates type/null but stays unresolved");
    auto result = EliminateLazyExpression().apply(project(lazy));
    check(projected(result) == value, "postorder removes all nested lazy markers");
    auto done = project(lazy); done->set_analyzed();
    check(EliminateLazyExpression().apply(done) == done, "lazy removal uses resolve analyzed protection");
    auto child = leaf();
    auto single = std::make_shared<Union>(LogicalPlan::Children{child});
    check(EliminateUnions().apply(single) == child, "single child union eliminated");
    auto many = std::make_shared<Union>(LogicalPlan::Children{child, leaf()});
    check(EliminateUnions().apply(many) == many, "multi-child union retained");
}
void complete_batch() {
    AnalyzerSettings settings; settings.rule_executor.testing = true;
    BatchHost host(settings); auto batch = host.actual_batch();
    std::vector<std::string> names;
    for (const auto &rule : batch.rules) names.push_back(rule->rule_name());
    check(batch.name == "Substitution" && batch.strategy.kind == RuleExecutor<LogicalPlan>::Strategy::Kind::FixedPoint &&
          batch.strategy.max_iterations == 100 && batch.strategy.error_on_exceed && names == std::vector<std::string>{
            "org.apache.spark.sql.catalyst.optimizer.OptimizeUpdateFields", "org.apache.spark.sql.catalyst.analysis.CTESubstitution",
            "org.apache.spark.sql.catalyst.analysis.Analyzer$WindowsSubstitution", "org.apache.spark.sql.catalyst.analysis.EliminateUnions",
            "org.apache.spark.sql.catalyst.analysis.SubstituteUnresolvedOrdinals", "org.apache.spark.sql.catalyst.analysis.EliminateLazyExpression"},
          "actual first source batch has all six rules in exact order and source fixed-point strategy");
    auto base = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"s"});
    auto inner = std::make_shared<UpdateFields>(base, UpdateFields::Operations{std::make_shared<WithField>("a", integer(1)), std::make_shared<WithField>("a", integer(2))});
    auto outer = std::make_shared<UpdateFields>(inner, UpdateFields::Operations{std::make_shared<WithField>("b", integer(3))});
    auto definition = project(outer);
    auto body = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(window("w"), "w"),
        std::make_shared<Alias>(std::make_shared<LazyExpression>(integer()), "lazy")},
        std::make_shared<UnresolvedRelation>(std::vector<std::string>{"c"}));
    auto sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(integer(), SortDirection::ascending())}, true,
        std::make_shared<Union>(LogicalPlan::Children{body}));
    auto windows = std::make_shared<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", spec()}}, sort, false);
    auto input = std::make_shared<UnresolvedWith>(windows, UnresolvedWith::Relations{{"c", std::make_shared<SubqueryAlias>("c", definition)}});
    AnalysisHelperContext::TestingScope testing(true);
    QueryPlanningTracker tracker;
    auto result = AnalysisHelperContext::mark_in_analyzer([&] { return host.execute_and_track(input, tracker); });
    auto with = std::dynamic_pointer_cast<const WithCTE>(result);
    check(with && !result->analyzed() && !result->tree_pattern_bits().contains_any_pattern({TreePattern::UNRESOLVED_WITH, TreePattern::WITH_WINDOW_DEFINITION,
          TreePattern::UNION, TreePattern::LAZY_EXPRESSION, TreePattern::UNRESOLVED_WINDOW_EXPRESSION}), "real fixed-point batch performs all substitutions without declaring analysis success");
    auto alias = std::dynamic_pointer_cast<const SubqueryAlias>(with->cte_defs()[0]->child());
    auto updated = std::dynamic_pointer_cast<const UpdateFields>(projected(alias->child()));
    check(updated && updated->struct_expr() == base && updated->field_ops().size() == 2 && !updated->native_binding(),
          "early native-unbound UpdateFields dedup/flatten works after CTE exposes definition children");
    check(tracker.rules().size() == 6 && !QueryPlanningTracker::get() && AnalysisHelperContext::in_analyzer() == 0,
          "all six rules execute through real tracker and scopes restore");
}
} // namespace
int main() { cspark::test::initialize_planner_conf();
    try { window_contract(); ordinals_and_descriptors(); lazy_and_union(); complete_batch(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
