#include "gtest_runner.hpp"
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
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/cte_substitution.hpp"
#include "lemo/catalyst/analysis/windows_substitution.hpp"
#include "lemo/catalyst/analysis/eliminate_unions.hpp"
#include "lemo/catalyst/analysis/eliminate_lazy_expression.hpp"
#include "lemo/catalyst/analysis/lazy_expression.hpp"
#include "lemo/catalyst/analysis/unresolved_ordinal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/with_window_definition.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
auto integer(int n = 1) { return make_node<Literal>(duckdb::Value::INTEGER(n)); }
auto leaf() { return make_node<OneRowRelation>(); }
auto project(Expression::Ptr expression, Plan child = leaf()) {
    return make_node<Project>(Project::ProjectList{make_node<Alias>(std::move(expression), "x")}, std::move(child));
}
Expression::Ptr projected(const Plan &p) {
    const auto projection = CurrentAccess::get().cast<const Project>(p); check(bool(projection), "expected Project");
    return CurrentAccess::get().cast<const Alias>(projection->project_list()[0])->child();
}
auto spec(int marker = 1) { return make_node<WindowSpecDefinition>(Expression::Children{integer(marker)}, SortOrder::Ordering{}, make_node<UnspecifiedFrame>()); }
auto window(const std::string &name) { return make_node<UnresolvedWindowExpression>(integer(), WindowSpecReference(name)); }
class BatchHost final : public Analyzer {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<BatchHost>;static GCArgs prepare(PlanningOwnerAccess &access,AnalyzerSettings settings={}){return {prepare_base(access,{},std::move(settings))};}
public:
    BatchHost(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
    Batch actual_batch() const { return substitution_batch(); }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("batch fixture has no complete CheckAnalysis"); }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("batch fixture has no views"); }
    std::vector<Batch> batches() const override { return {substitution_batch()}; }
};
void window_contract() {
    auto rule=make_node<WindowsSubstitution>();
    auto definition = spec(); auto input = project(window("w"));
    auto wrapped = make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}}, input, false);
    check(wrapped->expressions().empty(), "source QueryPlan treats map values as opaque expression arguments");
    size_t visits = 0;
    wrapped->map_expressions([&](const Expression::Ptr &e) { ++visits; return e; });
    check(visits == 0 && wrapped->output().size() == input->output().size(), "definition map is not rewritten as ordinary expression fields");
    auto result = rule->apply(wrapped);
    auto resolved = CurrentAccess::get().cast<const WindowExpression>(projected(result));
    check(resolved && resolved->window_spec() == definition && !result->tree_pattern_bits().contains_pattern(TreePattern::WITH_WINDOW_DEFINITION),
          "named window becomes WindowExpression and wrapper removed despite unresolved frame");
    try { rule->apply(make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"W", definition}}, input, false)); throw std::runtime_error("undefined exact-case window accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "MISSING_WINDOW_SPECIFICATION" && e.sql_state == "42P20" && e.parameters.at("windowName") == "w", "source missing window diagnostic"); }
    auto inner_definition = spec(2);
    auto nested = make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}},
        make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", inner_definition}}, project(window("w")), false), false);
    auto inner = CurrentAccess::get().cast<const WindowExpression>(projected(rule->apply(nested)));
    check(inner && inner->window_spec() == inner_definition, "postorder gives inner window definition precedence");
    for (bool pipe : {false, true}) {
        auto marked = project(window("w")); marked->set_analyzed();
        auto transformed = rule->apply(make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}}, marked, pipe));
        check(bool(CurrentAccess::get().cast<const WindowExpression>(projected(transformed))) == pipe,
              "normal path skips analyzed child; pipe transforms current child expression as source");
    }
    auto subtree = make_node<SubqueryAlias>("t", project(window("w")));
    auto pipe = rule->apply(make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", definition}}, subtree, true));
    check(pipe->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WINDOW_EXPRESSION), "pipe transform does not recursively rewrite plan descendants");
}
void ordinals_and_descriptors() {
    auto one = integer(0);
    Origin literal_origin; literal_origin.line = 7;
    one = CurrentOrigin::with_origin(literal_origin, [] { return integer(0); });
    auto big = make_node<Literal>(duckdb::Value::BIGINT(2));
    auto arithmetic = make_node<Add>(integer(1), integer(2));
    Origin order_origin; order_origin.line = 8;
    auto order = CurrentOrigin::with_origin(order_origin, [&] {
        return make_node<SortOrder>(one, SortDirection::descending(), NullOrdering::nulls_first(), Expression::Children{big},
                                          NativeOrderingBinding{duckdb::LogicalType::INTEGER, duckdb::LogicalType::INTEGER});
    });
    auto sort = make_node<Sort>(SortOrder::Ordering{order, make_node<SortOrder>(big, SortDirection::ascending()),
        make_node<SortOrder>(arithmetic, SortDirection::ascending())}, true, leaf());
    auto result = CurrentAccess::get().cast<const Sort>(make_node<SubstituteUnresolvedOrdinals>()->apply(sort));
    const auto ordinal = CurrentAccess::get().cast<const UnresolvedOrdinal>(result->order().at(0)->child());
    check(ordinal && ordinal->ordinal() == 0 && !ordinal->resolved() && ordinal->origin().line == 7 && result->order().at(0)->origin().line == 8,
          "only INTEGER position substituted, including zero, with literal/order origins preserved");
    check(result->global() && result->child() == sort->child() && result->order().at(0)->direction() == order->direction() &&
          result->order().at(0)->null_ordering() == order->null_ordering() && result->order().at(0)->same_order_expressions() == order->same_order_expressions() &&
          !result->order().at(0)->native_binding(), "sort fields preserved and obsolete native binding proof cleared");
    check(result->order().at(1) == sort->order().at(1) && result->order().at(2) == sort->order().at(2), "BIGINT and nested arithmetic literals not ordinals");
    SubstituteUnresolvedOrdinalsSettings off; off.order_by_ordinal = false; off.group_by_ordinal = false;
    check(make_node<SubstituteUnresolvedOrdinals>(off)->apply(sort) == sort, "order flag disables substitution");
    auto aggregate = make_node<Aggregate>(LogicalPlan::Expressions{integer(-1), big, arithmetic},
        Aggregate::AggregateList{make_node<Alias>(integer(9), "x")}, leaf());
    auto grouped = CurrentAccess::get().cast<const Aggregate>(make_node<SubstituteUnresolvedOrdinals>()->apply(aggregate));
    check(CurrentAccess::get().cast<const UnresolvedOrdinal>(grouped->grouping_expressions().at(0)) && grouped->grouping_expressions().at(1) == big &&
          grouped->aggregate_expressions() == aggregate->aggregate_expressions(), "group positions only; SELECT expressions preserved");
    check(make_node<SubstituteUnresolvedOrdinals>(off)->apply(aggregate) == aggregate, "group flag disables substitution");
    aggregate->set_analyzed(); check(make_node<SubstituteUnresolvedOrdinals>()->apply(aggregate) == aggregate, "already analyzed grouping is not substituted again");
    try { ordinal->data_type(); throw std::runtime_error("unresolved ordinal exposed a type"); } catch (const std::logic_error &) {}
    auto nullable_int = make_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto null_sort = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(nullable_int, SortDirection::ascending())}, false, leaf());
    auto null_result = CurrentAccess::get().cast<const Sort>(make_node<SubstituteUnresolvedOrdinals>()->apply(null_sort));
    check(null_result->order().at(0)->child() == nullable_int, "typed NULL integer is not a numeric ordinal");
}
void lazy_and_union() {
    auto value = integer();
    auto lazy = make_node<LazyExpression>(make_node<LazyExpression>(value));
    check(!lazy->resolved() && lazy->data_type() == value->data_type() && lazy->nullable() == value->nullable(), "lazy marker delegates type/null but stays unresolved");
    auto result = make_node<EliminateLazyExpression>()->apply(project(lazy));
    check(projected(result) == value, "postorder removes all nested lazy markers");
    auto done = project(lazy); done->set_analyzed();
    check(make_node<EliminateLazyExpression>()->apply(done) == done, "lazy removal uses resolve analyzed protection");
    auto child = leaf();
    auto single = make_node<Union>(LogicalPlan::Children{child});
    check(make_node<EliminateUnions>()->apply(single) == child, "single child union eliminated");
    auto many = make_node<Union>(LogicalPlan::Children{child, leaf()});
    check(make_node<EliminateUnions>()->apply(many) == many, "multi-child union retained");
}
void complete_batch() {
    AnalyzerSettings settings; settings.rule_executor.testing = true;
    auto host=make_node<BatchHost>(settings); auto batch = host->actual_batch();
    std::vector<std::string> names;
    for (const auto &rule : batch.rules) names.push_back(rule->rule_name());
    check(batch.name == "Substitution" && batch.strategy.kind == RuleExecutor<LogicalPlan>::Strategy::Kind::FixedPoint &&
          batch.strategy.max_iterations == 100 && batch.strategy.error_on_exceed && names == std::vector<std::string>{
            "org.apache.spark.sql.catalyst.optimizer.OptimizeUpdateFields", "org.apache.spark.sql.catalyst.analysis.CTESubstitution",
            "org.apache.spark.sql.catalyst.analysis.Analyzer$WindowsSubstitution", "org.apache.spark.sql.catalyst.analysis.EliminateUnions",
            "org.apache.spark.sql.catalyst.analysis.SubstituteUnresolvedOrdinals", "org.apache.spark.sql.catalyst.analysis.EliminateLazyExpression"},
          "actual first source batch has all six rules in exact order and source fixed-point strategy");
    auto base = make_node<UnresolvedAttribute>(std::vector<std::string>{"s"});
    auto inner = make_node<UpdateFields>(base, UpdateFields::Operations{make_node<WithField>("a", integer(1)), make_node<WithField>("a", integer(2))});
    auto outer = make_node<UpdateFields>(inner, UpdateFields::Operations{make_node<WithField>("b", integer(3))});
    auto definition = project(outer);
    auto body = make_node<Project>(Project::ProjectList{make_node<Alias>(window("w"), "w"),
        make_node<Alias>(make_node<LazyExpression>(integer()), "lazy")},
        make_node<UnresolvedRelation>(std::vector<std::string>{"c"}));
    auto sort = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(integer(), SortDirection::ascending())}, true,
        make_node<Union>(LogicalPlan::Children{body}));
    auto windows = make_node<WithWindowDefinition>(WithWindowDefinition::Definitions{{"w", spec()}}, sort, false);
    auto input = make_node<UnresolvedWith>(windows, UnresolvedWith::Relations{{"c", make_node<SubqueryAlias>("c", definition)}});
    AnalysisHelperContext::TestingScope testing(true);
    auto tracker=make_node<QueryPlanningTracker>();
    auto result = AnalysisHelperContext::mark_in_analyzer([&] { return host->execute_and_track(input, *tracker); });
    auto with = CurrentAccess::get().cast<const WithCTE>(result);
    check(with && !result->analyzed() && !result->tree_pattern_bits().contains_any_pattern({TreePattern::UNRESOLVED_WITH, TreePattern::WITH_WINDOW_DEFINITION,
          TreePattern::UNION, TreePattern::LAZY_EXPRESSION, TreePattern::UNRESOLVED_WINDOW_EXPRESSION}), "real fixed-point batch performs all substitutions without declaring analysis success");
    auto alias = CurrentAccess::get().cast<const SubqueryAlias>(with->cte_defs().at(0)->child());
    auto updated = CurrentAccess::get().cast<const UpdateFields>(projected(alias->child()));
    check(updated && updated->struct_expr() == base && updated->field_ops().size() == 2 && !updated->native_binding(),
          "early native-unbound UpdateFields dedup/flatten works after CTE exposes definition children");
    check(tracker->rules().size() == 6 && !QueryPlanningTracker::get() && AnalysisHelperContext::in_analyzer() == 0,
          "all six rules execute through real tracker and scopes restore");
}
} // namespace

TEST(CatalystSubstitutionBatch, WindowContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { window_contract(); });
}

TEST(CatalystSubstitutionBatch, OrdinalsAndDescriptors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { ordinals_and_descriptors(); });
}

TEST(CatalystSubstitutionBatch, LazyAndUnion) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { lazy_and_union(); });
}

TEST(CatalystSubstitutionBatch, CompleteBatch) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { complete_batch(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
