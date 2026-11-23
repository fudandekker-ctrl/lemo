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
#include "cspark/catalyst/analysis/cte_substitution.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/optimizer/inline_cte.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
auto table(std::string name) { return std::make_shared<UnresolvedRelation>(std::vector<std::string>{std::move(name)}); }
auto value(int n) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(
        std::make_shared<Literal>(duckdb::Value::INTEGER(n)), "x")}, std::make_shared<OneRowRelation>());
}
auto with(Plan body, std::vector<std::pair<std::string, Plan>> definitions, bool recursive = false) {
    UnresolvedWith::Relations relations;
    for (const auto &[name, child] : definitions) relations.emplace_back(name, std::make_shared<SubqueryAlias>(name, child));
    return std::make_shared<UnresolvedWith>(std::move(body), std::move(relations), recursive);
}
std::vector<std::shared_ptr<const CTERelationRef>> refs(const Plan &p) {
    std::vector<std::shared_ptr<const CTERelationRef>> result;
    p->foreach_with_subqueries([&](const Plan &node) {
        if (auto ref = std::dynamic_pointer_cast<const CTERelationRef>(node)) result.push_back(ref);
    });
    return result;
}
std::shared_ptr<const WithCTE> grouped(const Plan &p) {
    auto result = std::dynamic_pointer_cast<const WithCTE>(p); check(bool(result), "expected WithCTE"); return result;
}
Plan legacy_fixed_point(Plan plan) {
    CTESubstitutionSettings settings; settings.precedence_policy = LegacyBehaviorPolicy::LEGACY;
    CTESubstitution rule(settings);
    for (int i = 0; i != 10; ++i) {
        auto next = rule.apply(plan);
        if (next->fast_equals(*plan)) return next;
        plan = next;
    }
    throw std::runtime_error("legacy substitution did not converge");
}
void order_visibility_and_identity() {
    CTESubstitution rule;
    auto untouched = value(1); check(rule.apply(untouched) == untouched, "no UNRESOLVED_WITH returns original");
    auto input = with(table("c"), {{"a", value(1)}, {"b", table("a")}, {"c", table("b")}, {"unused", value(9)}});
    auto result = grouped(rule.apply(input)); auto defs = result->cte_defs();
    check(defs.size() == 4 && refs(defs[1]).at(0)->cte_id() == defs[0]->id() &&
          refs(defs[2]).at(0)->cte_id() == defs[1]->id() && refs(result->plan()).at(0)->cte_id() == defs[2]->id(),
          "definitions remain dependency ordered and unused definitions retained");
    auto alias = std::dynamic_pointer_cast<const SubqueryAlias>(result->plan());
    check(alias && alias->alias() == "c" && !input->analyzed() && !result->analyzed(), "reference alias retained for hints, rule does not accept analysis");
    check(!refs(defs[1]).at(0)->recursive(), "ordinary references not recursive");
    auto qualified = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"ns", "a"});
    auto q = grouped(rule.apply(with(qualified, {{"a", value(1)}})));
    check(q->plan() == qualified, "multipart table names do not bind as CTE");
    auto forward = grouped(rule.apply(with(table("a"), {{"a", table("b")}, {"b", value(2)}})));
    check(forward->cte_defs()[0]->child()->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_RELATION), "forward reference left for relation resolution, never bound to later def");
    auto isolation = rule.apply(std::make_shared<Union>(LogicalPlan::Children{with(table("a"), {{"a", value(1)}}), table("a")}));
    auto union_plan = std::dynamic_pointer_cast<const Union>(isolation);
    check(union_plan && dynamic_cast<const WithCTE *>(union_plan->children()[0].get()) &&
          dynamic_cast<const UnresolvedRelation *>(union_plan->children()[1].get()), "CTE names do not escape sibling query scope");
    auto inlined = InlineCTE(true, false).apply(rule.apply(with(table("a"), {{"a", value(1)}})));
    check(refs(inlined).empty() && !inlined->tree_pattern_bits().contains_pattern(TreePattern::CTE), "real InlineCTE consumes substitution output for resolved definition");
}
void grouping_and_precedence() {
    CTESubstitution rule;
    auto nested = with(table("b"), {{"a", value(1)}, {"b", with(table("a"), {{"a", value(2)}})}});
    auto result = grouped(rule.apply(nested)); auto defs = result->cte_defs();
    check(defs.size() == 3 && refs(defs[2]).at(0)->cte_id() == defs[1]->id(), "inner definition shadows earlier outer definition");
    auto legacy = legacy_fixed_point(nested);
    check(!legacy->tree_pattern_bits().contains_pattern(TreePattern::CTE) && !legacy->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH) && refs(legacy).empty(),
          "legacy path inlines and converges instead of gathering WithCTE");
    std::vector<int32_t> values;
    legacy->foreach([&](const Plan &p) {
        for (const auto &e : p->expressions()) e->foreach([&](const Expression::Ptr &x) {
            if (auto literal = dynamic_cast<const Literal *>(x.get())) values.push_back(literal->value().GetValue<int32_t>());
        });
    });
    check(values == std::vector<int32_t>{1}, "legacy outer definition wins nested conflict");
    CTESubstitutionSettings exception; exception.precedence_policy = LegacyBehaviorPolicy::EXCEPTION;
    try { CTESubstitution(exception).apply(nested); throw std::runtime_error("nested conflict accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "AMBIGUOUS_ALIAS_IN_NESTED_CTE" && e.sql_state == "42KD0" &&
        e.parameters.at("name") == "`a`" && e.parameters.at("config") == "\"spark.sql.legacy.ctePrecedencePolicy\"" &&
        e.parameters.at("docroot") == "https://spark.apache.org/docs/latest", "source ambiguous alias condition"); }
    auto from = with(std::make_shared<SubqueryAlias>("from", with(table("a"), {{"a", value(2)}})), {{"a", value(1)}});
    check(bool(CTESubstitution(exception).apply(from)), "EXCEPTION permits nested FROM scope as source startOfQuery false");
    auto both = std::make_shared<Union>(LogicalPlan::Children{with(table("a"), {{"a", value(1)}}), with(table("b"), {{"b", value(2)}})});
    auto placed = std::dynamic_pointer_cast<const SubqueryAlias>(rule.apply(std::make_shared<SubqueryAlias>("root", both)));
    check(placed && grouped(placed->child())->cte_defs().size() == 2 &&
          dynamic_cast<const Union *>(grouped(placed->child())->plan().get()), "WithCTE gathers at first common parent below outer operator");
}
template<bool Preserve> class CommandFixture final : public std::conditional_t<Preserve, CTEInChildren<UnaryCommand>, UnaryCommand> {
    using Base = std::conditional_t<Preserve, CTEInChildren<UnaryCommand>, UnaryCommand>;
public:
    explicit CommandFixture(Plan child) : Base(std::move(child)) {}
    std::string node_name() const override { return Preserve ? "CTECommandFixture" : "InlineCommandFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    typename LogicalPlan::JsonFields json_fields() const override { return {}; }
protected:
    typename LogicalPlan::Expressions expression_arguments() const override { return {}; }
    Plan copy_with_children(typename LogicalPlan::Children children) const override { return std::make_shared<CommandFixture>(children.at(0)); }
    Plan copy_with_expressions(typename LogicalPlan::Expressions) const override { return std::make_shared<CommandFixture>(this->child()); }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
void commands_and_recursion() {
    CTESubstitution rule;
    auto preserved = rule.apply(with(std::make_shared<CommandFixture<true>>(table("a")), {{"a", value(1)}}));
    auto command = std::dynamic_pointer_cast<const CommandFixture<true>>(preserved);
    check(command && dynamic_cast<const WithCTE *>(command->child().get()), "CTEInChildren keeps command root and definitions in child");
    auto forced = rule.apply(with(std::make_shared<CommandFixture<false>>(table("a")), {{"a", value(1)}}));
    check(!forced->tree_pattern_bits().contains_pattern(TreePattern::CTE), "non-CTEInChildren command forces inline");
    auto command_in_def = rule.apply(with(table("a"), {{"a", std::make_shared<CommandFixture<false>>(value(1))}}));
    check(!command_in_def->tree_pattern_bits().contains_pattern(TreePattern::CTE), "SPARK-51625 command within definition also forces inline");
    CTESubstitutionSettings settings; settings.legacy_inline_cte_in_commands = true;
    check(!CTESubstitution(settings).apply(with(std::make_shared<CommandFixture<true>>(table("a")), {{"a", value(1)}}))->tree_pattern_bits().contains_pattern(TreePattern::CTE),
          "legacy command configuration forces inline even CTEInChildren");
    auto multi = rule.apply(with(std::make_shared<Union>(LogicalPlan::Children{
        std::make_shared<CommandFixture<true>>(table("a")), std::make_shared<CommandFixture<true>>(table("a"))}), {{"a", value(1)}}));
    check(!multi->tree_pattern_bits().contains_pattern(TreePattern::CTE), "multiple commands force inline independently of marker");
    auto recursive = grouped(rule.apply(with(table("r"), {{"r", table("r")}}, true)));
    auto defs = recursive->cte_defs(); auto self = refs(defs[0]);
    check(self.size() == 1 && self[0]->recursive() && self[0]->cte_id() == defs[0]->id() &&
          !refs(recursive->plan())[0]->recursive(), "self reference has definition identity and recursive marker; external reference ordinary");
    settings.precedence_policy = LegacyBehaviorPolicy::LEGACY;
    try { CTESubstitution(settings).apply(with(table("r"), {{"r", table("r")}}, true)); throw std::runtime_error("recursive legacy accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "RECURSIVE_CTE_IN_LEGACY_MODE", "legacy recursive error identity"); }
    try { rule.apply(with(std::make_shared<CommandFixture<false>>(table("r")), {{"r", table("r")}}, true)); throw std::runtime_error("forced recursive accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "RECURSIVE_CTE_WHEN_INLINING_IS_FORCED", "forced recursive error identity"); }
}
void expression_subqueries() {
    CTESubstitution rule;
    auto scalar = std::make_shared<ScalarSubquery>(with(table("a"), {{"a", value(2)}}));
    auto outer = with(std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(scalar, "x")}, std::make_shared<OneRowRelation>()), {{"a", value(1)}});
    auto result = grouped(rule.apply(outer)); auto subqueries = result->plan()->subqueries();
    check(subqueries.size() == 1 && grouped(subqueries[0])->cte_defs().size() == 1 &&
          refs(subqueries[0]).back()->cte_id() != result->cte_defs()[0]->id(), "subquery owns separate WithCTE and inner name wins");
    auto inherited = std::make_shared<ScalarSubquery>(table("a"));
    auto inherited_result = grouped(rule.apply(with(std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(inherited, "x")},
        std::make_shared<OneRowRelation>()), {{"a", value(1)}})));
    check(refs(inherited_result->plan())[0]->cte_id() == inherited_result->cte_defs()[0]->id(), "outer CTE remains visible in expression subquery");
}
} // namespace
int main() {
    try { order_visibility_and_identity(); grouping_and_precedence(); commands_and_recursion(); expression_subqueries(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
