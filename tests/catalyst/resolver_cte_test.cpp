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
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/optimizer/inline_cte.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto name(const std::string &text) { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{text}); }
auto relation(const std::string &text) { return std::make_shared<UnresolvedRelation>(std::vector<std::string>{text}); }
auto constant(int value) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(
        std::make_shared<Literal>(duckdb::Value::INTEGER(value)), "v")}, std::make_shared<OneRowRelation>());
}
auto select(Plan child) { return std::make_shared<Project>(Project::ProjectList{name("v")}, std::move(child)); }
auto definition(const std::string &text, Plan body) { return std::make_pair(text, std::make_shared<const SubqueryAlias>(text, std::move(body))); }
std::vector<std::shared_ptr<const CTERelationRef>> references(const Plan &plan) {
    std::vector<std::shared_ptr<const CTERelationRef>> result;
    if (auto ref = std::dynamic_pointer_cast<const CTERelationRef>(plan)) result.push_back(ref);
    for (const auto &child : plan->children()) {
        auto found = references(child); result.insert(result.end(), found.begin(), found.end());
    }
    return result;
}
size_t hosts(const Plan &plan) {
    size_t count = dynamic_cast<const WithCTE *>(plan.get()) ? 1 : 0;
    for (const auto &child : plan->children()) count += hosts(child);
    return count;
}
void declaration_order_and_identity() {
    auto first = constant(1);
    auto second = select(relation("FIRST"));
    auto input = std::make_shared<UnresolvedWith>(select(relation("second")),
        UnresolvedWith::Relations{definition("first", first), definition("second", second)});
    Resolver resolver(nullptr);
    auto result = std::dynamic_pointer_cast<const WithCTE>(resolver.resolve(input));
    check(result && result->resolved() && result->cte_defs().size() == 2 && hosts(result) == 1,
          "definitions are collected under one resolved root WithCTE");
    const auto defs = result->cte_defs();
    auto lower_refs = references(defs[1]);
    auto main_refs = references(result->plan());
    check(lower_refs.size() == 1 && lower_refs[0]->cte_id() == defs[0]->id() &&
          main_refs.size() == 1 && main_refs[0]->cte_id() == defs[1]->id(),
          "later definition resolves earlier name before main query resolves later name");
    check(defs[0]->output()[0]->expr_id() != defs[1]->output()[0]->expr_id() &&
          defs[1]->output()[0]->expr_id() != result->output()[0]->expr_id() &&
          defs[0]->output()[0]->expr_id() != first->output()[0]->expr_id(),
          "definition mapping is isolated and each CTE reference obtains fresh output identity");
    check(main_refs[0]->output()[0]->qualifier() == defs[1]->output()[0]->qualifier(),
          "reference node preserves definition output qualification before reference alias wrapping");
    ResolutionValidator{}.validate_plan(result);
    auto inlined = InlineCTE(true, true).apply(result);
    check(inlined->resolved() && references(inlined).empty(),
          "actual resolver output can be consumed by existing InlineCTE preparation");
}
void nested_shadow_and_collection() {
    auto inner = std::make_shared<UnresolvedWith>(select(relation("same")),
        UnresolvedWith::Relations{definition("same", constant(2))});
    auto input = std::make_shared<UnresolvedWith>(select(inner),
        UnresolvedWith::Relations{definition("same", constant(1))});
    Resolver resolver(nullptr);
    auto result = std::dynamic_pointer_cast<const WithCTE>(resolver.resolve(input));
    auto defs = result->cte_defs();
    auto used = references(result->plan());
    check(defs.size() == 2 && hosts(result) == 1 && used.size() == 1 && used[0]->cte_id() == defs[1]->id(),
          "inner definition shadows outer but all definitions merge into the root host");
    auto visible = resolver.get_cte_registry().resolve_cte_name("SAME");
    check(visible && (*visible)->id() == defs[0]->id(),
          "leaving inner scope restores outer visibility despite collecting inner definition");
    ResolutionValidator{}.validate_plan(result);
    auto nested_definition = std::make_shared<UnresolvedWith>(select(relation("inner")),
        UnresolvedWith::Relations{definition("inner", constant(3))});
    auto nested_input = std::make_shared<UnresolvedWith>(select(relation("outer")),
        UnresolvedWith::Relations{definition("outer", nested_definition)});
    Resolver nested(nullptr);
    auto resolved = std::dynamic_pointer_cast<const WithCTE>(nested.resolve(nested_input));
    check(resolved->cte_defs().size() == 2 && hosts(resolved) == 1 &&
          !nested.get_cte_registry().resolve_cte_name("inner") &&
          nested.get_cte_registry().resolve_cte_name("outer").has_value(),
          "known definitions in definition bodies propagate without leaking visible names");
    ResolutionValidator{}.validate_plan(resolved);
}
void unused_and_failure_boundaries() {
    Resolver unused(nullptr);
    auto input = std::make_shared<UnresolvedWith>(constant(2),
        UnresolvedWith::Relations{definition("unused", constant(1))});
    auto resolved = std::dynamic_pointer_cast<const WithCTE>(unused.resolve(input));
    check(resolved->cte_defs().size() == 1 && references(resolved).empty(),
          "analysis retains unused definitions for later optimizer decision");
    auto forward = std::make_shared<UnresolvedWith>(select(relation("a")),
        UnresolvedWith::Relations{definition("a", select(relation("b"))), definition("b", constant(1))});
    Resolver no_forward(nullptr);
    auto original_scope = no_forward.get_name_scopes().top();
    auto original_registry_scope = no_forward.get_cte_registry().current_scope();
    try { no_forward.resolve(forward); throw std::runtime_error("forward CTE was accepted"); }
    catch (const UnsupportedAnalysisPath &error) {
        check(error.feature().find("non-CTE relation: b") != std::string::npos,
              "forward name is not visible and cannot fabricate a catalog lookup result");
    }
    check(no_forward.get_name_scopes().top() == original_scope &&
          no_forward.get_cte_registry().current_scope() == original_registry_scope &&
          original_registry_scope->get_known_ctes().empty(),
          "definition failure restores nested scopes before registration");
    auto broken = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(name("missing"), "v")},
                                            std::make_shared<OneRowRelation>());
    Resolver invalid_unused(nullptr);
    try {
        invalid_unused.resolve(std::make_shared<UnresolvedWith>(constant(2),
            UnresolvedWith::Relations{definition("good", constant(1)), definition("bad_unused", broken)}));
        throw std::runtime_error("invalid unused definition was skipped");
    } catch (const AnalysisException &error) {
        check(error.sql_state == "42703", "unused definition is still analyzed and rejected");
    }
    check(invalid_unused.get_cte_registry().current_scope()->get_known_ctes().size() == 1 &&
          !invalid_unused.get_cte_registry().resolve_cte_name("bad_unused") &&
          invalid_unused.get_name_scopes().top()->output().empty(),
          "source does not roll back previously registered definitions; failed resolver is discarded");
}
}
int main() {
    try { declaration_order_and_identity(); nested_shadow_and_collection(); unused_and_failure_boundaries();
          std::cout << "Resolver CTE contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
