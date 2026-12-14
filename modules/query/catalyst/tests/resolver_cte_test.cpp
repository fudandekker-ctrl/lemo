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
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Closure,class... Args> auto make_closure(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return Closure::make(access,std::forward<Args>(args)...);}

using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto name(const std::string &text) { return make_node<UnresolvedAttribute>(std::vector<std::string>{text}); }
auto relation(const std::string &text) { return make_node<UnresolvedRelation>(std::vector<std::string>{text}); }
auto constant(int value) {
    return make_node<Project>(Project::ProjectList{make_node<Alias>(
        make_node<Literal>(duckdb::Value::INTEGER(value)), "v")}, make_node<OneRowRelation>());
}
auto select(Plan child) { return make_node<Project>(Project::ProjectList{name("v")}, std::move(child)); }
auto definition(const std::string &text, Plan body) { return std::make_pair(text, make_node<SubqueryAlias>(text, std::move(body))); }
std::vector<PlanningBorrow<const CTERelationRef>> references(const Plan &plan) {
    std::vector<PlanningBorrow<const CTERelationRef>> result;
    if (auto ref = CurrentAccess::get().cast<const CTERelationRef>(plan)) result.push_back(ref);
    for (const auto &child : plan->children()) {
        auto found = references(child); result.insert(result.end(), found.begin(), found.end());
    }
    return result;
}
size_t hosts(const Plan &plan) {
    size_t count = dynamic_cast<const WithCTE *>(&*plan) ? 1 : 0;
    for (const auto &child : plan->children()) count += hosts(child);
    return count;
}
void declaration_order_and_identity() {
    auto first = constant(1);
    auto second = select(relation("FIRST"));
    auto input = make_node<UnresolvedWith>(select(relation("second")),
        UnresolvedWith::Relations{definition("first", first), definition("second", second)});
    auto resolver=make_node<Resolver>(nullptr);
    auto result = CurrentAccess::get().cast<const WithCTE>(resolver->resolve(input));
    check(result && result->resolved() && result->cte_defs().size() == 2 && hosts(result) == 1,
          "definitions are collected under one resolved root WithCTE");
    const auto defs = result->cte_defs();
    auto lower_refs = references(defs[1]);
    auto main_refs = references(result->plan());
    check(lower_refs.size() == 1 && lower_refs[0]->cte_id() == defs[0]->id() &&
          main_refs.size() == 1 && main_refs[0]->cte_id() == defs[1]->id(),
          "later definition resolves earlier name before main query resolves later name");
    check(defs[0]->output().at(0)->expr_id() != defs[1]->output().at(0)->expr_id() &&
          defs[1]->output().at(0)->expr_id() != result->output().at(0)->expr_id() &&
          defs[0]->output().at(0)->expr_id() != first->output().at(0)->expr_id(),
          "definition mapping is isolated and each CTE reference obtains fresh output identity");
    check(main_refs[0]->output().at(0)->qualifier() == defs[1]->output().at(0)->qualifier(),
          "reference node preserves definition output qualification before reference alias wrapping");
    make_node<ResolutionValidator>()->validate_plan(result);
    auto inlined = make_node<InlineCTE>(true,true)->apply(result);
    check(inlined->resolved() && references(inlined).empty(),
          "actual resolver output can be consumed by existing InlineCTE preparation");
}
void nested_shadow_and_collection() {
    auto inner = make_node<UnresolvedWith>(select(relation("same")),
        UnresolvedWith::Relations{definition("same", constant(2))});
    auto input = make_node<UnresolvedWith>(select(inner),
        UnresolvedWith::Relations{definition("same", constant(1))});
    auto resolver=make_node<Resolver>(nullptr);
    auto result = CurrentAccess::get().cast<const WithCTE>(resolver->resolve(input));
    auto defs = result->cte_defs();
    auto used = references(result->plan());
    check(defs.size() == 2 && hosts(result) == 1 && used.size() == 1 && used[0]->cte_id() == defs[1]->id(),
          "inner definition shadows outer but all definitions merge into the root host");
    auto visible = resolver->get_cte_registry()->resolve_cte_name("SAME");
    check(visible && (*visible)->id() == defs[0]->id(),
          "leaving inner scope restores outer visibility despite collecting inner definition");
    make_node<ResolutionValidator>()->validate_plan(result);
    auto nested_definition = make_node<UnresolvedWith>(select(relation("inner")),
        UnresolvedWith::Relations{definition("inner", constant(3))});
    auto nested_input = make_node<UnresolvedWith>(select(relation("outer")),
        UnresolvedWith::Relations{definition("outer", nested_definition)});
    auto nested=make_node<Resolver>(nullptr);
    auto resolved = CurrentAccess::get().cast<const WithCTE>(nested->resolve(nested_input));
    check(resolved->cte_defs().size() == 2 && hosts(resolved) == 1 &&
          !nested->get_cte_registry()->resolve_cte_name("inner") &&
          nested->get_cte_registry()->resolve_cte_name("outer").has_value(),
          "known definitions in definition bodies propagate without leaking visible names");
    make_node<ResolutionValidator>()->validate_plan(resolved);
}
void unused_and_failure_boundaries() {
    auto unused=make_node<Resolver>(nullptr);
    auto input = make_node<UnresolvedWith>(constant(2),
        UnresolvedWith::Relations{definition("unused", constant(1))});
    auto resolved = CurrentAccess::get().cast<const WithCTE>(unused->resolve(input));
    check(resolved->cte_defs().size() == 1 && references(resolved).empty(),
          "analysis retains unused definitions for later optimizer decision");
    auto forward = make_node<UnresolvedWith>(select(relation("a")),
        UnresolvedWith::Relations{definition("a", select(relation("b"))), definition("b", constant(1))});
    auto no_forward=make_node<Resolver>(nullptr);
    auto original_scope = no_forward->get_name_scopes()->top();
    auto original_registry_scope = no_forward->get_cte_registry()->current_scope();
    try { no_forward->resolve(forward); throw std::runtime_error("forward CTE was accepted"); }
    catch (const UnsupportedAnalysisPath &error) {
        check(error.feature().find("non-CTE relation: b") != std::string::npos,
              "forward name is not visible and cannot fabricate a catalog lookup result");
    }
    check(no_forward->get_name_scopes()->top() == original_scope &&
          no_forward->get_cte_registry()->current_scope() == original_registry_scope &&
          original_registry_scope->get_known_ctes().empty(),
          "definition failure restores nested scopes before registration");
    auto broken = make_node<Project>(Project::ProjectList{make_node<Alias>(name("missing"), "v")},
                                            make_node<OneRowRelation>());
    auto invalid_unused=make_node<Resolver>(nullptr);
    try {
        invalid_unused->resolve(make_node<UnresolvedWith>(constant(2),
            UnresolvedWith::Relations{definition("good", constant(1)), definition("bad_unused", broken)}));
        throw std::runtime_error("invalid unused definition was skipped");
    } catch (const AnalysisException &error) {
        check(error.sql_state == "42703", "unused definition is still analyzed and rejected");
    }
    check(invalid_unused->get_cte_registry()->current_scope()->get_known_ctes().size() == 1 &&
          !invalid_unused->get_cte_registry()->resolve_cte_name("bad_unused") &&
          invalid_unused->get_name_scopes()->top()->output().empty(),
          "source does not roll back previously registered definitions; failed resolver is discarded");
}
}

TEST(CatalystResolverCte, DeclarationOrderAndIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { declaration_order_and_identity(); });
}

TEST(CatalystResolverCte, NestedShadowAndCollection) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { nested_shadow_and_collection(); });
}

TEST(CatalystResolverCte, UnusedAndFailureBoundaries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { unused_and_failure_boundaries(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
