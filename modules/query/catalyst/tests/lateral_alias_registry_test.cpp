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
#include "lemo/catalyst/analysis/resolver/lateral_column_alias_registry_impl.hpp"
#include "lemo/catalyst/analysis/resolver/lateral_column_alias_prohibited_registry.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool v,const char *m) { if (!v) throw std::runtime_error(m); }
auto literal_alias(const char *name) { return make_node<Alias>(make_node<Literal>(duckdb::Value(1)),name); }
template<class Error,class F> void rejects(F f) { try { f(); } catch (const Error &) { return; } throw std::runtime_error("missing error"); }
void chains() {
    auto registry=make_node<LateralColumnAliasRegistryImpl>(std::vector<AttributePtr>{});
    auto a=registry->with_new_lca_scope([] { return literal_alias("a"); });
    auto b=registry->with_new_lca_scope([&] { return make_node<Alias>(registry->get_attribute("A").value(),"b"); });
    auto c=registry->with_new_lca_scope([&] { return make_node<Alias>(registry->get_attribute("b").value(),"c"); });
    auto d=registry->with_new_lca_scope([&] {
        registry->get_attribute("a");return make_node<Alias>(registry->get_attribute("c").value(),"d");
    });
    auto independent=registry->with_new_lca_scope([] { return literal_alias("independent"); });
    const auto &levels=registry->get_alias_dependency_levels();
    check(levels.size()==4 && levels.at(0)==std::vector<LateralColumnAliasRegistry::AliasPtr>{a,independent} && levels.at(1).at(0)==b && levels.at(2).at(0)==c && levels.at(3).at(0)==d,"dependency uses maximum referenced level plus one and preserves order");
    check(!registry->get_attribute("missing") && registry->get_attribute("B").value()->expr_id()==b->expr_id(),"case-insensitive lookup and miss");
    check(!registry->is_attribute_laterally_referenced(a->to_attribute()),"lookup does not automatically mark referenced alias");
    registry->mark_attribute_laterally_referenced(a->to_attribute());
    check(registry->is_attribute_laterally_referenced(a->to_attribute()),"explicit mark uses structural attribute equality");
    check(!registry->is_attribute_laterally_referenced(a->to_attribute()->with_name("renamed")),"same ExprId with changed name is not equal in source HashSet");
    check(!registry->is_attribute_laterally_referenced(a->to_attribute()->with_nullability(!a->nullable())),"same ExprId with changed nullability is not equal");
}
void ambiguity_and_failures() {
    auto a=make_node<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto duplicate=make_node<LateralColumnAliasRegistryImpl>(std::vector<AttributePtr>{a,a});
    try { duplicate->get_attribute("A");throw std::runtime_error("ambiguous input accepted"); }
    catch (const AnalysisException &e) { check(e.condition=="AMBIGUOUS_LATERAL_COLUMN_ALIAS" && e.sql_state=="42702" && e.parameters.at("n")=="2" && e.parameters.at("name")=="`A`","source structured ambiguity including duplicate attributes"); }
    auto generated=a->with_name("__auto_generated_subquery_name.x");
    auto generated_names=make_node<LateralColumnAliasRegistryImpl>(std::vector<AttributePtr>{generated,generated});
    try { generated_names->get_attribute(generated->name());throw std::runtime_error("missing generated-name ambiguity"); }
    catch (const AnalysisException &e) { check(e.parameters.at("name")=="`x`","source toSQLId removes generated qualifier in diagnostics"); }
    auto aliases=make_node<LateralColumnAliasRegistryImpl>(std::vector<AttributePtr>{});
    aliases->with_new_lca_scope([] { return literal_alias("x"); });
    aliases->with_new_lca_scope([] { return literal_alias("X"); });
    rejects<AnalysisException>([&] { aliases->get_attribute("x"); });
    auto registry=make_node<LateralColumnAliasRegistryImpl>(std::vector<AttributePtr>{});
    registry->with_new_lca_scope([] { return literal_alias("a"); });
    rejects<std::runtime_error>([&] { registry->with_new_lca_scope([&]() -> LateralColumnAliasRegistry::AliasPtr { registry->get_attribute("a");throw std::runtime_error("body failed"); }); });
    check(registry->get_alias_dependency_levels().size()==1,"failed body does not register an alias");
    auto next=registry->with_new_lca_scope([] { return literal_alias("next"); });
    check(!registry->get_alias_dependency_levels().at(0).empty() && registry->get_alias_dependency_levels().at(0).back()==next,"failed dependency scope is popped before next alias");
    rejects<UnsupportedMetadataOperation>([&] { registry->get_attribute("中文"); });
    auto nested=make_node<LateralColumnAliasRegistryImpl>(std::vector<AttributePtr>{});
    auto outer=nested->with_new_lca_scope([&] { nested->with_new_lca_scope([] { return literal_alias("inner"); });return literal_alias("outer"); });
    check(nested->get_alias_dependency_levels().at(0).size()==2 && nested->get_alias_dependency_levels().at(0).back()==outer,"nested alias dependency scopes register in completion order");
}
void disabled() {
    auto registry=make_node<LateralColumnAliasProhibitedRegistry>();int calls=0;
    auto alias=literal_alias("a");
    check(registry->with_new_lca_scope([&] { ++calls;return alias; })==alias && calls==1,"disabled registry evaluates body exactly once without registration");
    rejects<CatalystInternalError>([&] { registry->get_attribute("a"); });
    rejects<CatalystInternalError>([&] { registry->get_alias_dependency_levels(); });
    rejects<CatalystInternalError>([&] { registry->mark_attribute_laterally_referenced(alias->to_attribute()); });
    rejects<CatalystInternalError>([&] { registry->is_attribute_laterally_referenced(alias->to_attribute()); });
}
}

TEST(CatalystLateralAliasRegistry, Chains) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { chains(); });
}

TEST(CatalystLateralAliasRegistry, AmbiguityAndFailures) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { ambiguity_and_failures(); });
}

TEST(CatalystLateralAliasRegistry, Disabled) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { disabled(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
