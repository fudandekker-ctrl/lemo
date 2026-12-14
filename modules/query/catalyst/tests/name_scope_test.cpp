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
#include "lemo/catalyst/analysis/resolver/name_scope.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/util/string_utils.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Closure,class... Args> auto make_closure(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return Closure::make(access,std::forward<Args>(args)...);}

using namespace lemo::catalyst;
namespace d=duckdb;
void check(bool v,const char *m) { if (!v) throw std::runtime_error(m); }
auto attr(const char *name,std::vector<std::string> qualifier={}) { return make_node<AttributeReference>(name,d::LogicalType::INTEGER,true,Metadata{},ExprId::new_expr_id(),std::move(qualifier)); }
template<class F> void error(F f,const char *condition,const char *state) {
    try { f(); } catch (const AnalysisException &e) { check(e.condition==condition && e.sql_state==state,"source diagnostic identity");return; }
    throw std::runtime_error("missing analysis diagnostic");
}
void ordinary_names() {
    auto empty=make_node<NameScope>();
    check(empty->output().empty() && empty->resolve_multipart_name({"x"}).candidates.empty() && empty->find_attributes_by_name("x").empty(),"empty scope name miss");
    auto a=attr("Col"),other=attr("col"),qualified=attr("Q",{"catalog","database","table"});
    auto scope=make_node<NameScope>(std::vector<AttributePtr>{a,a,other,qualified});
    check(scope->find_attributes_by_name("COL")==std::vector<AttributePtr>{a,a,other},"one-part lookup keeps every matching output position");
    auto target=scope->resolve_multipart_name({"COL"});
    check(target.candidates.size()==2 && CurrentAccess::get().cast<const AttributeReference>(target.candidates[0])->name()=="COL","candidate resolution deduplicates identical attributes and uses query spelling");
    error([&] { target.pick_candidate(*make_node<UnresolvedAttribute>(std::vector<std::string>{"COL"})); },"AMBIGUOUS_REFERENCE","42704");
    for (const auto &parts:std::vector<std::vector<std::string>>{{"table","Q"},{"database","table","Q"},{"catalog","database","table","Q"}})
        check(scope->resolve_multipart_name(parts).pick_candidate(*make_node<UnresolvedAttribute>(parts))->semantic_equals(*qualified),"multipart qualifier suffix resolution");
    check(scope->has_attribute_with_id(a->expr_id()) && !scope->has_attribute_with_id(ExprId::new_expr_id()),"full expression identity membership");
    NameScopeSettings settings;settings.name_comparator=make_closure<NameScopeSettings::NameComparator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &left,const std::string &right)->bool{return left==right;});
    auto sensitive=make_node<NameScope>(std::vector<AttributePtr>{a},settings);
    check(sensitive->resolve_multipart_name({"col"},false).candidates.empty() && sensitive->resolve_multipart_name({"Col"},false).candidates.size()==1,"captured comparator applies to final matching");
}
void fields_and_lca() {
    const auto type=d::LogicalType::STRUCT({{"Field",d::LogicalType::INTEGER}});
    auto structure=make_node<AttributeReference>("s",type);
    auto scope=make_node<NameScope>(std::vector<AttributePtr>{structure});
    auto field=scope->resolve_multipart_name({"s","Field"});
    check(field.alias_name=="Field" && field.candidates.size()==1 && dynamic_cast<const GetStructField *>(&*field.candidates[0]),"single extraction Alias is separated into child candidate and alias name");
    auto alias=scope->lca_registry()->with_new_lca_scope([&] { return make_node<Alias>(structure,"later"); });
    auto lateral=scope->resolve_multipart_name({"later","Field"});
    check(lateral.alias_name=="Field" && lateral.lateral_attribute_reference && (*lateral.lateral_attribute_reference)->expr_id()==alias->expr_id(),"LCA fallback preserves referenced root attribute and nested field extraction");
    check(!scope->lca_registry()->is_attribute_laterally_referenced(alias->to_attribute()),"name scope lookup does not mark lateral reference on caller's behalf");
    check(scope->resolve_multipart_name({"later"},false).candidates.empty(),"caller can prohibit LCA fallback");
    auto ordinary=attr("same");auto priority=make_node<NameScope>(std::vector<AttributePtr>{ordinary});
    priority->lca_registry()->with_new_lca_scope([] { return make_node<Alias>(make_node<Literal>(d::Value(1)),"same"); });
    auto local=priority->resolve_multipart_name({"same"});
    check(!local.lateral_attribute_reference && local.candidates.at(0)->semantic_equals(*ordinary),"ordinary column wins over lateral alias even when registry has same name");
    NameScopeSettings disabled;disabled.lateral_column_alias_implicit_enabled=false;auto no_lca=make_node<NameScope>(std::vector<AttributePtr>{ordinary},disabled);
    check(no_lca->resolve_multipart_name({"missing"},false).candidates.empty(),"disabled caller bypasses registry on miss");
    try { no_lca->resolve_multipart_name({"missing"});throw std::runtime_error("prohibited registry accessed silently"); } catch (const CatalystInternalError &) {}
}
void diagnostics() {
    check(StringUtils::order_suggested_identifiers_by_similarity("b",{{"c1"},{"v1","c2"},{"v2.c2"}})==std::vector<std::string>{"`c1`","`v2.c2`","`v1`.`c2`"},"SPARK-43841 mixed multipart identifiers preserve source suggestion order");
    NameTarget empty;
    error([&] { empty.pick_candidate(*make_node<UnresolvedAttribute>(std::vector<std::string>{"missing"})); },"UNRESOLVED_COLUMN.WITHOUT_SUGGESTION","42703");
    NameTarget target;target.output={attr("distant",{"db","t"}),attr("column",{"db","t"}),attr("close",{"db","t"})};
    try { target.pick_candidate(*make_node<UnresolvedAttribute>(std::vector<std::string>{"colum"}));throw std::runtime_error("missing diagnostic"); }
    catch (const AnalysisException &e) {
        check(e.condition=="UNRESOLVED_COLUMN.WITH_SUGGESTION" && e.parameters.at("objectName")=="`colum`" && e.parameters.at("proposal").find("`column`")==0,"shared qualifier stripped and closest proposal first");
    }
    auto b=attr("x",{"b"}),a=attr("x",{"a"});NameTarget ambiguous{{b,a},{},{},{}};
    try { ambiguous.pick_candidate(*make_node<UnresolvedAttribute>(std::vector<std::string>{"x"}));throw std::runtime_error("missing ambiguity"); }
    catch (const AnalysisException &e) { check(e.parameters.at("referenceNames")=="[`a`.`x`, `b`.`x`]","ambiguity reference names are sorted"); }
    NameTarget same{{a},{},{},{a}},copied{{a->clone()},{},{},{a}};
    check(same==copied && same.pick_candidate(*make_node<UnresolvedAttribute>(std::vector<std::string>{"x"}))==a,"NameTarget value equality uses structural expressions");
}
void stacks() {
    auto stack=make_node<NameScopeStack>();auto initial=stack->top();auto a=attr("a"),b=attr("b");stack->overwrite_top({a});auto outer=stack->top();
    check(initial!=outer && initial->output().empty(),"overwrite creates immutable scope snapshot");
    const auto value=stack->with_new_scope([&] { check(stack->top()->output().empty(),"fresh child starts empty");stack->overwrite_top({b});return 7; });
    check(value==7 && stack->top()==outer && stack->top()->output()==std::vector<AttributePtr>{a},"normal scope exit restores overwritten outer snapshot");
    bool propagated = false;
    try { stack->with_new_scope([&] { stack->overwrite_top({b});throw std::runtime_error("expected"); }); }
    catch (const std::runtime_error &error) { propagated = std::string(error.what()) == "expected"; }
    check(propagated && stack->top()==outer,"exception propagates and restores name scope stack");
}
}

TEST(CatalystNameScope, OrdinaryNames) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { ordinary_names(); });
}

TEST(CatalystNameScope, FieldsAndLca) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { fields_and_lca(); });
}

TEST(CatalystNameScope, Diagnostics) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { diagnostics(); });
}

TEST(CatalystNameScope, Stacks) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { stacks(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
