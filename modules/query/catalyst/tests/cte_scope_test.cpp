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
#include "lemo/catalyst/analysis/resolver/cte_scope.hpp"
#include "lemo/catalyst/analysis/resolver/resolves_operator_children.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Closure,class... Args> auto make_closure(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return Closure::make(access,std::forward<Args>(args)...);}

using namespace lemo::catalyst;
void check(bool v,const char *m) { if (!v) throw std::runtime_error(m); }
auto definition() { return make_node<CTERelationDef>(make_node<OneRowRelation>()); }
void maps() {
    IdentifierMap<int> map;
    check(!map.get("x") && !map.contains("X"),"empty identifier map");
    check(!map.put("NaMe",1) && map.get("NAME")==1 && map.put("name",2)==1,"normalized put/get and previous value");
    int calls=0;
    check(map.compute_if_absent("NAME",[&](const std::string &) { ++calls;return 99; })==2 && calls==0,"existing value suppresses computation");
    check(map.compute_if_absent("Other",[&](const std::string &key) { check(key=="other","callback receives normalized key");++calls;return 3; })==3 && calls==1,"missing compute inserts mapped key");
    map.add({"Third",4}).remove("THIRD");check(!map.contains("third") && map.entries().count("name"),"source add/remove and mapped iterator keys");
    IdentifierMap<std::shared_ptr<int>> nullable;
    nullable.put("Null",{});check(nullable.contains("NULL") && !nullable.get("null"),"stored null is absent for Option but present for contains");
    auto value=std::make_shared<int>(5);
    check(nullable.compute_if_absent("NULL",[&](const auto &) { return value; })==value,"compute replaces stored null");
    check(!nullable.compute_if_absent("absent",[](const auto &) { return std::shared_ptr<int>{}; }) && !nullable.contains("absent"),"computed null is not installed");
    try { map.get("中文");throw std::runtime_error("Unicode folding silently accepted"); } catch (const UnsupportedMetadataOperation &) {}
}
void scopes() {
    auto registry=make_node<CteRegistry>();auto root=registry->current_scope();auto upper=definition(),inner=definition(),deep=definition();
    check(root->is_root() && root->is_opaque(),"initial root is opaque");root->register_cte("Name",upper);
    auto result=registry->with_new_scope([&] {
        check(registry->resolve_cte_name("NAME")==upper,"upper CTE visible in transparent child");
        registry->current_scope()->register_cte("name",inner);
        check(registry->resolve_cte_name("Name")==inner,"lowest definition shadows upper");
        registry->with_new_scope([&] { registry->current_scope()->register_cte("Deep",deep); });
        check(!registry->resolve_cte_name("deep") && registry->current_scope()->get_known_ctes()==std::vector<CteScope::Definition>{inner,deep},"known child definitions merge without becoming visible");return 17;
    });
    check(result==17 && registry->current_scope()==root && registry->resolve_cte_name("name")==upper,"scope return value and outer visibility restore");
    check(root->get_known_ctes()==std::vector<CteScope::Definition>{upper,inner,deep},"definitions retain registration/merge order");
    auto isolated=definition();PlanningBorrow<const CteScope> retained;
    registry->with_new_scope(true,false,[&] {
        retained=registry->current_scope();check(registry->resolve_cte_name("name")==upper,"root flag alone does not block visibility");retained->register_cte("isolated",isolated);
    });
    check(retained->get_known_ctes()==std::vector<CteScope::Definition>{isolated} && root->get_known_ctes().size()==3,"root terminates definition collection");
    auto opaque=definition();registry->with_new_scope(false,true,[&] {
        check(!registry->resolve_cte_name("name"),"opaque scope blocks outer lookup");registry->current_scope()->register_cte("name",opaque);
        check(registry->resolve_cte_name("NAME")==opaque,"opaque scope can resolve own names");
    });
    check(root->get_known_ctes().size()==4,"opacity alone does not terminate collection");
    bool propagated = false;
    auto failed=definition();try { registry->with_new_scope([&] { registry->current_scope()->register_cte("failed",failed);throw std::runtime_error("expected"); }); }
    catch (const std::runtime_error &e) { propagated = std::string(e.what())=="expected"; }
    check(propagated && registry->current_scope()==root && !registry->resolve_cte_name("failed") && !root->get_known_ctes().empty() && root->get_known_ctes().back()==failed,"source finally merges known definitions even on body failure");
    root->register_cte("NAME",inner);check(registry->resolve_cte_name("name")==inner,"parser owns duplicate names; registry retains source overwrite behavior");
}
class ChildrenHelper final : public ResolvesOperatorChildren { public: using ResolvesOperatorChildren::with_resolved_children; };
void children() {
    auto left=make_node<OneRowRelation>();auto right=make_node<LocalRelation>(LogicalPlan::Attributes{});
    auto join=make_node<Join>(left,right,JoinType::parse("inner"));
    ChildrenHelper helper;std::vector<LogicalPlan::Ptr> seen;
    auto changed=helper.with_resolved_children<Join>(join,[&](const LogicalPlan::Ptr &p) -> LogicalPlan::Ptr {
        seen.push_back(p);return p==left?LogicalPlan::Ptr(right):LogicalPlan::Ptr(left);
    });
    check(seen==LogicalPlan::Children{left,right} && changed->left()==right && changed->right()==left && join->left()==left,"source child resolution is ordered and copies original shape");
    auto same=helper.with_resolved_children<Join>(join,[](const LogicalPlan::Ptr &p) { return p; });
    check(same==join,"unchanged children retain original operator");
    bool propagated = false;
    int calls=0;try { helper.with_resolved_children<Join>(join,[&](const LogicalPlan::Ptr &p) { if (++calls==2) throw std::runtime_error("child failure");return p; }); }
    catch (const std::runtime_error &error) { propagated = std::string(error.what())=="child failure"; }
    check(propagated && calls==2 && join->left()==left && join->right()==right,"child failure prevents parent replacement");
}
}

TEST(CatalystCteScope, Maps) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { maps(); });
}

TEST(CatalystCteScope, Scopes) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { scopes(); });
}

TEST(CatalystCteScope, Children) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { children(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
