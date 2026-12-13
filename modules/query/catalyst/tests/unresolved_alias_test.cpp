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
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/expressions/alias_helper.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Access = lemo::execution::PlanningOwnerAccess;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void unresolved(F action, const char *field) {
    try { action(); } catch (const std::logic_error &error) { if (std::string(error.what()).find(field) != std::string::npos) return; throw; }
    throw std::runtime_error(std::string("expected unresolved field: ") + field);
}
void denied_named_contracts(const lemo::execution::PlanningBorrow<const NamedExpression> &node) {
    check(!node->resolved() && !node->foldable(), "resolved child cannot resolve or fold an unbound name");
    unresolved([&] { node->name(); }, "name");
    unresolved([&] { node->expr_id(); }, "exprId");
    unresolved([&] { node->data_type(); }, "dataType");
    unresolved([&] { node->nullable(); }, "nullable");
    unresolved([&] { node->qualifier(); }, "qualifier");
    unresolved([&] { node->to_attribute(); }, "toAttribute");
    unresolved([&] { node->new_instance(); }, "newInstance");
    check(node->metadata().empty(), "unresolved node carries default empty metadata");
}
void multiple_aliases() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = planning_node<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    auto node = planning_node<MultiAlias>(a, std::vector<std::string>{"pos", "value", "value"});
    denied_named_contracts(node);
    check(node->names() == std::vector<std::string>{"pos", "value", "value"}, "names retain order and duplicates for Analyzer");
    check(node->references().contains(*a) && node->tree_pattern_bits().contains_pattern(TreePattern::MULTI_ALIAS), "child references and pattern retained");
    auto replaced = planning_cast<const MultiAlias>(node->with_new_children({b}));
    check(replaced && replaced->child() == b && replaced->names() == node->names() && !replaced->resolved(), "child rewrite preserves multi-alias names and unresolved state");
    auto nested = planning_node<MultiAlias>(node, std::vector<std::string>{"second_pos", "second_value"});
    check(nested->child() == node && !nested->resolved(), "nested multi-alias retained until generator analysis");
    check(planning_node<MultiAlias>(a, std::vector<std::string>{})->names().empty(), "node does not prevalidate generator arity");
    check(node->fast_equals(*planning_node<MultiAlias>(a, node->names())) && !node->fast_equals(*planning_node<MultiAlias>(a, std::vector<std::string>{"value", "pos"})), "name sequences participate in structural equality");
    auto clone = node->clone();
    check(clone != node && clone->fast_equals(*node), "clone is not unresolved newInstance");
    check(node->simple_string().find(" AS (pos, value, value)") != std::string::npos && node->to_json().find("names") != std::string::npos, "diagnostics do not demand resolved fields");
}
struct Helper : AliasHelper {
    using AliasHelper::get_alias_map;
    using AliasHelper::replace_alias_but_keep_name;
};
void alias_helper_boundary() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto defined = planning_node<Alias>(planning_node<IsNull>(a), "defined");
    auto multi = planning_node<MultiAlias>(defined->to_attribute(), std::vector<std::string>{"first", "second"});
    auto unbound = planning_node<UnresolvedAlias>(a);
    auto map = Helper::get_alias_map({multi, unbound, defined});
    check(map.size() == 1, "AliasHelper must not request output identity from unresolved named nodes");
    auto replaced = planning_cast<const MultiAlias>(Helper::replace_alias_but_keep_name(multi, map));
    check(replaced && replaced->names() == multi->names() && replaced->child() == defined->child() && !replaced->resolved(),
        "name-preserving rewrite handles MultiAlias without resolving it or losing names");
}
class CallCounter final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {};
    friend struct lemo::catalyst::NodeFactory<CallCounter>;
    static GCArgs prepare(Access &) { return {}; }
public:
    CallCounter(Access &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void increment() const { ++calls_; }
    int calls() const { return calls_; }
private:
    mutable int calls_ = 0;
};
void unresolved_alias_function() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto child = planning_node<IsNull>(a);
    auto access = lemo::execution::CurrentAccess::get();
    auto counter = planning_node<CallCounter>();
    using Captures = std::tuple<lemo::execution::PlanningBorrow<const CallCounter>>;
    auto make_function = [&] {
        return UnresolvedAlias::AliasFunction::make(access, Captures(counter),
            [](Access &, const Captures &captures, const Expression::Ptr &expression) {
                std::get<0>(captures)->increment();
                return "derived_" + expression->node_name();
            });
    };
    auto function = make_function();
    auto node = planning_node<UnresolvedAlias>(child, function);
    denied_named_contracts(node);
    check(node->child() == child && access.same_identity(node->alias_function().state(), function.state()) && counter->calls() == 0, "alias function is stored without eager invocation");
    check(node->references().contains(*a) && node->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_ALIAS), "ordinary expression references and pattern");
    auto changed = planning_cast<const UnresolvedAlias>(node->with_new_children({a}));
    check(changed->child() == a && access.same_identity(changed->alias_function().state(), function.state()) && counter->calls() == 0, "rewrite preserves callable identity and does not run it");
    check(node->fast_equals(*planning_node<UnresolvedAlias>(child, function)) && node->hash_code() == planning_node<UnresolvedAlias>(child, function)->hash_code(), "same function reference equality/hash");
    auto another = make_function();
    check(!node->fast_equals(*planning_node<UnresolvedAlias>(child, another)), "distinct callback instances are not structurally interchangeable");
    check(!planning_node<UnresolvedAlias>(child)->alias_function(), "optional function absent by default");
    check(node->clone()->fast_equals(*node) && node->to_json().find("<function>") != std::string::npos && counter->calls() == 0,
        "clone and diagnostics preserve but never invoke or serialize executable function");
    check(changed->alias_function()(changed->child()) == "derived_AttributeReference" && counter->calls() == 1, "Analyzer can later invoke callback on rewritten child");
    check(!changed->resolved(), "invoking callback alone is not analysis resolution");
}
}

TEST(CatalystUnresolvedAlias, MultipleAliases) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { multiple_aliases(); });
    host.collect();
    host.close();
}

TEST(CatalystUnresolvedAlias, UnresolvedAliasFunction) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { unresolved_alias_function(); });
    host.collect();
    host.close();
}

TEST(CatalystUnresolvedAlias, AliasHelperBoundary) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { alias_helper_boundary(); });
    host.collect();
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
