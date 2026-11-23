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
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void unresolved(F action, const char *field) {
    try { action(); } catch (const std::logic_error &error) { if (std::string(error.what()).find(field) != std::string::npos) return; throw; }
    throw std::runtime_error(std::string("expected unresolved field: ") + field);
}
void denied_named_contracts(const std::shared_ptr<const NamedExpression> &node) {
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
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    auto node = std::make_shared<MultiAlias>(a, std::vector<std::string>{"pos", "value", "value"});
    denied_named_contracts(node);
    check(node->names() == std::vector<std::string>{"pos", "value", "value"}, "names retain order and duplicates for Analyzer");
    check(node->references().contains(*a) && node->tree_pattern_bits().contains_pattern(TreePattern::MULTI_ALIAS), "child references and pattern retained");
    auto replaced = std::dynamic_pointer_cast<const MultiAlias>(node->with_new_children({b}));
    check(replaced && replaced->child() == b && replaced->names() == node->names() && !replaced->resolved(), "child rewrite preserves multi-alias names and unresolved state");
    auto nested = std::make_shared<MultiAlias>(node, std::vector<std::string>{"second_pos", "second_value"});
    check(nested->child() == node && !nested->resolved(), "nested multi-alias retained until generator analysis");
    check(std::make_shared<MultiAlias>(a, std::vector<std::string>{})->names().empty(), "node does not prevalidate generator arity");
    check(node->fast_equals(*std::make_shared<MultiAlias>(a, node->names())) && !node->fast_equals(*std::make_shared<MultiAlias>(a, std::vector<std::string>{"value", "pos"})), "name sequences participate in structural equality");
    auto clone = node->clone();
    check(clone != node && clone->fast_equals(*node), "clone is not unresolved newInstance");
    check(node->simple_string().find(" AS (pos, value, value)") != std::string::npos && node->to_json().find("names") != std::string::npos, "diagnostics do not demand resolved fields");
}
struct Helper : AliasHelper {
    using AliasHelper::get_alias_map;
    using AliasHelper::replace_alias_but_keep_name;
};
void alias_helper_boundary() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto defined = std::make_shared<Alias>(std::make_shared<IsNull>(a), "defined");
    auto multi = std::make_shared<MultiAlias>(defined->to_attribute(), std::vector<std::string>{"first", "second"});
    auto unbound = std::make_shared<UnresolvedAlias>(a);
    auto map = Helper::get_alias_map({multi, unbound, defined});
    check(map.size() == 1, "AliasHelper must not request output identity from unresolved named nodes");
    auto replaced = std::dynamic_pointer_cast<const MultiAlias>(Helper::replace_alias_but_keep_name(multi, map));
    check(replaced && replaced->names() == multi->names() && replaced->child() == defined->child() && !replaced->resolved(),
        "name-preserving rewrite handles MultiAlias without resolving it or losing names");
}
void unresolved_alias_function() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto child = std::make_shared<IsNull>(a);
    int calls = 0;
    auto function = std::make_shared<const UnresolvedAlias::AliasFunction>([&](const Expression::Ptr &expression) {
        ++calls; return "derived_" + expression->node_name();
    });
    auto node = std::make_shared<UnresolvedAlias>(child, function);
    denied_named_contracts(node);
    check(node->child() == child && node->alias_function() == function && calls == 0, "alias function is stored without eager invocation");
    check(node->references().contains(*a) && node->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_ALIAS), "ordinary expression references and pattern");
    auto changed = std::dynamic_pointer_cast<const UnresolvedAlias>(node->with_new_children({a}));
    check(changed->child() == a && changed->alias_function() == function && calls == 0, "rewrite preserves callable identity and does not run it");
    check(node->fast_equals(*std::make_shared<UnresolvedAlias>(child, function)) && node->hash_code() == std::make_shared<UnresolvedAlias>(child, function)->hash_code(), "same function reference equality/hash");
    auto another = std::make_shared<const UnresolvedAlias::AliasFunction>(*function);
    check(!node->fast_equals(*std::make_shared<UnresolvedAlias>(child, another)), "distinct callback instances are not structurally interchangeable");
    check(!std::make_shared<UnresolvedAlias>(child)->alias_function(), "optional function absent by default");
    check(node->clone()->fast_equals(*node) && node->to_json().find("<function>") != std::string::npos && calls == 0,
        "clone and diagnostics preserve but never invoke or serialize executable function");
    check((*changed->alias_function())(changed->child()) == "derived_AttributeReference" && calls == 1, "Analyzer can later invoke callback on rewritten child");
    check(!changed->resolved(), "invoking callback alone is not analysis resolution");
}
}
int main() {
    try { multiple_aliases(); unresolved_alias_function(); alias_helper_boundary(); std::cout << "Unresolved alias descriptor contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
