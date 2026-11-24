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
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/execution/planning_heap.hpp"
#include "../planning_fixture.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>
#include <iterator>

namespace {
using namespace cspark::catalyst;
using cspark::test::planning_node;
using cspark::test::planning_cast;
template<class View> auto snapshot(const View &view) {
    using Ptr = typename std::iterator_traits<decltype(view.begin())>::value_type;
    return std::vector<Ptr>(view.begin(), view.end());
}
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
void sort_contracts() {
    auto asc = SortDirection::ascending(); auto desc = SortDirection::descending();
    auto first = NullOrdering::nulls_first(); auto last = NullOrdering::nulls_last();
    check(asc.sql() == "ASC" && desc.sql() == "DESC" && asc.default_null_ordering() == first && desc.default_null_ordering() == last, "fixed Spark default NULL ordering");
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
    auto b = planning_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto c = planning_node<AttributeReference>("c", duckdb::LogicalType::INTEGER);
    auto plain = planning_node<SortOrder>(a, asc);
    auto available = planning_node<SortOrder>(a, asc, Expression::Children{b});
    auto required = planning_node<SortOrder>(b, asc);
    check(available->satisfies(*required) && !required->satisfies(*available), "available equivalence can satisfy required primary key, not the reverse");
    check(!plain->satisfies(*planning_node<SortOrder>(c, asc, Expression::Children{a})), "required equivalence does not replace required primary key");
    check(!available->satisfies(*planning_node<SortOrder>(b, desc, first)) && !available->satisfies(*planning_node<SortOrder>(b, asc, last)), "direction and NULL ordering both required");
    check(plain->satisfies(*planning_node<SortOrder>(a->with_name("renamed"), asc)), "same identity after display rename satisfies key");
    check(!plain->satisfies(*planning_node<SortOrder>(planning_node<AttributeReference>("a", duckdb::LogicalType::INTEGER), asc)), "display name cannot replace key identity");
    auto second = planning_node<SortOrder>(c, desc);
    check(SortOrder::ordering_satisfies({available, second}, {required}) && SortOrder::ordering_satisfies({available,second},{required,second}), "ordering prefix and corresponding positions");
    check(SortOrder::ordering_satisfies({}, {}) && !SortOrder::ordering_satisfies({}, {plain}) &&
        !SortOrder::ordering_satisfies({plain}, {plain, second}) && !SortOrder::ordering_satisfies({plain,second},{second}), "empty/length/prefix are not an unordered set comparison");
    check(snapshot(available->children()) == Expression::Children{a,b} && snapshot(available->same_order_expressions()) == Expression::Children{b}, "equivalence expressions remain ordinary rewrite children");
    check(!available->nullable() && available->data_type() == a->data_type() && !available->foldable() &&
        !planning_node<SortOrder>(Literal::true_literal(), asc)->foldable(), "description is Unevaluable and result metadata comes from primary key only");
    auto changed = planning_cast<const SortOrder>(available->with_new_children({c,b}));
    check(changed && changed->child() == c && snapshot(changed->same_order_expressions()) == Expression::Children{b} && changed->direction() == asc && changed->null_ordering() == first, "tree copy preserves sort properties and equivalence sequence");
    check(available->clone()->fast_equals(*available) && available->clone()->hash_code() == available->hash_code(), "sort clone and structural hash");
    check(!available->fast_equals(*planning_node<SortOrder>(a,asc,Expression::Children{b,b})), "source equivalent expressions preserve sequence multiplicity");
    check(available->sql().find("ASC NULLS FIRST") != std::string::npos && available->sql().find("b") == std::string::npos, "SQL describes executed primary key only");
    auto unresolved = planning_node<SortOrder>(a,asc,Expression::Children{planning_node<UnresolvedAttribute>(std::vector<std::string>{"missing"})});
    check(!unresolved->children_resolved(), "unresolved equivalence is not a proven ordering description");
    check(!plain->resolved() && plain->check_input_data_types().is_failure(), "unported native capability check cannot masquerade as analyzed ordering");
}
}
int main() {
    try {
        cspark::execution::PlanningHeapHost host;
        host.invoke([](cspark::execution::PlanningOwnerAccess &) { sort_contracts(); });
        host.close();
        std::cout << "Sort description and satisfaction contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
