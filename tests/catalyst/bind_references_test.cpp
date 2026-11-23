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
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
void binding_contracts() {
    auto a = std::make_shared<AttributeReference>("same", duckdb::LogicalType::BOOLEAN, true);
    auto first = a->with_nullability(false);
    auto b = std::make_shared<AttributeReference>("same", duckdb::LogicalType::BOOLEAN, true);
    AttributeSeq input({first, b, a});
    check(input.index_of(a->expr_id()) == 0 && input.index_of(b->expr_id()) == 1, "first occurrence of complete ExprId defines input ordinal");
    auto bound = std::dynamic_pointer_cast<const BoundReference>(BindReferences::bind_reference(a, input));
    check(bound && bound->ordinal() == 0 && !bound->nullable() && bound->data_type() == a->data_type(), "binding uses consumer type and input-slot nullability");
    check(bound->references().empty() && !bound->foldable() && bound->resolved(), "bound slot has no global attribute references and is not constant");
    auto outer = std::make_shared<Alias>(std::make_shared<IsNull>(b), "output");
    auto replacement = std::dynamic_pointer_cast<const Alias>(BindReferences::bind_reference(outer, input));
    auto nested = std::dynamic_pointer_cast<const BoundReference>(replacement->child()->children()[0]);
    check(nested && nested->ordinal() == 1 && replacement->expr_id() == outer->expr_id() && replacement->name() == outer->name(), "binding traverses expressions and preserves alias output identity");
    auto list = BindReferences::bind_references({b, a, b}, input);
    check(list.size() == 3 && dynamic_cast<const BoundReference &>(*list[0]).ordinal() == 1 && dynamic_cast<const BoundReference &>(*list[1]).ordinal() == 0,
        "bulk binding preserves expression order and duplicate occurrences");
    auto other_process = a->expr_id().process_id; other_process[0] ^= 0x80;
    auto remote = a->with_expr_id(ExprId(a->expr_id().id, other_process));
    check(input.index_of(remote->expr_id()) == -1, "numeric ExprId alone cannot bind another process identity");
    check(BindReferences::bind_reference(remote, input, true) == remote, "allowFailures leaves missing attribute in place");
    bool rejected = false;
    try { BindReferences::bind_reference(remote, input); } catch (const std::runtime_error &error) { rejected = std::string(error.what()).find("Couldn't find") != std::string::npos; }
    check(rejected, "required input identity mismatch is reported");
    auto correlated = std::make_shared<OuterReference>(a);
    check(BindReferences::bind_reference(correlated, input) == correlated, "correlated named leaves are not local AttributeReferences");
    auto unresolved = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"same"});
    check(BindReferences::bind_reference(unresolved, input) == unresolved, "BindReferences does not perform name resolution");
    auto cloned = bound->clone();
    check(cloned != bound && cloned->fast_equals(*bound) && cloned->hash_code() == bound->hash_code(), "bound reference tree equality/hash/clone");
    check(!bound->fast_equals(*std::make_shared<BoundReference>(0, duckdb::LogicalType::BOOLEAN, true)), "nullability is part of bound reference structure");
    check(bound->simple_string().find("input[0, BOOLEAN, false]") != std::string::npos, "bound-slot diagnostic");
    AttributeSeq copied(input);
    check(copied.index_of(a->expr_id()) == 0, "input snapshot copy rebuilds the same lazy index");
}
}
int main() {
    try { binding_contracts(); std::cout << "BindReferences contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
