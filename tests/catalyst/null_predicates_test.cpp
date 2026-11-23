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
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
class Probe final : public LeafExpression {
public:
    Probe(bool foldable, bool deterministic, bool throwable) : foldable_(foldable), deterministic_(deterministic), throwable_(throwable) {}
    bool nullable() const override { return true; }
    bool foldable() const override { return foldable_; }
    bool deterministic() const override { return deterministic_; }
    bool throwable() const override { return throwable_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "Probe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &p = dynamic_cast<const Probe &>(other);
        return foldable_ == p.foldable_ && deterministic_ == p.deterministic_ && throwable_ == p.throwable_;
    }
    size_t parameter_hash() const override { return foldable_ + 2 * deterministic_ + 4 * throwable_; }
    Ptr copy_with_children(Children) const override { return std::make_shared<Probe>(foldable_, deterministic_, throwable_); }
private:
    bool foldable_, deterministic_, throwable_;
};
void type_and_nullability_contracts() {
    const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::TINYINT,
        duckdb::LogicalType::SMALLINT, duckdb::LogicalType::INTEGER, duckdb::LogicalType::BIGINT,
        duckdb::LogicalType::FLOAT, duckdb::LogicalType::DOUBLE, duckdb::LogicalType::DECIMAL(2, 1),
        duckdb::LogicalType::DATE, duckdb::LogicalType::TIMESTAMP, duckdb::LogicalType::VARCHAR,
        duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER)};
    for (const auto &type : types) for (bool nullable : {false, true}) {
        auto attr = std::make_shared<AttributeReference>("a", type, nullable);
        for (const Expr &p : std::vector<Expr>{std::make_shared<IsNull>(attr), std::make_shared<IsNotNull>(attr)}) {
            check(p->data_type() == duckdb::LogicalType::BOOLEAN && !p->nullable(), "null checks always return a non-null Boolean");
            check(p->resolved() && p->check_input_data_types().is_success(), "null check supports all operand types");
            check(!p->null_intolerant() && !p->foldable(), "null check is not null-intolerant and inherits child foldability");
            check(p->references().size() == 1 && p->references().contains(*attr), "null check preserves operand reference identity");
            check(p->tree_pattern_bits().contains_pattern(TreePattern::NULL_CHECK), "source NULL_CHECK pattern");
        }
    }
    auto unresolved = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"missing"});
    auto p = std::make_shared<IsNotNull>(unresolved);
    check(!p->resolved() && !p->nullable() && p->data_type() == duckdb::LogicalType::BOOLEAN, "Boolean output is known before operand binding");
    auto constant = std::make_shared<Probe>(true, true, false);
    auto throwing = std::make_shared<Probe>(false, true, true);
    auto random = std::make_shared<Probe>(false, false, false);
    check(std::make_shared<IsNull>(constant)->foldable(), "foldable child can be folded by engine");
    check(std::make_shared<IsNotNull>(throwing)->throwable(), "operand exception potential propagates");
    check(!std::make_shared<IsNull>(random)->deterministic(), "operand nondeterminism propagates");
}
void rewrite_and_identity_contracts() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto node = std::make_shared<IsNull>(a);
    auto not_null = std::make_shared<IsNotNull>(a);
    check(node->sql() == "(a IS NULL)" && not_null->sql() == "(a IS NOT NULL)", "source SQL diagnostics");
    check(node->fast_equals(*std::make_shared<IsNull>(a)) && !node->fast_equals(*not_null), "distinct null-check node kinds");
    auto renamed = a->with_name("cosmetic")->with_nullability(false);
    check(node->semantic_equals(*std::make_shared<IsNull>(renamed)), "canonical attributes retain identity across cosmetic changes");
    check(!node->semantic_equals(*std::make_shared<IsNull>(b)), "another ExprId is another predicate");
    auto changed = node->with_new_children({b});
    check(dynamic_cast<const IsNull *>(changed.get()) && changed->references().contains(*b) && !changed->references().contains(*a), "child replacement retains kind and refreshes references");
    check(node->with_new_children({a}) == node, "unchanged child retains node identity");
    check(node->to_json().find("IsNull") != std::string::npos && node->as_code().find("IsNull") != std::string::npos, "tree diagnostics retain concrete kind");
    auto clone = not_null->clone();
    check(clone != not_null && clone->fast_equals(*not_null), "clone preserves null-check structure");
    bool rejected = false;
    try { node->with_new_children({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "unary arity cannot be lost during rewrite");
}
}
int main() {
    try { type_and_nullability_contracts(); rewrite_and_identity_contracts(); std::cout << "Null predicate descriptor contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
