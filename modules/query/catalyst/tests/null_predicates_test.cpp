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
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
using Expr = Expression::Ptr;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
class Probe final : public LeafExpression {
    using Fields=PlanningFields<bool,bool,bool>;
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Probe>;
    static GCArgs prepare(Access &access,bool foldable,bool deterministic,bool throwable){
        auto origin=capture_origin();auto children=LeafLike<Expression>::prepare_children(access,Children{});
        return {std::move(origin),std::move(children),Fields(std::make_tuple(foldable,deterministic,throwable))};
    }
public:
    Probe(Access &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExpression::Trace(visitor);fields_.Trace(visitor);}
    bool nullable() const override { return true; }
    bool foldable() const override { return fields_.get<0>(); }
    bool deterministic() const override { return fields_.get<1>(); }
    bool throwable() const override { return fields_.get<2>(); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "Probe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &p = dynamic_cast<const Probe &>(other);
        return foldable()==p.foldable() && deterministic()==p.deterministic() && throwable()==p.throwable();
    }
    size_t parameter_hash() const override { return foldable()+2*deterministic()+4*throwable(); }
    Ptr copy_with_children(Children) const override { return planning_node<Probe>(foldable(),deterministic(),throwable()); }
private:
    Fields fields_;
};
void type_and_nullability_contracts() {
    const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::TINYINT,
        duckdb::LogicalType::SMALLINT, duckdb::LogicalType::INTEGER, duckdb::LogicalType::BIGINT,
        duckdb::LogicalType::FLOAT, duckdb::LogicalType::DOUBLE, duckdb::LogicalType::DECIMAL(2, 1),
        duckdb::LogicalType::DATE, duckdb::LogicalType::TIMESTAMP, duckdb::LogicalType::VARCHAR,
        duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER)};
    for (const auto &type : types) for (bool nullable : {false, true}) {
        auto attr = planning_node<AttributeReference>("a", type, nullable);
        for (const Expr &p : std::vector<Expr>{planning_node<IsNull>(attr), planning_node<IsNotNull>(attr)}) {
            check(p->data_type() == duckdb::LogicalType::BOOLEAN && !p->nullable(), "null checks always return a non-null Boolean");
            check(p->resolved() && p->check_input_data_types().is_success(), "null check supports all operand types");
            check(!p->null_intolerant() && !p->foldable(), "null check is not null-intolerant and inherits child foldability");
            check(p->references().size() == 1 && p->references().contains(*attr), "null check preserves operand reference identity");
            check(p->tree_pattern_bits().contains_pattern(TreePattern::NULL_CHECK), "source NULL_CHECK pattern");
        }
    }
    auto unresolved = planning_node<UnresolvedAttribute>(std::vector<std::string>{"missing"});
    auto p = planning_node<IsNotNull>(unresolved);
    check(!p->resolved() && !p->nullable() && p->data_type() == duckdb::LogicalType::BOOLEAN, "Boolean output is known before operand binding");
    auto constant = planning_node<Probe>(true, true, false);
    auto throwing = planning_node<Probe>(false, true, true);
    auto random = planning_node<Probe>(false, false, false);
    check(planning_node<IsNull>(constant)->foldable(), "foldable child can be folded by engine");
    check(planning_node<IsNotNull>(throwing)->throwable(), "operand exception potential propagates");
    check(!planning_node<IsNull>(random)->deterministic(), "operand nondeterminism propagates");
}
void rewrite_and_identity_contracts() {
    auto a = planning_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = planning_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto node = planning_node<IsNull>(a);
    auto not_null = planning_node<IsNotNull>(a);
    check(node->sql() == "(a IS NULL)" && not_null->sql() == "(a IS NOT NULL)", "source SQL diagnostics");
    check(node->fast_equals(*planning_node<IsNull>(a)) && !node->fast_equals(*not_null), "distinct null-check node kinds");
    auto renamed = a->with_name("cosmetic")->with_nullability(false);
    check(node->semantic_equals(*planning_node<IsNull>(renamed)), "canonical attributes retain identity across cosmetic changes");
    check(!node->semantic_equals(*planning_node<IsNull>(b)), "another ExprId is another predicate");
    auto changed = node->with_new_children({b});
    check(dynamic_cast<const IsNull *>(changed.operator->()) && changed->references().contains(*b) && !changed->references().contains(*a), "child replacement retains kind and refreshes references");
    check(node->with_new_children({a}) == node, "unchanged child retains node identity");
    check(node->to_json().find("IsNull") != std::string::npos && node->as_code().find("IsNull") != std::string::npos, "tree diagnostics retain concrete kind");
    auto clone = not_null->clone();
    check(clone != not_null && clone->fast_equals(*not_null), "clone preserves null-check structure");
    bool rejected = false;
    try { node->with_new_children({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "unary arity cannot be lost during rewrite");
}
}

TEST(CatalystNullPredicates, TypeAndNullabilityContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { type_and_nullability_contracts(); });
    host.close();
}

TEST(CatalystNullPredicates, RewriteAndIdentityContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { rewrite_and_identity_contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
