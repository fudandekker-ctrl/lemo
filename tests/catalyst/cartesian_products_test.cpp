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
#include "cspark/catalyst/optimizer/check_cartesian_products.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
using Ptr = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Source final : public LeafNode {
public:
    explicit Source(Attributes attrs) : attrs_(std::move(attrs)) {}
    Attributes output() const override { return attrs_; }
    std::string node_name() const override { return "CartesianSourceFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return std::make_shared<Source>(attrs_); }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(attrs_); }
    bool same_parameters(const LogicalPlan &p) const override { return attrs_ == static_cast<const Source &>(p).attrs_; }
    size_t parameter_hash() const override { return attrs_.size(); }
private:
    const Attributes attrs_;
};
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    explicit Executor(bool enabled) : enabled_(enabled) {}
protected:
    std::string name() const override { return "CartesianCheckFixture"; }
    std::vector<Batch> batches() const override {
        return {{"Check Cartesian Products", once, {std::make_shared<CheckCartesianProducts>(enabled_)}}};
    }
private:
    const bool enabled_;
};
void rejects(const Ptr &plan, const JoinType::Ptr &expected_type = std::make_shared<Inner>()) {
    try { Executor(false).execute(plan); }
    catch (const CartesianProductError &e) {
        check(e.condition == "_LEGACY_ERROR_TEMP_1211", "fixed analysis error identity");
        check(e.parameters.size() == 3 && e.parameters.at("joinType") == expected_type->sql(), "join type error parameter");
        check(e.parameters.at("leftPlan").find("CartesianSourceFixture") != std::string::npos &&
              e.parameters.at("rightPlan").find("CartesianSourceFixture") != std::string::npos,
              "left/right plan diagnostic parameters");
        check(e.parameters.at("leftPlan").back() != '\n', "source diagnostic trim");
        check(std::string(e.what()).find("Detected implicit cartesian product") != std::string::npos,
              "source error message prefix");
        return;
    }
    throw std::runtime_error("expected cartesian-product analysis error");
}
void source_cases() {
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    auto left = std::make_shared<Source>(LogicalPlan::Attributes{a});
    auto right = std::make_shared<Source>(LogicalPlan::Attributes{b});
    std::vector<JoinType::Ptr> required{std::make_shared<Inner>(), std::make_shared<LeftOuter>(),
                                      std::make_shared<RightOuter>(), std::make_shared<FullOuter>()};
    std::vector<JoinType::Ptr> exempt{std::make_shared<LeftSemi>(), std::make_shared<LeftAnti>(),
        std::make_shared<ExistenceJoin>(std::make_shared<AttributeReference>("exists", duckdb::LogicalType::BOOLEAN)),
        std::make_shared<Cross>(), std::make_shared<LeftSingle>()};
    for (const auto &type : required) {
        auto implicit = std::make_shared<Join>(left, right, type);
        check(CheckCartesianProducts().apply(implicit) == implicit && Executor(true).execute(implicit) == implicit,
              "source default allows implicit cartesian joins");
        rejects(implicit, type);
        auto connected = std::make_shared<Join>(left, right, type, std::make_shared<EqualTo>(a, b));
        check(Executor(false).execute(connected) == connected, "source connecting condition preserves original tree");
    }
    for (const auto &type : exempt) {
        auto plan = std::make_shared<Join>(left, right, type);
        check(Executor(false).execute(plan) == plan, "source join-type exemption");
    }
    auto make = [&](std::optional<Expr> condition) { return std::make_shared<Join>(left, right, std::make_shared<Inner>(), condition); };
    for (const auto &condition : Expression::Children{Literal::true_literal(), a,
             std::make_shared<And>(a, b), std::make_shared<Not>(Literal::false_literal()),
             std::make_shared<And>(Literal::false_literal(), Literal::false_literal())}) {
        auto plan = make(condition);
        check(CheckCartesianProducts::is_cartesian_product(*plan), "trivial or separately unilateral conjuncts");
        rejects(plan);
    }
    auto null_boolean = std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN));
    for (const auto &condition : Expression::Children{Literal::false_literal(), null_boolean,
             std::make_shared<EqualNullSafe>(a, b), std::make_shared<Or>(a, b),
             std::make_shared<And>(a, std::make_shared<EqualTo>(a, b))}) {
        auto plan = make(condition);
        check(!CheckCartesianProducts::is_cartesian_product(*plan) && Executor(false).execute(plan) == plan,
              "single false/boolean-NULL and bilateral-reference conditions");
    }
    auto wrong_null = make(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)));
    rejects(wrong_null); // An unanalyzed non-Boolean NULL is not the Boolean-literal special case.
    auto same_name = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    rejects(make(std::make_shared<EqualTo>(a, same_name)));
    auto qualified_b = b->with_name("other_name")->with_qualifier({"other_table"});
    check(!CheckCartesianProducts::is_cartesian_product(*make(std::make_shared<EqualTo>(a, qualified_b))),
          "references use full ExprId, not display names or qualifiers");
    auto invalid = make({});
    auto explicit_cross = std::make_shared<Join>(invalid, right, std::make_shared<Cross>());
    rejects(explicit_cross);
    auto hinted = std::make_shared<Join>(left, right, std::make_shared<Inner>(), std::nullopt,
                                        JoinHint{HintInfo{BROADCAST}, {}});
    rejects(hinted); // Join strategy hints do not authorize an implicit cartesian product.
    auto wrapper = std::make_shared<Project>(Project::ProjectList{a}, invalid);
    rejects(wrapper);
    auto safe = make(std::make_shared<EqualTo>(a, b));
    CheckCartesianProducts check_rule(false);
    check(check_rule.apply(safe) == safe && check_rule.apply(safe) == safe, "validation is structurally idempotent");
    rejects(invalid); rejects(invalid); // A failed check must not poison pruning caches.
    check(Executor(true).execute(invalid) == invalid, "enabled configuration independent of previous failed checks");
}
} // namespace
int main() {
    try { source_cases(); std::cout << "Cartesian product check contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
