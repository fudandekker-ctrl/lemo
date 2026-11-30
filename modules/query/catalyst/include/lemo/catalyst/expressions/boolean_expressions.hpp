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
#pragma once
#include "lemo/catalyst/expressions/binary_operator.hpp"
#include "lemo/catalyst/expressions/commutative_expression.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/alias_helper.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"

namespace lemo::catalyst {
class LogicalPlan;
class Not final : public ImplicitCastInputTypesExpression<Predicate<UnaryExpression>> {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<Not>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        Children pins{std::move(child)};
        auto children = UnaryLike<Expression>::prepare_children(access, pins);
        return {{std::move(origin), std::move(children)}, std::move(pins)};
    }
public:
    Not(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ImplicitCastInputTypesExpression<Predicate<UnaryExpression>>(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::exact(duckdb::LogicalType::BOOLEAN)}; }
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "Not"; }
    std::string sql() const override { return "(NOT " + child()->sql() + ')'; }
    std::string arg_string(int32_t fields) const override { return "NOT " + child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size() != 1) throw std::invalid_argument("Not arity");
        return NodeFactory<Not>::make(access, children[0]);
    }
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::NOT}; }
};
class And final : public Predicate<BinaryOperator>, public CommutativeExpression {
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<Expression>::PreparedChildren children;
        PlanningFields<int32_t> fields;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<And>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, Ptr, CommutativeOptions = {});
public:
    And(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    NativeInputType input_type() const override { return NativeInputType::exact(duckdb::LogicalType::BOOLEAN); }
    std::string symbol() const override { return "&&"; }
    std::string sql_operator() const override { return "AND"; }
    std::string node_name() const override { return "And"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+" && "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+','+right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<And>::make(access, c.at(0),c.at(1),options()); }
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::AND}; }
private:
    const PlanningFields<int32_t> fields_;
    CommutativeOptions options() const { return {fields_.get<0>()}; }
public:
    void Trace(cppgc::Visitor *v) const override { Predicate<BinaryOperator>::Trace(v); fields_.Trace(v); }
};
class Or final : public Predicate<BinaryOperator>, public CommutativeExpression {
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<Expression>::PreparedChildren children;
        PlanningFields<int32_t> fields;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<Or>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Ptr, Ptr, CommutativeOptions = {});
public:
    Or(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    NativeInputType input_type() const override { return NativeInputType::exact(duckdb::LogicalType::BOOLEAN); }
    std::string symbol() const override { return "||"; }
    std::string sql_operator() const override { return "OR"; }
    std::string node_name() const override { return "Or"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields)+" || "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+','+right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<Or>::make(access, c.at(0),c.at(1),options()); }
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::OR}; }
private:
    const PlanningFields<int32_t> fields_;
    CommutativeOptions options() const { return {fields_.get<0>()}; }
public:
    void Trace(cppgc::Visitor *v) const override { Predicate<BinaryOperator>::Trace(v); fields_.Trace(v); }
};
class PredicateHelper : public AliasHelper {
public:
    static bool is_null_intolerant(const Expression::Ptr &);
    static bool is_likely_selective(const Expression::Ptr &);
    // Plan-aware source implementation is linked from catalyst_plans.
    static std::optional<std::pair<Expression::Ptr,PlanningBorrow<const LogicalPlan>>>
        find_expression_and_track_lineage_down(const Expression::Ptr &,PlanningBorrow<const LogicalPlan>);
    static Expression::Children split_conjunctive_predicates(const Expression::Ptr &);
    static Expression::Children split_disjunctive_predicates(const Expression::Ptr &);
protected:
    static std::optional<Expression::Ptr> extract_predicates_within_output_set(
        const Expression::Ptr &, const AttributeSet &, CommutativeOptions options = {});
    using PredicateBuilder = std::function<Expression::Ptr(const Expression::Ptr &, const Expression::Ptr &)>;
    static Expression::Ptr build_balanced_predicate(Expression::Children, const PredicateBuilder &);
    // Plan-aware definition belongs to lemo_catalyst_plans, alongside the
    // concrete logical subqueries. No expression -> plan link is introduced.
    static bool can_evaluate_within_join(const Expression::Ptr &);
    // Source PredicateHelper.canEvaluate: reference scope only. A dependent
    // plan parameter expresses the LogicalPlan self-role without reversing the
    // expression-library -> plan-library dependency.
    template<class Plan> static bool can_evaluate(const Expression::Ptr &expression, const Plan &plan) {
        return expression->references().subset_of(plan.output_set());
    }
};
} // namespace lemo::catalyst
