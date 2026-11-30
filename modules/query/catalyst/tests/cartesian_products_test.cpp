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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/check_cartesian_products.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>

namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make_node(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using Ptr = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Source final : public LeafNode {
    using AttrsStored=typename FieldCodec<Attributes>::Stored;
    struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<AttrsStored>fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes attrs){auto origin=capture_origin();auto children=prepare_children(access,{});return {std::move(origin),std::move(children),{FieldCodec<Attributes>::store(access,std::move(attrs))}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {auto access=CurrentAccess::get();return FieldRead<AttrsStored>::read(access,fields_.get<0>());}
    std::string node_name() const override { return "CartesianSourceFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return make_node<Source>(output()); }
    Ptr copy_with_children(Children) const override { return make_node<Source>(output()); }
    bool same_parameters(const LogicalPlan &p) const override { return output() == static_cast<const Source &>(p).output(); }
    size_t parameter_hash() const override { return output().size(); }
private:PlanningFields<AttrsStored>fields_;
};
class Executor final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<bool>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &,bool enabled){return {{enabled}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override { return "CartesianCheckFixture"; }
    std::vector<Batch> batches() const override {
        return {{"Check Cartesian Products", once, {make_node<CheckCartesianProducts>(fields_.get<0>())}}};
    }
private:PlanningFields<bool>fields_;
};
void rejects(const Ptr &plan, const JoinType::Ptr &expected_type = make_node<Inner>()) {
    try { make_node<Executor>(false)->execute(plan); }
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
    auto a = make_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto b = make_node<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
    auto left = make_node<Source>(LogicalPlan::Attributes{a});
    auto right = make_node<Source>(LogicalPlan::Attributes{b});
    std::vector<JoinType::Ptr> required{make_node<Inner>(), make_node<LeftOuter>(),
                                      make_node<RightOuter>(), make_node<FullOuter>()};
    std::vector<JoinType::Ptr> exempt{make_node<LeftSemi>(), make_node<LeftAnti>(),
        make_node<ExistenceJoin>(make_node<AttributeReference>("exists", duckdb::LogicalType::BOOLEAN)),
        make_node<Cross>(), make_node<LeftSingle>()};
    for (const auto &type : required) {
        auto implicit = make_node<Join>(left, right, type);
        check(make_node<CheckCartesianProducts>()->apply(implicit) == implicit && make_node<Executor>(true)->execute(implicit) == implicit,
              "source default allows implicit cartesian joins");
        rejects(implicit, type);
        auto connected = make_node<Join>(left, right, type, make_node<EqualTo>(a, b));
        check(make_node<Executor>(false)->execute(connected) == connected, "source connecting condition preserves original tree");
    }
    for (const auto &type : exempt) {
        auto plan = make_node<Join>(left, right, type);
        check(make_node<Executor>(false)->execute(plan) == plan, "source join-type exemption");
    }
    auto make = [&](std::optional<Expr> condition) { return make_node<Join>(left, right, make_node<Inner>(), condition); };
    for (const auto &condition : Expression::Children{Literal::true_literal(), a,
             make_node<And>(a, b), make_node<Not>(Literal::false_literal()),
             make_node<And>(Literal::false_literal(), Literal::false_literal())}) {
        auto plan = make(condition);
        check(CheckCartesianProducts::is_cartesian_product(*plan), "trivial or separately unilateral conjuncts");
        rejects(plan);
    }
    auto null_boolean = make_node<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN));
    for (const auto &condition : Expression::Children{Literal::false_literal(), null_boolean,
             make_node<EqualNullSafe>(a, b), make_node<Or>(a, b),
             make_node<And>(a, make_node<EqualTo>(a, b))}) {
        auto plan = make(condition);
        check(!CheckCartesianProducts::is_cartesian_product(*plan) && make_node<Executor>(false)->execute(plan) == plan,
              "single false/boolean-NULL and bilateral-reference conditions");
    }
    auto wrong_null = make(make_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)));
    rejects(wrong_null); // An unanalyzed non-Boolean NULL is not the Boolean-literal special case.
    auto same_name = make_node<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    rejects(make(make_node<EqualTo>(a, same_name)));
    auto qualified_b = b->with_name("other_name")->with_qualifier({"other_table"});
    check(!CheckCartesianProducts::is_cartesian_product(*make(make_node<EqualTo>(a, qualified_b))),
          "references use full ExprId, not display names or qualifiers");
    auto invalid = make({});
    auto explicit_cross = make_node<Join>(invalid, right, make_node<Cross>());
    rejects(explicit_cross);
    auto hinted = make_node<Join>(left, right, make_node<Inner>(), std::nullopt,
                                        JoinHint{HintInfo{BROADCAST}, {}});
    rejects(hinted); // Join strategy hints do not authorize an implicit cartesian product.
    auto wrapper = make_node<Project>(Project::ProjectList{a}, invalid);
    rejects(wrapper);
    auto safe = make(make_node<EqualTo>(a, b));
    auto check_rule=make_node<CheckCartesianProducts>(false);
    check(check_rule->apply(safe) == safe && check_rule->apply(safe) == safe, "validation is structurally idempotent");
    rejects(invalid); rejects(invalid); // A failed check must not poison pruning caches.
    check(make_node<Executor>(true)->execute(invalid) == invalid, "enabled configuration independent of previous failed checks");
}
} // namespace
int main() {
    lemo::test::initialize_planner_conf();
    try { lemo::execution::PlanningHeapHost heap;heap.invoke([&](PlanningOwnerAccess &){source_cases();}); std::cout << "Cartesian product check contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
