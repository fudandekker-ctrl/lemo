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
#include "lemo/catalyst/optimizer/rewrite_with_expression.hpp"
#include "lemo/catalyst/optimizer/pull_out_grouping_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <iostream>
#include <set>
#include <future>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error=std::invalid_argument, class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const Error &) { rejected = true; }
    check(rejected, message);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
auto attribute(std::string name = "a", bool nullable = true) { return make<AttributeReference>(std::move(name), d::LogicalType::INTEGER, nullable); }
auto alias(Expr e, std::string name = "result") { return make<Alias>(std::move(e), std::move(name)); }
auto project(Expr e, Plan child) { return make<Project>(Project::ProjectList{alias(std::move(e))}, std::move(child)); }
Expr selected(const Plan &p) {
    auto projection = cast<const Project>(p); check(bool(projection), "expected Project");
    auto named = cast<const Alias>(projection->project_list()[0]); check(bool(named), "expected named result"); return named->child();
}
auto repeated(Expr value) {
    return With::make({std::move(value)}, [](const Expression::Children &refs) { return make<And>(refs.at(0), refs.at(0)); });
}
class RewriteBatch final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<RewriteBatch>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    RewriteBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::vector<Batch> batches() const override {
        return {{"Rewrite With expression", fixed_point(5), {
            make<PullOutGroupingExpressions>(), make<RewriteWithExpression>(RewriteWithExpressionOptions{false, true})}}};
    }
    std::string name() const override { return "RewriteWithSourceBatchFixture"; }
    RuleExecutorSettings settings() const override { RuleExecutorSettings options; options.testing = true; return options; }
private:PlanningFields<>fields_;
};
void no_with(const Plan &p) {
    check(!p->tree_pattern_bits().contains_pattern(TreePattern::WITH_EXPRESSION), "fixed-point removes all With expressions");
    p->foreach([&](const Plan &node) { for (const auto &e : node->expressions()) {
        check(!e->tree_pattern_bits().contains_pattern(TreePattern::COMMON_EXPR_REF), "no common refs left dangling after lowering");
    }});
}
// This fixture only proves the explicit unsupported-domain guard. It has no
// evaluator and does not represent a native implementation of volatility.
class VolatileFixture final:public UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<VolatileFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr child){return {capture_origin(),prepare_children(access,{child}),{}};}
public:
    VolatileFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    d::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool deterministic() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "VolatileWithGuardFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make<VolatileFixture>(children.at(0)); }
private:PlanningFields<>fields_;
};
void expression_contracts(d::Connection &connection) {
    std::vector<std::vector<int64_t>> ids(4); std::vector<std::future<void>> threads;
    for (size_t i = 0; i < ids.size(); ++i) threads.emplace_back(std::async(std::launch::async, [&, i] { for (int j = 0; j < 32; ++j) ids.at(i).push_back(CommonExpressionId{}.id); }));
    for (auto &thread : threads) thread.get();
    std::set<int64_t> unique; for (const auto &part : ids) unique.insert(part.begin(), part.end());
    check(unique.size() == 128, "common expression IDs remain unique across threads");
    CommonExpressionId outer(999999); check(outer.canonicalize({{1, 2}}) == outer, "outer-scope ID absent from map remains unchanged");
    auto a = attribute(); auto definition = make<CommonExpressionDef>(a); auto ref = make<CommonExpressionRef>(*definition);
    auto with = make<With>(ref, With::Definitions{definition});
    check(with->children().size() == 2 && with->children()[0] == ref && with->children()[1] == definition && !with->foldable(), "source child-plus-definitions shape and unevaluable contract");
    auto replacement_value = make<AttributeReference>("changed", d::LogicalType::BIGINT, false);
    auto replacement = make<CommonExpressionDef>(replacement_value, definition->id());
    auto changed = cast<const With>(with->with_new_children({ref, replacement}));
    auto changed_ref = cast<const CommonExpressionRef>(changed->child());
    check(changed_ref && changed_ref->id() == ref->id() && changed_ref->data_type() == d::LogicalType::BIGINT && !changed_ref->nullable(), "definition type and nullability update matching refs");
    check(with->child() == ref && ref->data_type() == d::LogicalType::INTEGER && ref->nullable(), "copy leaves original ref immutable");
    const auto list_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto old_facts = TypeAnnotations::collection(list_type, true, TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    auto new_facts = TypeAnnotations::collection(list_type, false, TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    auto old_value = make<AttributeReference>("items", list_type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, old_facts);
    auto new_value = old_value->with_type_annotations(new_facts);
    auto old_definition = make<CommonExpressionDef>(old_value); auto old_ref = make<CommonExpressionRef>(*old_definition);
    auto annotated = make<With>(old_ref, With::Definitions{old_definition});
    auto new_definition = make<CommonExpressionDef>(new_value, old_definition->id());
    auto annotations_changed = cast<const With>(annotated->with_new_children({old_ref, new_definition}));
    check(same_type_annotations(annotations_changed->child()->type_annotations(), new_facts), "annotation-only change propagates to matching common ref");
    auto first = repeated(make<IsNull>(a)), second = repeated(make<IsNull>(a));
    check(first->defs()[0]->id() != second->defs()[0]->id() && first->canonicalized()->fast_equals(*second->canonicalized()), "scope IDs canonicalize structurally equivalent With expressions equally");
    auto b = attribute("b");
    auto nested = With::make({make<IsNull>(a)}, [&](const Expression::Children &outer_refs) {
        return With::make({make<IsNull>(b)}, [&](const Expression::Children &inner_refs) {
            return make<And>(outer_refs.at(0), inner_refs.at(0));
        });
    });
    auto canonical = cast<const With>(nested->canonicalized());
    auto canonical_inner = cast<const With>(canonical->child());
    check(canonical_inner && canonical->defs()[0]->id().canonicalized && canonical_inner->defs()[0]->id().canonicalized &&
        canonical->defs()[0]->id() != canonical_inner->defs()[0]->id(), "canonical numbering keeps inner and outer definition scopes distinct");
    auto illegal_aggregate = lemo::bind_native_count(connection, ref)->to_aggregate_expression();
    rejects([&] { make<With>(illegal_aggregate, With::Definitions{definition}); }, "aggregate cannot capture common refs from enclosing With scope");
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({a}));
    rejects([&] { compiler.compile(first); }, "unlowered With has no native evaluator fallback");
}
void simple_and_projection(const RewriteBatch &batch) {
    auto a = make<AttributeReference>("a", d::LogicalType::BOOLEAN, true);
    auto input = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto cheap = project(repeated(a), input); auto cheap_result = cast<const Project>(batch.execute(cheap));
    auto inlined = cast<const And>(selected(cheap_result));
    check(cheap_result->child() == input && inlined && inlined->left() == a && inlined->right() == a, "cheap common expression inlined without input Project");
    auto expensive = make<IsNull>(a); auto original = project(repeated(expensive), input);
    auto result = cast<const Project>(batch.execute(original));
    auto lower = cast<const Project>(result->child());
    check(lower && lower->child() == input && lower->project_list().size() == 2, "noncheap repeated common expression computed in one input alias");
    auto common = cast<const Alias>(lower->project_list().back());
    auto expression = cast<const And>(selected(result));
    auto left = cast<const Attribute>(expression->left()), right = cast<const Attribute>(expression->right());
    check(common && common->child() == expensive && common->name() == "_common_expr_0" && left && right &&
        left->expr_id() == common->expr_id() && right->expr_id() == common->expr_id(), "both refs share one computed Alias identity");
    check(result->output().at(0)->expr_id() == original->output().at(0)->expr_id(), "rewritten Project keeps public output ExprId");
    auto once = With::make({expensive}, [](const Expression::Children &refs) { return make<Not>(refs.at(0)); });
    auto once_result = cast<const Project>(batch.execute(project(once, input)));
    check(once_result->child() == input && cast<const Not>(selected(once_result))->child() == expensive, "noncheap expression used once is inlined");
    auto filter = make<Filter>(repeated(expensive), input);
    auto filtered = cast<const Project>(batch.execute(filter));
    auto rewritten_filter = cast<const Filter>(filtered->child());
    check(filtered->output() == filter->output() && rewritten_filter && cast<const Project>(rewritten_filter->child()), "Filter removes added temporary column from public output");
    no_with(result); no_with(filtered);
    auto native_names=make<RewriteWithExpression>(); auto source_names = cast<const Project>(native_names->apply(original));
    auto named_input = cast<const Project>(source_names->child());
    auto expected_name = "_common_expr_" + std::to_string(cast<const With>(selected(original))->defs()[0]->id().id);
    check(cast<const Alias>(named_input->project_list().back())->name() == expected_name, "source default alias uses common expression ID");
}
void joins_conditionals_and_nested(const RewriteBatch &batch) {
    auto a = attribute("a"), b = attribute("b");
    auto left = make<LocalRelation>(LogicalPlan::Attributes{a}); auto right = make<LocalRelation>(LogicalPlan::Attributes{b});
    for (int side = 0; side < 2; ++side) {
        auto value = make<IsNull>(side ? Expr(b) : Expr(a));
        auto original = make<Join>(left, right, make<Inner>(), repeated(value));
        auto result = cast<const Project>(batch.execute(original));
        auto join = cast<const Join>(result->child());
        check(result->output() == original->output() && join, "Join temporary columns projected away");
        check(side ? (join->left() == left && bool(cast<const Project>(join->right()))) :
            (join->right() == right && bool(cast<const Project>(join->left()))), "common expression placed on only owning Join input");
    }
    auto cross = make<And>(make<IsNull>(a), make<IsNull>(b));
    auto cross_result = cast<const Join>(batch.execute(make<Join>(left, right, make<Inner>(), repeated(cross))));
    check(cross_result && cross_result->left() == left && cross_result->right() == right &&
        cast<const And>(cross_result->condition().value())->left() == cross, "deterministic common expression spanning both Join inputs is inlined");
    auto condition = make<If>(Literal::false_literal(), repeated(make<IsNull>(a)), Literal::false_literal());
    auto conditional = cast<const Project>(batch.execute(project(condition, left)));
    check(conditional->child() == left && cast<const If>(selected(conditional)), "conditional branch With is not hoisted into always-evaluated input Project");
    auto predicate = make<If>(repeated(make<IsNull>(a)), Literal::true_literal(), Literal::false_literal());
    auto predicate_result = cast<const Project>(batch.execute(project(predicate, left)));
    check(bool(cast<const Project>(predicate_result->child())), "always-evaluated conditional predicate may use input Project");
    auto nested = With::make({make<IsNull>(a)}, [&](const Expression::Children &outer) {
        return With::make({make<Not>(outer.at(0))}, [&](const Expression::Children &inner) { return make<And>(inner.at(0), outer.at(0)); });
    });
    auto nested_result = batch.execute(project(nested, left)); no_with(nested_result);
    auto scalar = make<ScalarSubquery>(project(repeated(make<IsNull>(a)), left));
    auto held = batch.execute(project(scalar, make<OneRowRelation>()));
    auto held_scalar = cast<const ScalarSubquery>(selected(held));
    check(held_scalar && held_scalar->expr_id() == scalar->expr_id(), "held subquery keeps expression identity"); no_with(held_scalar->plan());
    auto volatile_cross = make<VolatileFixture>(cross);
    rejects([&] { batch.execute(make<Join>(left, right, make<Inner>(), repeated(volatile_cross))); }, "repeated cross-input nondeterminism explicitly rejected instead of duplicated");
    auto volatile_branch = make<If>(Literal::false_literal(), repeated(make<VolatileFixture>(make<IsNull>(a))), Literal::false_literal());
    rejects([&] { batch.execute(project(volatile_branch, left)); }, "conditional repeated nondeterminism requires branch-local once evaluation");
    auto both_inputs = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto correlated_branch = With::make({make<IsNull>(a)}, [&](const Expression::Children &outer) {
        return make<If>(Literal::false_literal(),
            With::make({make<IsNull>(b)}, [&](const Expression::Children &inner) {
                return make<And>(outer.at(0), inner.at(0));
            }), Literal::false_literal());
    });
    auto correlated_result = cast<const Project>(batch.execute(project(correlated_branch, both_inputs)));
    auto done_branch = cast<const If>(selected(correlated_result));
    auto done_body = cast<const And>(done_branch->true_value());
    check(correlated_result->child() == both_inputs && done_body &&
        cast<const IsNull>(done_body->left())->child() == a &&
        cast<const IsNull>(done_body->right())->child() == b,
        "conditional inner With preserves outer-scope ref for its owner without hoisting branch computation");
    auto branch_definition = make<CommonExpressionDef>(make<VolatileFixture>(make<IsNull>(a)));
    auto branch_ref = make<CommonExpressionRef>(*branch_definition);
    auto branch_left = make<With>(branch_ref, With::Definitions{branch_definition});
    auto branch_right = make<With>(branch_ref, With::Definitions{branch_definition});
    auto exclusive = make<If>(make<IsNull>(a), branch_left, branch_right);
    auto exclusive_result = cast<const Project>(batch.execute(project(exclusive, left)));
    auto exclusive_body = cast<const If>(selected(exclusive_result));
    check(exclusive_result->child() == left && exclusive_body->true_value() == branch_definition->child() &&
        exclusive_body->false_value() == branch_definition->child(), "mutually exclusive single-use With branches may inline nondeterministic definitions once each");
    no_with(correlated_result); no_with(exclusive_result);
    no_with(conditional); no_with(predicate_result);
}
auto duplicates_and_aggregate(const RewriteBatch &batch, d::Connection &connection) {
    auto a = attribute("a"), b = attribute("b"); auto input = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto definition = make<CommonExpressionDef>(make<IsNull>(a)); auto ref = make<CommonExpressionRef>(*definition);
    auto first = make<With>(make<And>(ref, ref), With::Definitions{definition});
    auto second = make<With>(make<Or>(ref, ref), With::Definitions{definition});
    auto original = make<Project>(Project::ProjectList{alias(first, "x"), alias(second, "y")}, input);
    auto result = cast<const Project>(batch.execute(original));
    auto lower = cast<const Project>(result->child());
    check(lower && lower->project_list().size() == 3, "same common ID across With expressions shares a single projected Alias");
    auto wrong_definition = make<CommonExpressionDef>(make<IsNull>(b), definition->id());
    auto wrong_ref = make<CommonExpressionRef>(*wrong_definition);
    auto wrong = make<With>(make<And>(wrong_ref, wrong_ref), With::Definitions{wrong_definition});
    rejects<std::logic_error>([&] { batch.execute(make<Project>(Project::ProjectList{alias(first), alias(wrong)}, input)); }, "testing detects reused common ID with different noncheap definition");
    auto canonical = first->canonicalized();
    rejects<std::logic_error>([&] { batch.execute(project(canonical, input)); }, "canonicalized common definitions cannot be rewritten");
    auto maximum = lemo::bind_native_max(connection, a)->to_aggregate_expression();
    auto aggregate_common = With::make({maximum}, [](const Expression::Children &refs) { return make<IsNull>(refs.at(0)); });
    auto aggregate_output = alias(aggregate_common);
    auto aggregate = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{aggregate_output}, input);
    auto aggregate_result = cast<const Project>(batch.execute(aggregate));
    check(aggregate_result && aggregate_result->output().at(0)->expr_id() == aggregate_output->expr_id(), "aggregate result computation separated into Project retaining output identity");
    auto lower_aggregate = cast<const Aggregate>(aggregate_result->child());
    check(lower_aggregate && lower_aggregate->aggregate_expressions().size() == 2 && lower_aggregate->child() == input,
        "source PhysicalAggregation extracts grouping key and real native aggregate before final expression");
    auto aggregate_alias = cast<const Alias>(lower_aggregate->aggregate_expressions().back());
    check(aggregate_alias && aggregate_alias->name() == "_aggregateexpression" && aggregate_alias->expr_id() == maximum->result_id(), "aggregate alias keeps source result ID");
    no_with(aggregate_result);
    return aggregate_result;
}
}

static int run_contract(int scenario) {
    try {
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        lemo::execution::PlanningHeapHost heap;
        if (scenario == 3) {
            auto root = heap.export_root([&](PlanningOwnerAccess &) {
                auto batch = make<RewriteBatch>();
                return duplicates_and_aggregate(*batch, connection);
            });
            heap.collect();
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto result = access.borrow(root);
                no_with(result);
                check(result->output().size() == 1 &&
                    cast<const Aggregate>(result->child())->aggregate_expressions().size() == 2 &&
                    result->clone()->fast_equals(*result),
                    "Root retains lowered common-expression aggregate and public identity across frames");
            });
        } else {
            heap.invoke([&](PlanningOwnerAccess &) {
                auto batch = make<RewriteBatch>();
                switch (scenario) {
                case 0: expression_contracts(connection); break;
                case 1: simple_and_projection(*batch); break;
                case 2: joins_conditionals_and_nested(*batch); break;
                default: throw std::invalid_argument("unknown With rewrite scenario");
                }
            });
        }
        heap.close();
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
}

TEST(CatalystRewriteWith, ExpressionContracts) {
    const int status = run_contract(0);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystRewriteWith, SimpleAndProjection) {
    const int status = run_contract(1);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystRewriteWith, JoinsConditionalsAndNested) {
    const int status = run_contract(2);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystRewriteWith, WithExpressionScopingAndRetainedRewrite) {
    const int status = run_contract(3);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
