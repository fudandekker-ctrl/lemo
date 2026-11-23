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
#include "cspark/catalyst/optimizer/rewrite_with_expression.hpp"
#include "cspark/catalyst/optimizer/pull_out_grouping_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include <iostream>
#include <set>
#include <thread>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected, message);
}
auto attribute(std::string name = "a", bool nullable = true) { return std::make_shared<AttributeReference>(std::move(name), d::LogicalType::INTEGER, nullable); }
auto alias(Expr e, std::string name = "result") { return std::make_shared<Alias>(std::move(e), std::move(name)); }
auto project(Expr e, Plan child) { return std::make_shared<Project>(Project::ProjectList{alias(std::move(e))}, std::move(child)); }
Expr selected(const Plan &p) {
    auto projection = std::dynamic_pointer_cast<const Project>(p); check(bool(projection), "expected Project");
    auto named = std::dynamic_pointer_cast<const Alias>(projection->project_list().at(0)); check(bool(named), "expected named result"); return named->child();
}
auto repeated(Expr value) {
    return With::make({std::move(value)}, [](const Expression::Children &refs) { return std::make_shared<And>(refs[0], refs[0]); });
}
class RewriteBatch final : public RuleExecutor<LogicalPlan> {
protected:
    std::vector<Batch> batches() const override {
        return {{"Rewrite With expression", fixed_point(5), {
            std::make_shared<PullOutGroupingExpressions>(), std::make_shared<RewriteWithExpression>(RewriteWithExpressionOptions{false, true})}}};
    }
    std::string name() const override { return "RewriteWithSourceBatchFixture"; }
    RuleExecutorSettings settings() const override { RuleExecutorSettings options; options.testing = true; return options; }
};
void no_with(const Plan &p) {
    check(!p->tree_pattern_bits().contains_pattern(TreePattern::WITH_EXPRESSION), "fixed-point removes all With expressions");
    p->foreach([&](const Plan &node) { for (const auto &e : node->expressions()) {
        check(!e->tree_pattern_bits().contains_pattern(TreePattern::COMMON_EXPR_REF), "no common refs left dangling after lowering");
    }});
}
// This fixture only proves the explicit unsupported-domain guard. It has no
// evaluator and does not represent a native implementation of volatility.
class VolatileFixture final : public UnaryExpression {
public:
    explicit VolatileFixture(Expr child) : UnaryExpression(std::move(child)) {}
    d::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool deterministic() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "VolatileWithGuardFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<VolatileFixture>(children.at(0)); }
};
void expression_contracts(d::Connection &connection) {
    std::vector<std::vector<int64_t>> ids(4); std::vector<std::thread> threads;
    for (size_t i = 0; i < ids.size(); ++i) threads.emplace_back([&, i] { for (int j = 0; j < 32; ++j) ids[i].push_back(CommonExpressionId{}.id); });
    for (auto &thread : threads) thread.join();
    std::set<int64_t> unique; for (const auto &part : ids) unique.insert(part.begin(), part.end());
    check(unique.size() == 128, "common expression IDs remain unique across threads");
    CommonExpressionId outer(999999); check(outer.canonicalize({{1, 2}}) == outer, "outer-scope ID absent from map remains unchanged");
    auto a = attribute(); auto definition = std::make_shared<CommonExpressionDef>(a); auto ref = std::make_shared<CommonExpressionRef>(*definition);
    auto with = std::make_shared<With>(ref, With::Definitions{definition});
    check(with->children().size() == 2 && with->children()[0] == ref && with->children()[1] == definition && !with->foldable(), "source child-plus-definitions shape and unevaluable contract");
    auto replacement_value = std::make_shared<AttributeReference>("changed", d::LogicalType::BIGINT, false);
    auto replacement = std::make_shared<CommonExpressionDef>(replacement_value, definition->id());
    auto changed = std::dynamic_pointer_cast<const With>(with->with_new_children({ref, replacement}));
    auto changed_ref = std::dynamic_pointer_cast<const CommonExpressionRef>(changed->child());
    check(changed_ref && changed_ref->id() == ref->id() && changed_ref->data_type() == d::LogicalType::BIGINT && !changed_ref->nullable(), "definition type and nullability update matching refs");
    check(with->child() == ref && ref->data_type() == d::LogicalType::INTEGER && ref->nullable(), "copy leaves original ref immutable");
    const auto list_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto old_facts = TypeAnnotations::collection(list_type, true, TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    auto new_facts = TypeAnnotations::collection(list_type, false, TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    auto old_value = std::make_shared<AttributeReference>("items", list_type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, old_facts);
    auto new_value = old_value->with_type_annotations(new_facts);
    auto old_definition = std::make_shared<CommonExpressionDef>(old_value); auto old_ref = std::make_shared<CommonExpressionRef>(*old_definition);
    auto annotated = std::make_shared<With>(old_ref, With::Definitions{old_definition});
    auto new_definition = std::make_shared<CommonExpressionDef>(new_value, old_definition->id());
    auto annotations_changed = std::dynamic_pointer_cast<const With>(annotated->with_new_children({old_ref, new_definition}));
    check(same_type_annotations(annotations_changed->child()->type_annotations(), new_facts), "annotation-only change propagates to matching common ref");
    auto first = repeated(std::make_shared<IsNull>(a)), second = repeated(std::make_shared<IsNull>(a));
    check(first->defs()[0]->id() != second->defs()[0]->id() && first->canonicalized()->fast_equals(*second->canonicalized()), "scope IDs canonicalize structurally equivalent With expressions equally");
    auto b = attribute("b");
    auto nested = With::make({std::make_shared<IsNull>(a)}, [&](const Expression::Children &outer_refs) {
        return With::make({std::make_shared<IsNull>(b)}, [&](const Expression::Children &inner_refs) {
            return std::make_shared<And>(outer_refs[0], inner_refs[0]);
        });
    });
    auto canonical = std::dynamic_pointer_cast<const With>(nested->canonicalized());
    auto canonical_inner = std::dynamic_pointer_cast<const With>(canonical->child());
    check(canonical_inner && canonical->defs()[0]->id().canonicalized && canonical_inner->defs()[0]->id().canonicalized &&
        canonical->defs()[0]->id() != canonical_inner->defs()[0]->id(), "canonical numbering keeps inner and outer definition scopes distinct");
    auto illegal_aggregate = cspark::bind_native_count(connection, ref)->to_aggregate_expression();
    rejects([&] { std::make_shared<With>(illegal_aggregate, With::Definitions{definition}); }, "aggregate cannot capture common refs from enclosing With scope");
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({a}));
    rejects([&] { compiler.compile(first); }, "unlowered With has no native evaluator fallback");
}
void simple_and_projection(const RewriteBatch &batch) {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::BOOLEAN, true);
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto cheap = project(repeated(a), input); auto cheap_result = std::dynamic_pointer_cast<const Project>(batch.execute(cheap));
    auto inlined = std::dynamic_pointer_cast<const And>(selected(cheap_result));
    check(cheap_result->child() == input && inlined && inlined->left() == a && inlined->right() == a, "cheap common expression inlined without input Project");
    auto expensive = std::make_shared<IsNull>(a); auto original = project(repeated(expensive), input);
    auto result = std::dynamic_pointer_cast<const Project>(batch.execute(original));
    auto lower = std::dynamic_pointer_cast<const Project>(result->child());
    check(lower && lower->child() == input && lower->project_list().size() == 2, "noncheap repeated common expression computed in one input alias");
    auto common = std::dynamic_pointer_cast<const Alias>(lower->project_list().back());
    auto expression = std::dynamic_pointer_cast<const And>(selected(result));
    auto left = std::dynamic_pointer_cast<const Attribute>(expression->left()), right = std::dynamic_pointer_cast<const Attribute>(expression->right());
    check(common && common->child() == expensive && common->name() == "_common_expr_0" && left && right &&
        left->expr_id() == common->expr_id() && right->expr_id() == common->expr_id(), "both refs share one computed Alias identity");
    check(result->output()[0]->expr_id() == original->output()[0]->expr_id(), "rewritten Project keeps public output ExprId");
    auto once = With::make({expensive}, [](const Expression::Children &refs) { return std::make_shared<Not>(refs[0]); });
    auto once_result = std::dynamic_pointer_cast<const Project>(batch.execute(project(once, input)));
    check(once_result->child() == input && std::dynamic_pointer_cast<const Not>(selected(once_result))->child() == expensive, "noncheap expression used once is inlined");
    auto filter = std::make_shared<Filter>(repeated(expensive), input);
    auto filtered = std::dynamic_pointer_cast<const Project>(batch.execute(filter));
    auto rewritten_filter = std::dynamic_pointer_cast<const Filter>(filtered->child());
    check(filtered->output() == filter->output() && rewritten_filter && std::dynamic_pointer_cast<const Project>(rewritten_filter->child()), "Filter removes added temporary column from public output");
    no_with(result); no_with(filtered);
    RewriteWithExpression native_names; auto source_names = std::dynamic_pointer_cast<const Project>(native_names.apply(original));
    auto named_input = std::dynamic_pointer_cast<const Project>(source_names->child());
    auto expected_name = "_common_expr_" + std::to_string(std::dynamic_pointer_cast<const With>(selected(original))->defs()[0]->id().id);
    check(std::dynamic_pointer_cast<const Alias>(named_input->project_list().back())->name() == expected_name, "source default alias uses common expression ID");
}
void joins_conditionals_and_nested(const RewriteBatch &batch) {
    auto a = attribute("a"), b = attribute("b");
    auto left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}); auto right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    for (int side = 0; side < 2; ++side) {
        auto value = std::make_shared<IsNull>(side ? Expr(b) : Expr(a));
        auto original = std::make_shared<Join>(left, right, std::make_shared<Inner>(), repeated(value));
        auto result = std::dynamic_pointer_cast<const Project>(batch.execute(original));
        auto join = std::dynamic_pointer_cast<const Join>(result->child());
        check(result->output() == original->output() && join, "Join temporary columns projected away");
        check(side ? (join->left() == left && bool(std::dynamic_pointer_cast<const Project>(join->right()))) :
            (join->right() == right && bool(std::dynamic_pointer_cast<const Project>(join->left()))), "common expression placed on only owning Join input");
    }
    auto cross = std::make_shared<And>(std::make_shared<IsNull>(a), std::make_shared<IsNull>(b));
    auto cross_result = std::dynamic_pointer_cast<const Join>(batch.execute(std::make_shared<Join>(left, right, std::make_shared<Inner>(), repeated(cross))));
    check(cross_result && cross_result->left() == left && cross_result->right() == right &&
        std::dynamic_pointer_cast<const And>(*cross_result->condition())->left() == cross, "deterministic common expression spanning both Join inputs is inlined");
    auto condition = std::make_shared<If>(Literal::false_literal(), repeated(std::make_shared<IsNull>(a)), Literal::false_literal());
    auto conditional = std::dynamic_pointer_cast<const Project>(batch.execute(project(condition, left)));
    check(conditional->child() == left && std::dynamic_pointer_cast<const If>(selected(conditional)), "conditional branch With is not hoisted into always-evaluated input Project");
    auto predicate = std::make_shared<If>(repeated(std::make_shared<IsNull>(a)), Literal::true_literal(), Literal::false_literal());
    auto predicate_result = std::dynamic_pointer_cast<const Project>(batch.execute(project(predicate, left)));
    check(bool(std::dynamic_pointer_cast<const Project>(predicate_result->child())), "always-evaluated conditional predicate may use input Project");
    auto nested = With::make({std::make_shared<IsNull>(a)}, [&](const Expression::Children &outer) {
        return With::make({std::make_shared<Not>(outer[0])}, [&](const Expression::Children &inner) { return std::make_shared<And>(inner[0], outer[0]); });
    });
    auto nested_result = batch.execute(project(nested, left)); no_with(nested_result);
    auto scalar = std::make_shared<ScalarSubquery>(project(repeated(std::make_shared<IsNull>(a)), left));
    auto held = batch.execute(project(scalar, std::make_shared<OneRowRelation>()));
    auto held_scalar = std::dynamic_pointer_cast<const ScalarSubquery>(selected(held));
    check(held_scalar && held_scalar->expr_id() == scalar->expr_id(), "held subquery keeps expression identity"); no_with(held_scalar->plan());
    auto volatile_cross = std::make_shared<VolatileFixture>(cross);
    rejects([&] { batch.execute(std::make_shared<Join>(left, right, std::make_shared<Inner>(), repeated(volatile_cross))); }, "repeated cross-input nondeterminism explicitly rejected instead of duplicated");
    auto volatile_branch = std::make_shared<If>(Literal::false_literal(), repeated(std::make_shared<VolatileFixture>(std::make_shared<IsNull>(a))), Literal::false_literal());
    rejects([&] { batch.execute(project(volatile_branch, left)); }, "conditional repeated nondeterminism requires branch-local once evaluation");
    auto both_inputs = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto correlated_branch = With::make({std::make_shared<IsNull>(a)}, [&](const Expression::Children &outer) {
        return std::make_shared<If>(Literal::false_literal(),
            With::make({std::make_shared<IsNull>(b)}, [&](const Expression::Children &inner) {
                return std::make_shared<And>(outer[0], inner[0]);
            }), Literal::false_literal());
    });
    auto correlated_result = std::dynamic_pointer_cast<const Project>(batch.execute(project(correlated_branch, both_inputs)));
    auto done_branch = std::dynamic_pointer_cast<const If>(selected(correlated_result));
    auto done_body = std::dynamic_pointer_cast<const And>(done_branch->true_value());
    check(correlated_result->child() == both_inputs && done_body &&
        std::dynamic_pointer_cast<const IsNull>(done_body->left())->child() == a &&
        std::dynamic_pointer_cast<const IsNull>(done_body->right())->child() == b,
        "conditional inner With preserves outer-scope ref for its owner without hoisting branch computation");
    auto branch_definition = std::make_shared<CommonExpressionDef>(std::make_shared<VolatileFixture>(std::make_shared<IsNull>(a)));
    auto branch_ref = std::make_shared<CommonExpressionRef>(*branch_definition);
    auto branch_left = std::make_shared<With>(branch_ref, With::Definitions{branch_definition});
    auto branch_right = std::make_shared<With>(branch_ref, With::Definitions{branch_definition});
    auto exclusive = std::make_shared<If>(std::make_shared<IsNull>(a), branch_left, branch_right);
    auto exclusive_result = std::dynamic_pointer_cast<const Project>(batch.execute(project(exclusive, left)));
    auto exclusive_body = std::dynamic_pointer_cast<const If>(selected(exclusive_result));
    check(exclusive_result->child() == left && exclusive_body->true_value() == branch_definition->child() &&
        exclusive_body->false_value() == branch_definition->child(), "mutually exclusive single-use With branches may inline nondeterministic definitions once each");
    no_with(correlated_result); no_with(exclusive_result);
    no_with(conditional); no_with(predicate_result);
}
void duplicates_and_aggregate(const RewriteBatch &batch, d::Connection &connection) {
    auto a = attribute("a"), b = attribute("b"); auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto definition = std::make_shared<CommonExpressionDef>(std::make_shared<IsNull>(a)); auto ref = std::make_shared<CommonExpressionRef>(*definition);
    auto first = std::make_shared<With>(std::make_shared<And>(ref, ref), With::Definitions{definition});
    auto second = std::make_shared<With>(std::make_shared<Or>(ref, ref), With::Definitions{definition});
    auto original = std::make_shared<Project>(Project::ProjectList{alias(first, "x"), alias(second, "y")}, input);
    auto result = std::dynamic_pointer_cast<const Project>(batch.execute(original));
    auto lower = std::dynamic_pointer_cast<const Project>(result->child());
    check(lower && lower->project_list().size() == 3, "same common ID across With expressions shares a single projected Alias");
    auto wrong_definition = std::make_shared<CommonExpressionDef>(std::make_shared<IsNull>(b), definition->id());
    auto wrong_ref = std::make_shared<CommonExpressionRef>(*wrong_definition);
    auto wrong = std::make_shared<With>(std::make_shared<And>(wrong_ref, wrong_ref), With::Definitions{wrong_definition});
    rejects([&] { batch.execute(std::make_shared<Project>(Project::ProjectList{alias(first), alias(wrong)}, input)); }, "testing detects reused common ID with different noncheap definition");
    auto canonical = first->canonicalized();
    rejects([&] { batch.execute(project(canonical, input)); }, "canonicalized common definitions cannot be rewritten");
    auto maximum = cspark::bind_native_max(connection, a)->to_aggregate_expression();
    auto aggregate_common = With::make({maximum}, [](const Expression::Children &refs) { return std::make_shared<IsNull>(refs[0]); });
    auto aggregate_output = alias(aggregate_common);
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{aggregate_output}, input);
    auto aggregate_result = std::dynamic_pointer_cast<const Project>(batch.execute(aggregate));
    check(aggregate_result && aggregate_result->output()[0]->expr_id() == aggregate_output->expr_id(), "aggregate result computation separated into Project retaining output identity");
    auto lower_aggregate = std::dynamic_pointer_cast<const Aggregate>(aggregate_result->child());
    check(lower_aggregate && lower_aggregate->aggregate_expressions().size() == 2 && lower_aggregate->child() == input,
        "source PhysicalAggregation extracts grouping key and real native aggregate before final expression");
    auto aggregate_alias = std::dynamic_pointer_cast<const Alias>(lower_aggregate->aggregate_expressions().back());
    check(aggregate_alias && aggregate_alias->name() == "_aggregateexpression" && aggregate_alias->expr_id() == maximum->result_id(), "aggregate alias keeps source result ID");
    no_with(aggregate_result);
}
}
int main() {
    try {
        d::DuckDB database(nullptr); d::Connection connection(database); RewriteBatch batch;
        expression_contracts(connection); simple_and_projection(batch); joins_conditionals_and_nested(batch); duplicates_and_aggregate(batch, connection);
        std::cout << "With expression and rewrite contracts passed (native evaluator only for aggregate binding)\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
