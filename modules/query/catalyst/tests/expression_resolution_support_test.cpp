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
#include "lemo/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolution_context.hpp"
#include "lemo/catalyst/analysis/resolver/resolved_project_list.hpp"
#include "lemo/catalyst/analysis/resolver/produces_unresolved_subtree.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include <functional>
#include <iostream>
#include <utility>

namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
struct ChildrenHelper : ResolvesExpressionChildren {
    using ResolvesExpressionChildren::with_resolved_children;
};
struct SubtreeHelper : ProducesUnresolvedSubtree {
    using ProducesUnresolvedSubtree::with_resolved_subtree;
};
class HardCodedResolver final:public lemo::execution::PlanningHeapObject,public TreeNodeResolver<Expression,Expression> {
    struct GCArgs{std::tuple<cppgc::Member<const Expression>> fields;};friend struct lemo::catalyst::NodeFactory<HardCodedResolver>;static GCArgs prepare(PlanningOwnerAccess &access,Expression::Ptr result){return {{access.member(result)}};}
public:
    HardCodedResolver(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);TreeNodeResolver<Expression,Expression>::Trace(v);fields_.Trace(v);}
    Expression::Ptr resolve(const Expression::Ptr &)const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:PlanningFields<cppgc::Member<const Expression>> fields_;
};
void result_contracts() {
    auto context=make_node<ExpressionResolutionContext>();
    check(!context->has_aggregate_expressions_in_a_subtree() &&
          !context->has_attribute_in_a_subtree() && !context->has_lateral_column_alias(),
          "context starts with all flags false");
    auto aggregate=make_node<ExpressionResolutionContext>(true,false,false);auto attribute=make_node<ExpressionResolutionContext>(false,true,false);
    context->merge(*aggregate);
    context->merge(*attribute);
    context->merge(*make_node<ExpressionResolutionContext>(false,false,true));
    context->merge(*make_node<ExpressionResolutionContext>());
    check(context->has_aggregate_expressions_in_a_subtree() && context->has_attribute_in_a_subtree() &&
          context->has_lateral_column_alias(), "merge accumulates independent subtree facts");
    check(!aggregate->has_attribute_in_a_subtree() && !attribute->has_lateral_column_alias(),
          "merge does not mutate child contexts");
    auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    ResolvedProjectList first({a}, true, false, true);
    ResolvedProjectList equal({CurrentAccess::get().cast<const NamedExpression>(a->clone())},
                              true, false, true);
    check(first == equal, "project result compares structural expressions and all flags");
    equal.has_attributes = true;
    check(!(first == equal), "project result keeps attribute and aggregate flags distinct");
}
void child_resolution() {
    ChildrenHelper helper;
    auto one = make_node<Literal>(duckdb::Value::INTEGER(1));
    auto two = make_node<Literal>(duckdb::Value::INTEGER(2));
    auto root = make_node<Alias>(one, "result");
    auto resolver=make_node<HardCodedResolver>(two);
    auto replaced = helper.with_resolved_children(root, [&](const Expression::Ptr &child) {
        check(child == one, "callback receives original child");
        return resolver->resolve(child);
    });
    check(replaced->child() == two && replaced->name() == root->name() &&
          replaced->expr_id() == root->expr_id() && root->child() == one,
          "typed child copy preserves node parameters and immutable original");
    auto ordered = make_node<Coalesce>(Expression::Children{one, two, one});
    std::vector<Expression::Ptr> seen;
    const auto copied = helper.with_resolved_children(ordered, [&](const Expression::Ptr &child) {
        seen.push_back(child);
        return child == one ? Expression::Ptr(two) : Expression::Ptr(one);
    });
    check(seen == Expression::Children{one, two, one} &&
          copied->children().to_vector() == Expression::Children{two, one, two},
          "child mapping preserves order and duplicate positions");
    auto leaf = helper.with_resolved_children(one, [&](const Expression::Ptr &) -> Expression::Ptr {
        throw std::runtime_error("leaf has no callback");
    });
    check(leaf == one, "leaf uses withNewChildren identity");
    try {
        helper.with_resolved_children(root, [&](const Expression::Ptr &) -> Expression::Ptr {
            throw std::domain_error("resolver child failure");
        });
        throw std::runtime_error("child error was hidden");
    } catch (const std::domain_error &) {}
}
void subtree_boundaries() {
    using namespace expression_resolver_tags;
    ChildrenHelper children;
    SubtreeHelper helper;
    auto old_child = make_node<Literal>(duckdb::Value::INTEGER(1));
    Expression::Ptr original = make_node<Alias>(old_child, "old");
    Expression::Ptr generated_child;
    Expression::Ptr generated_root;
    size_t resolved_old = 0, resolved_new = 0;
    std::function<Expression::Ptr(const Expression::Ptr &)> resolve;
    resolve = [&](const Expression::Ptr &expression) -> Expression::Ptr {
        // Consumer contract from ExpressionResolver.tryPopSinglePassSubtreeBoundary.
        if (expression->get_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY)) {
            expression->unset_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY);
            return expression;
        }
        if (expression == old_child) ++resolved_old;
        else ++resolved_new;
        return children.with_resolved_children(expression, resolve);
    };
    auto result = helper.with_resolved_subtree(original, resolve, [&] {
        check(old_child->get_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY).has_value(),
              "boundary is installed before replacement body");
        old_child->set_tag_value(SINGLE_PASS_IS_LCA, std::monostate{});
        generated_child = make_node<Alias>(old_child, "new_child");
        generated_root = make_node<Alias>(generated_child, "new_root");
        return generated_root;
    });
    check(result == generated_root && resolved_old == 0 && resolved_new == 1,
          "callback resolves new descendants once, never replacement root or original child");
    check(!old_child->get_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY) &&
          old_child->get_tag_value(SINGLE_PASS_IS_LCA).has_value(),
          "boundary is consumed without clearing unrelated resolution tags");
    auto discarded = make_node<Literal>(duckdb::Value::INTEGER(9));
    Expression::Ptr failing_source = make_node<Alias>(discarded, "failed");
    try {
        helper.with_resolved_subtree(failing_source, resolve, []() -> Expression::Ptr {
            throw std::domain_error("replacement failure");
        });
        throw std::runtime_error("replacement error was hidden");
    } catch (const std::domain_error &) {}
    check(discarded->get_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY).has_value(),
          "source has no failure rollback: discard failed one-shot resolver tree");
}
}

TEST(CatalystExpressionResolutionSupport, ResultContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { result_contracts(); });
}

TEST(CatalystExpressionResolutionSupport, ChildResolution) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { child_resolution(); });
}

TEST(CatalystExpressionResolutionSupport, SubtreeBoundaries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { subtree_boundaries(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
