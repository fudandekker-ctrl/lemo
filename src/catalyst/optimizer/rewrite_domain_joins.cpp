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
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/plans/logical/domain_join.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
namespace cspark::catalyst {
namespace {
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void require_conditions(const Expression::Children &conditions) {
    for (const auto &condition : conditions) if (!condition) throw std::invalid_argument("null domain join condition");
}
Expr equality(Expr left, Expr right, const CorrelationComparisonBinder &binder) {
    if (!binder) throw std::invalid_argument("domain rewrite requires native comparison binder");
    auto request = std::make_shared<EqualNullSafe>(std::move(left), std::move(right));
    auto result = binder(request);
    if (!result || !dynamic_cast<const EqualNullSafe *>(result.get()) || !result->binding_matches_input() ||
        !result->left()->fast_equals(*request->left()) || !result->right()->fast_equals(*request->right()))
        throw std::invalid_argument("domain comparison binder must preserve operands and NULL-safe equality with valid native binding");
    return result;
}
using DomainMap = std::vector<std::pair<AttributePtr, Expr>>;
DomainMap build_domain_map(const Expression::Children &conditions, const LogicalPlan::Attributes &domain) {
    const auto set = AttributeSet::from_expressions(Expression::Children(domain.begin(), domain.end()));
    DomainMap result;
    for (const auto &condition : conditions) {
        AttributePtr attribute; Expr expression;
        if (const auto eq = std::dynamic_pointer_cast<const EqualNullSafe>(condition)) {
            attribute = std::dynamic_pointer_cast<const Attribute>(eq->left());
            expression = eq->right();
        } else if (const auto null = std::dynamic_pointer_cast<const IsNull>(condition)) {
            attribute = std::dynamic_pointer_cast<const Attribute>(null->child());
            if (attribute) expression = std::make_shared<Literal>(duckdb::Value(attribute->data_type()),attribute->type_annotations());
        }
        if (attribute && set.contains(*attribute)) {
            auto found = std::find_if(result.begin(), result.end(), [&](const auto &entry) {return entry.first->fast_equals(*attribute);});
            if (found == result.end()) result.emplace_back(attribute,expression);
            else found->second = expression;
        }
    }
    return result;
}
}
std::pair<LogicalPlan::Ptr, Expression::Children> DecorrelateInnerQuery::deduplicate(
    const LogicalPlan::Ptr &inner, const Expression::Children &conditions, const AttributeSet &outer_output) {
    if (!inner) throw std::invalid_argument("null inner query");
    require_conditions(conditions);
    const auto duplicates = inner->output_set().intersect(outer_output);
    if (duplicates.empty()) return {inner,conditions};
    AttributeMap<std::shared_ptr<const Alias>>::Entries entries;
    for (const auto &attribute : duplicates.iterator()) entries.emplace_back(attribute,std::make_shared<Alias>(attribute,attribute->simple_string(25)));
    const AttributeMap<std::shared_ptr<const Alias>> aliases(std::move(entries));
    Project::ProjectList output;
    for (const auto &attribute : inner->output()) {
        const auto alias = aliases.get(*attribute);
        output.push_back(alias ? std::shared_ptr<const NamedExpression>(*alias) : std::shared_ptr<const NamedExpression>(attribute));
    }
    Expression::Children next;
    for (const auto &condition : conditions) next.push_back(condition->transform([&](const Expr &e)->std::optional<Expr> {
        if (const auto attribute = std::dynamic_pointer_cast<const Attribute>(e)) {
            if (const auto alias = aliases.get(*attribute)) return (*alias)->to_attribute();
        }
        return {};
    }));
    return {std::make_shared<Project>(std::move(output),inner),std::move(next)};
}
Expression::Children DecorrelateInnerQuery::push_domain_conditions_through_set_operation(
    const Expression::Children &conditions, const LogicalPlan::Ptr &set_operation, const LogicalPlan::Ptr &child,
    const CorrelationComparisonBinder &binder) {
    if (!set_operation || !child) throw std::invalid_argument("null domain set-operation input");
    require_conditions(conditions);
    const auto output = set_operation->output(), child_output = child->output();
    if (output.size() != child_output.size()) throw std::invalid_argument("domain set-operation output widths differ");
    AttributeMap<AttributePtr>::Entries entries;
    for (size_t i=0;i<output.size();++i) entries.emplace_back(output[i],child_output[i]);
    const AttributeMap<AttributePtr> mapping(std::move(entries));
    Expression::Children result;
    for (const auto &condition : conditions) if (const auto eq=std::dynamic_pointer_cast<const EqualNullSafe>(condition)) {
        if (const auto attribute=std::dynamic_pointer_cast<const Attribute>(eq->left()))
            result.push_back(equality(mapping.get_or_else(*attribute,[&]{return attribute;}),eq->right(),binder));
    }
    return result;
}
Expression::Children DecorrelateInnerQuery::push_domain_conditions_through_semi_anti_join(
    const Expression::Children &conditions, const Join &join, const DomainJoinRewriteOptions &options) {
    require_conditions(conditions);
    auto result=conditions;
    if (!join.condition() || !options.decorrelate_set_ops_enabled) return result;
    for (const auto &condition : PredicateHelper::split_conjunctive_predicates(*join.condition())) {
        const auto eq=std::dynamic_pointer_cast<const EqualNullSafe>(condition);
        if (!eq) continue;
        const auto left=std::dynamic_pointer_cast<const Attribute>(eq->left()),right=std::dynamic_pointer_cast<const Attribute>(eq->right());
        if (!left || !right) continue;
        for (const auto &domain_condition : conditions) if (const auto domain_eq=std::dynamic_pointer_cast<const EqualNullSafe>(domain_condition)) {
            const auto inner=std::dynamic_pointer_cast<const Attribute>(domain_eq->left());
            if (inner && inner->semantic_equals(*left)) result.push_back(equality(right,domain_eq->right(),options.bind_comparison));
        }
    }
    return result;
}
LogicalPlan::Ptr DecorrelateInnerQuery::rewrite_domain_joins(const LogicalPlan::Ptr &outer,
    const LogicalPlan::Ptr &inner, const Expression::Children &conditions, const DomainJoinRewriteOptions &options) {
    if (!outer || !inner) throw std::invalid_argument("null domain rewrite plan");
    require_conditions(conditions);
    if (const auto domain=std::dynamic_pointer_cast<const DomainJoin>(inner)) {
        const auto mapping=build_domain_map(conditions,domain->domain_attrs());
        LogicalPlan::Ptr child=domain->child();
        if (dynamic_cast<const LeftOuter *>(domain->join_type().get())) {
            if (!domain->condition()) throw std::logic_error("LeftOuter domain join requires condition");
            const auto condition=(*domain->condition())->transform([&](const Expr &e)->std::optional<Expr> {
                if (const auto attribute=std::dynamic_pointer_cast<const Attribute>(e))
                    for (const auto &entry : mapping) if (entry.first->fast_equals(*attribute)) return entry.second;
                return {};
            });
            child=rewrite_domain_joins(outer,child,PredicateHelper::split_conjunctive_predicates(condition),options);
        } else {
            if (child->exists([](const Plan &p){return bool(std::dynamic_pointer_cast<const DomainJoin>(p));}))
                throw std::logic_error("child of Inner domain join cannot contain another domain join");
        }
        if (mapping.size()!=domain->domain_attrs().size()) throw std::logic_error("unable to rewrite domain join with incomplete domain conditions");
        Expression::Children grouping;Aggregate::AggregateList output;
        for (const auto &attribute : domain->domain_attrs()) {
            const auto found=std::find_if(mapping.begin(),mapping.end(),[&](const auto &entry){return entry.first->fast_equals(*attribute);});
            if (found==mapping.end()) throw std::logic_error("domain attribute missing from condition map");
            grouping.push_back(found->second);
            output.push_back(std::make_shared<Alias>(found->second,attribute->name(),attribute->expr_id()));
        }
        auto aggregate=std::make_shared<Aggregate>(std::move(grouping),std::move(output),outer);
        if (dynamic_cast<const OneRowRelation *>(child.get())) return aggregate;
        return std::make_shared<Join>(aggregate,child,domain->join_type(),domain->condition());
    }
    if (dynamic_cast<const Union *>(inner.get()) || dynamic_cast<const SetOperation *>(inner.get()))
        return inner->map_children([&](const Plan &child) {return rewrite_domain_joins(outer,child,push_domain_conditions_through_set_operation(conditions,inner,child,options.bind_comparison),options);});
    if (const auto join=std::dynamic_pointer_cast<const Join>(inner); join && LeftSemiOrAnti::unapply(join->join_type())) {
        const auto mapped=push_domain_conditions_through_semi_anti_join(conditions,*join,options);
        return inner->map_children([&](const Plan &child){return rewrite_domain_joins(outer,child,mapped,options);});
    }
    return inner->map_children([&](const Plan &child){return rewrite_domain_joins(outer,child,conditions,options);});
}
} // namespace cspark::catalyst
