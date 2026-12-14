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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"

namespace lemo::catalyst {
Project::GCArgs Project::prepare(PlanningOwnerAccess &access, ProjectList project_list, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    for (const auto &expression : project_list) if (!expression) throw std::invalid_argument("null Project named expression");
    std::vector<cppgc::Member<const NamedExpression>> stored;
    stored.reserve(project_list.size());
    for (const auto &expression : project_list) stored.push_back(access.member(expression));
    return {std::move(origin), std::move(children), {std::move(stored), std::nullopt}, options};
}
Project::Project(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : OrderPreservingUnaryNode(access, std::move(prepared.origin), std::move(prepared.children), prepared.options),
      fields_(std::move(prepared.fields)) {}
LogicalPlan::Attributes Project::output() const {
    Attributes result;
    for (const auto &expression : project_list()) result.push_back(expression->to_attribute());
    return result;
}
LogicalPlan::Attributes Project::metadata_output() const {
    auto hidden = get_tag_value(hidden_output_tag);
    return hidden ? *hidden : child()->metadata_output();
}
bool Project::resolved() const {
    auto &slot = fields_.get<1>();
    if (!slot) {
        bool special = false;
        for (const auto &expression : project_list()) {
            if (expression->exists([](const Expression::Ptr &e) {
                return dynamic_cast<const AggregateExpression *>(&*e) != nullptr || dynamic_cast<const Generator *>(&*e) != nullptr ||
                    dynamic_cast<const WindowExpression *>(&*e) != nullptr;
            })) { special = true; break; }
        }
        auto next = std::all_of(expressions().begin(),expressions().end(),[](const Expression::Ptr &e) { return e->resolved(); }) && children_resolved() && !special;
        if (!slot) slot = next;
    }
    return *slot;
}
LogicalPlan::Ptr Project::do_canonicalize() const {
    const auto attributes = child()->output();
    bool unchanged = project_list().size() == attributes.size();
    for (size_t i=0;unchanged && i<project_list().size();++i) {
        if (const auto *alias = dynamic_cast<const Alias *>(&*project_list()[i])) {
            unchanged = alias->child()->semantic_equals(*attributes[i]) && !alias->explicit_metadata() &&
                alias->qualifier().empty() && alias->non_inheritable_metadata_keys().empty();
        } else if (const auto *attribute = dynamic_cast<const Attribute *>(&*project_list()[i])) {
            unchanged = attribute->semantic_equals(*attributes[i]);
        } else unchanged = false;
    }
    return unchanged ? child()->canonicalized() : QueryPlan<LogicalPlan>::do_canonicalize();
}
LogicalPlan::Ptr Project::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    auto options = alias_projection_options();
    if (children.at(0) != child()) options.empty_to_null_ordering_compatible = false;
    return NodeFactory<Project>::make(access, output_expressions(),children.at(0),options);
}
LogicalPlan::Ptr Project::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    ProjectList named;
    for (const auto &expression : expressions) {
        auto value = access.cast<const NamedExpression>(expression);
        if (!value) throw std::invalid_argument("Project requires NamedExpression");
        named.push_back(std::move(value));
    }
    auto options = alias_projection_options();
    options.empty_to_null_ordering_compatible = false;
    return NodeFactory<Project>::make(access, std::move(named),child(),options);
}
bool Project::same_parameters(const LogicalPlan &other) const {
    const auto &p = static_cast<const Project &>(other);
    // Reuse each checked child-expression view within this immutable comparison.
    const auto projects = project_list();
    const auto other_projects = p.project_list();
    if (projects.size() != other_projects.size()) return false;
    for (size_t i = 0; i < projects.size(); ++i)
        if (!projects[i]->fast_equals(*other_projects[i])) return false;
    return true;
}
size_t Project::parameter_hash() const {
    size_t hash = 0;
    for (const auto &expression : project_list()) hash ^= expression->hash_code() + 0x9e3779b9 + (hash << 6) + (hash >> 2);
    return hash;
}
std::string Project::arg_string(int32_t fields) const {
    const auto items = project_list();
    if (items.empty()) return {};
    const auto count = std::min(diagnostic_field_count(fields), items.size());
    std::string result = "[";
    for (size_t i = 0; i < count; ++i) {
        if (i) result += ", ";
        result += items[i]->simple_string(fields);
    }
    if (count < items.size()) {
        if (count) result += ", ";
        result += "... " + std::to_string(items.size() - count) + " more fields";
    }
    return result + ']';
}
std::string Project::code_arguments() const {
    std::string result = "[";
    for (size_t i=0;i<project_list().size();++i) { if (i) result += ',';result += project_list()[i]->as_code(); }
    return result + "]," + child()->as_code();
}
AnyTreeNode::JsonFields Project::json_fields() const {
    std::string list = "[";
    for (size_t i=0;i<project_list().size();++i) { if (i) list += ',';list += project_list()[i]->to_json(); }
    return {{"projectList",list+']'},{"child",child()->to_json()}};
}
Filter::GCArgs Filter::prepare(PlanningOwnerAccess &access, Expression::Ptr condition, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!condition) throw std::invalid_argument("null Filter condition");
    return {std::move(origin), std::move(children), {access.member(condition)}, options};
}
Filter::Filter(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : OrderPreservingUnaryNode(access, std::move(prepared.origin), std::move(prepared.children), prepared.options),
      fields_(std::move(prepared.fields)) {}
std::optional<int64_t> Filter::max_rows() const {
    return condition()->fast_equals(*Literal::false_literal()) ? std::optional<int64_t>(0) : child()->max_rows();
}
std::optional<int64_t> Filter::max_rows_per_partition() const {
    return condition()->fast_equals(*Literal::false_literal()) ? std::optional<int64_t>(0) : child()->max_rows_per_partition();
}
LogicalPlan::Ptr Filter::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    auto options=alias_projection_options();
    if (children.at(0)!=child()) options.empty_to_null_ordering_compatible=false;
    return NodeFactory<Filter>::make(access, condition(),children.at(0),options);
}
LogicalPlan::Ptr Filter::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size()!=1) throw std::invalid_argument("Filter requires one condition");
    return NodeFactory<Filter>::make(access, expressions[0],child(),alias_projection_options());
}
ExpressionSet Filter::compute_valid_constraints(const ConstraintOptions &options) const {
    auto predicates=split_conjunctive_predicates(condition());
    predicates.erase(std::remove_if(predicates.begin(),predicates.end(),[](const Expression::Ptr &e) {
        return SubqueryExpression<LogicalPlan>::has_correlated_subquery(*e);
    }),predicates.end());
    return child()->constraints(options).concat(ExpressionSet(std::move(predicates)).iterator());
}
} // namespace lemo::catalyst
