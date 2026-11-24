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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"

namespace cspark::catalyst {
Project::Prepared Project::prepare(ProjectList project_list, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(std::move(raw_children));
    for (const auto &expression : project_list) if (!expression) throw std::invalid_argument("null Project named expression");
    return {std::move(origin), std::move(children), std::move(project_list), options};
}
Project::Project(ProjectList project_list,Ptr child,AliasProjectionOptions options)
    : Project(prepare(std::move(project_list), std::move(child), options)) {}
Project::Project(Prepared &&prepared) noexcept
    : OrderPreservingUnaryNode(std::move(prepared.origin), std::move(prepared.children), prepared.options),
      project_list_(std::move(prepared.project_list)) {
    static_assert(std::is_nothrow_move_constructible_v<ProjectList>);
    static_assert(std::is_nothrow_default_constructible_v<std::once_flag>);
}
LogicalPlan::Attributes Project::output() const {
    Attributes result;
    for (const auto &expression : project_list_) result.push_back(expression->to_attribute());
    return result;
}
LogicalPlan::Attributes Project::metadata_output() const {
    auto hidden = get_tag_value(hidden_output_tag);
    return hidden ? *hidden : child()->metadata_output();
}
bool Project::resolved() const {
    std::call_once(resolved_once_,[&] {
        bool special = false;
        for (const auto &expression : project_list_) {
            if (expression->exists([](const Expression::Ptr &e) {
                return dynamic_cast<const AggregateExpression *>(e.get()) != nullptr || dynamic_cast<const Generator *>(e.get()) != nullptr ||
                    dynamic_cast<const WindowExpression *>(e.get()) != nullptr;
            })) { special = true; break; }
        }
        resolved_ = std::all_of(expressions().begin(),expressions().end(),[](const Expression::Ptr &e) { return e->resolved(); }) && children_resolved() && !special;
    });
    return resolved_;
}
LogicalPlan::Ptr Project::do_canonicalize() const {
    const auto attributes = child()->output();
    bool unchanged = project_list_.size() == attributes.size();
    for (size_t i=0;unchanged && i<project_list_.size();++i) {
        if (const auto *alias = dynamic_cast<const Alias *>(project_list_[i].get())) {
            unchanged = alias->child()->semantic_equals(*attributes[i]) && !alias->explicit_metadata() &&
                alias->qualifier().empty() && alias->non_inheritable_metadata_keys().empty();
        } else if (const auto *attribute = dynamic_cast<const Attribute *>(project_list_[i].get())) {
            unchanged = attribute->semantic_equals(*attributes[i]);
        } else unchanged = false;
    }
    return unchanged ? child()->canonicalized() : QueryPlan<LogicalPlan>::do_canonicalize();
}
LogicalPlan::Ptr Project::copy_with_children(Children children) const {
    auto options = alias_projection_options();
    if (children.at(0) != child()) options.empty_to_null_ordering_compatible = false;
    return std::make_shared<Project>(project_list_,children.at(0),options);
}
LogicalPlan::Ptr Project::copy_with_expressions(Expressions expressions) const {
    ProjectList named;
    for (const auto &expression : expressions) {
        auto value = std::dynamic_pointer_cast<const NamedExpression>(expression);
        if (!value) throw std::invalid_argument("Project requires NamedExpression");
        named.push_back(std::move(value));
    }
    auto options = alias_projection_options();
    options.empty_to_null_ordering_compatible = false;
    return std::make_shared<Project>(std::move(named),child(),options);
}
bool Project::same_parameters(const LogicalPlan &other) const {
    const auto &p = static_cast<const Project &>(other);
    if (project_list_.size() != p.project_list_.size()) return false;
    for (size_t i=0;i<project_list_.size();++i) if (!project_list_[i]->fast_equals(*p.project_list_[i])) return false;
    return true;
}
size_t Project::parameter_hash() const {
    size_t hash = 0;
    for (const auto &expression : project_list_) hash ^= expression->hash_code() + 0x9e3779b9 + (hash << 6) + (hash >> 2);
    return hash;
}
std::string Project::arg_string(size_t fields) const {
    std::string result = "[";
    for (size_t i=0;i<std::min(fields,project_list_.size());++i) {
        if (i) result += ", ";
        result += project_list_[i]->simple_string(fields);
    }
    if (project_list_.size() > fields) result += ", ...";
    return result + ']';
}
std::string Project::code_arguments() const {
    std::string result = "[";
    for (size_t i=0;i<project_list_.size();++i) { if (i) result += ',';result += project_list_[i]->as_code(); }
    return result + "]," + child()->as_code();
}
AnyTreeNode::JsonFields Project::json_fields() const {
    std::string list = "[";
    for (size_t i=0;i<project_list_.size();++i) { if (i) list += ',';list += project_list_[i]->to_json(); }
    return {{"projectList",list+']'},{"child",child()->to_json()}};
}
Filter::Prepared Filter::prepare(Expression::Ptr condition, Ptr child, AliasProjectionOptions options) {
    // The original unary parent forms its vector before capturing Origin, then
    // validates its child before Filter checks its condition. Keep that order.
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(std::move(raw_children));
    if (!condition) throw std::invalid_argument("null Filter condition");
    return Prepared(std::move(origin), std::move(children), std::move(condition), options);
}
Filter::Filter(Expression::Ptr condition,Ptr child,AliasProjectionOptions options)
    : Filter(prepare(std::move(condition), std::move(child), options)) {}
Filter::Filter(Prepared &&prepared) noexcept
    : OrderPreservingUnaryNode(std::move(prepared.origin), std::move(prepared.children), prepared.options),
      condition_(std::move(prepared.condition)) {}
std::optional<int64_t> Filter::max_rows() const {
    return condition_->fast_equals(*Literal::false_literal()) ? std::optional<int64_t>(0) : child()->max_rows();
}
std::optional<int64_t> Filter::max_rows_per_partition() const {
    return condition_->fast_equals(*Literal::false_literal()) ? std::optional<int64_t>(0) : child()->max_rows_per_partition();
}
LogicalPlan::Ptr Filter::copy_with_children(Children children) const {
    auto options=alias_projection_options();
    if (children.at(0)!=child()) options.empty_to_null_ordering_compatible=false;
    return std::make_shared<Filter>(condition_,children.at(0),options);
}
LogicalPlan::Ptr Filter::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=1) throw std::invalid_argument("Filter requires one condition");
    return std::make_shared<Filter>(expressions[0],child(),alias_projection_options());
}
ExpressionSet Filter::compute_valid_constraints(const ConstraintOptions &options) const {
    auto predicates=split_conjunctive_predicates(condition_);
    predicates.erase(std::remove_if(predicates.begin(),predicates.end(),[](const Expression::Ptr &e) {
        return SubqueryExpression<LogicalPlan>::has_correlated_subquery(*e);
    }),predicates.end());
    return child()->constraints(options).concat(ExpressionSet(std::move(predicates)).iterator());
}
} // namespace cspark::catalyst
