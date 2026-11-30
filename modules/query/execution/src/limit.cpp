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
#include "lemo/execution/limit.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include <algorithm>
namespace lemo::execution {
SparkPlan::Ptr BaseLimitExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Limit has no expression fields");
    return copy_with_children({child()});
}
bool BaseLimitExec::same_parameters(const SparkPlan &other) const {
    return limit() == static_cast<const BaseLimitExec &>(other).limit();
}
PlanningRDD::Ptr BaseLimitExec::do_execute() const {
    auto access = catalyst::CurrentAccess::get();
    auto result = rdd_backend()->limit(access.cast<const BaseLimitExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Limit RDD backend returned null");
    return result;
}
SparkPlan::Ptr LocalLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("LocalLimit requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<LocalLimitExec>::make(access, limit(), children[0]);
}
GlobalLimitExec::Prepared GlobalLimitExec::prepare(PlanningOwnerAccess &access, int32_t limit, Ptr child, int32_t offset) {
    if (offset < 0 || !(limit >= 0 || (limit == -1 && offset > 0)))
        throw std::invalid_argument("GlobalLimit requires a nonnegative upper bound or offset-only -1");
    return {{prepare_limit(access, limit, std::move(child)), {offset}}};
}
GlobalLimitExec::GlobalLimitExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : BaseLimitExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
std::vector<PlanningBorrow<const catalyst::Distribution>> GlobalLimitExec::required_child_distribution() const {
    auto access = catalyst::CurrentAccess::get();
    return {catalyst::NodeFactory<catalyst::AllTuples>::make(access)};
}
std::string GlobalLimitExec::arg_string(int32_t) const { return std::to_string(limit()) + ", " + std::to_string(offset()); }
std::string GlobalLimitExec::code_arguments() const {
    return std::to_string(limit()) + "," + child()->as_code() + "," + std::to_string(offset());
}
SparkPlan::JsonFields GlobalLimitExec::json_fields() const {
    return {{"limit", std::to_string(limit())}, {"offset", std::to_string(offset())}};
}
SparkPlan::Ptr GlobalLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("GlobalLimit requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<GlobalLimitExec>::make(access, limit(), children[0], offset());
}
bool GlobalLimitExec::same_parameters(const SparkPlan &other) const {
    return BaseLimitExec::same_parameters(other) && offset() == static_cast<const GlobalLimitExec &>(other).offset();
}
size_t GlobalLimitExec::parameter_hash() const {
    return BaseLimitExec::parameter_hash() * size_t(31) + std::hash<int32_t>{}(offset());
}
CollectLimitExec::Prepared CollectLimitExec::prepare(PlanningOwnerAccess &access, int32_t limit, Ptr child, int32_t offset) {
    if (offset < 0 || !(limit >= 0 || (limit == -1 && offset > 0)))
        throw std::invalid_argument("CollectLimit requires a nonnegative upper bound or offset-only -1");
    return {{prepare_base(access, std::move(child)), {limit, offset}}};
}
CollectLimitExec::CollectLimitExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LimitExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
std::string CollectLimitExec::code_arguments() const {
    return std::to_string(limit()) + "," + child()->as_code() + "," + std::to_string(offset());
}
SparkPlan::JsonFields CollectLimitExec::json_fields() const {
    return {{"limit", std::to_string(limit())}, {"offset", std::to_string(offset())}};
}
SparkPlan::Ptr CollectLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("CollectLimit requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CollectLimitExec>::make(access, limit(), children[0], offset());
}
SparkPlan::Ptr CollectLimitExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("CollectLimit has no expression fields");
    return copy_with_children({child()});
}
bool CollectLimitExec::same_parameters(const SparkPlan &other) const {
    const auto &that = static_cast<const CollectLimitExec &>(other);
    return limit() == that.limit() && offset() == that.offset();
}
size_t CollectLimitExec::parameter_hash() const {
    return std::hash<int32_t>{}(limit()) * size_t(31) + std::hash<int32_t>{}(offset());
}
PlanningRDD::Ptr CollectLimitExec::do_execute() const {
    auto access = catalyst::CurrentAccess::get();
    auto result = rdd_backend()->collect_limit(access.cast<const CollectLimitExec>(self()), child()->execute());
    if (!result) throw std::logic_error("CollectLimit RDD backend returned null");
    return result;
}
CollectTailExec::Prepared CollectTailExec::prepare(PlanningOwnerAccess &access, int32_t limit, Ptr child) {
    if (limit < 0) throw std::invalid_argument("CollectTail requires a nonnegative limit");
    return {{prepare_base(access, std::move(child)), {limit}}};
}
CollectTailExec::CollectTailExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LimitExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
SparkPlan::Ptr CollectTailExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("CollectTail requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CollectTailExec>::make(access, limit(), children[0]);
}
SparkPlan::Ptr CollectTailExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("CollectTail has no expression fields");
    return copy_with_children({child()});
}
bool CollectTailExec::same_parameters(const SparkPlan &other) const {
    return limit() == static_cast<const CollectTailExec &>(other).limit();
}
PlanningRDD::Ptr CollectTailExec::do_execute() const {
    auto access = catalyst::CurrentAccess::get();
    auto result = rdd_backend()->collect_tail(access.cast<const CollectTailExec>(self()), child()->execute());
    if (!result) throw std::logic_error("CollectTail RDD backend returned null");
    return result;
}
PlanningBorrow<const TakeOrderedAndProjectExec> TakeOrderedAndProjectExec::with_sort_order_and_child(
        catalyst::SortOrder::Ordering order, Ptr input) const {
    auto access = catalyst::CurrentAccess::get();
    auto result = catalyst::NodeFactory<TakeOrderedAndProjectExec>::make(access, limit(), std::move(order),
        project_list(), std::move(input), offset(), alias_projection_options());
    result->copy_tags_from(*this);
    return result;
}
TakeOrderedAndProjectExec::Prepared TakeOrderedAndProjectExec::prepare(PlanningOwnerAccess &access,
        int32_t limit, catalyst::SortOrder::Ordering order, NamedList projects, Ptr child,
        int32_t offset, catalyst::AliasProjectionOptions options) {
    if (limit < 0 || offset < 0)
        throw std::invalid_argument("TakeOrdered requires nonnegative bounds");
    StoredOrder stored_order;
    StoredProjects stored_projects;
    stored_order.reserve(order.size());
    stored_projects.reserve(projects.size());
    for (const auto &key : order) {
        if (!key) throw std::invalid_argument("TakeOrdered requires SortOrder keys");
        stored_order.push_back(access.member(key));
    }
    for (const auto &project : projects) {
        if (!project) throw std::invalid_argument("TakeOrdered requires NamedExpression outputs");
        stored_projects.push_back(access.member(project));
    }
    return {{prepare_base(access, options, child),
        {limit, offset, std::move(stored_order), std::move(stored_projects)}}};
}
TakeOrderedAndProjectExec::TakeOrderedAndProjectExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : OrderPreservingUnaryExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
SparkPlan::Attributes TakeOrderedAndProjectExec::output() const {
    Attributes result; for (const auto &project : project_list()) result.push_back(project->to_attribute()); return result;
}
SparkPlan::Expressions TakeOrderedAndProjectExec::expression_arguments() const {
    auto order = sort_order(); auto projects = project_list();
    Expressions result(order.begin(), order.end()); result.insert(result.end(), projects.begin(), projects.end()); return result;
}
SparkPlan::Ptr TakeOrderedAndProjectExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("TakeOrdered requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<TakeOrderedAndProjectExec>::make(access, limit(), sort_order(), project_list(), children[0], offset(), alias_projection_options());
}
SparkPlan::Ptr TakeOrderedAndProjectExec::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != sort_order().size() + project_list().size()) throw std::invalid_argument("TakeOrdered expression field arity changed");
    catalyst::SortOrder::Ordering order; NamedList projects;
    for (size_t i = 0; i < expressions.size(); ++i) {
        if (i < sort_order().size()) {
            auto key = catalyst::CurrentAccess::get().cast<const catalyst::SortOrder>(expressions[i]);
            if (!key) throw std::invalid_argument("TakeOrdered requires SortOrder fields");
            order.push_back(std::move(key));
        } else {
            auto project = catalyst::CurrentAccess::get().cast<const catalyst::NamedExpression>(expressions[i]);
            if (!project) throw std::invalid_argument("TakeOrdered requires NamedExpression fields");
            projects.push_back(std::move(project));
        }
    }
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<TakeOrderedAndProjectExec>::make(access, limit(), std::move(order), std::move(projects), child(), offset(), alias_projection_options());
}
bool TakeOrderedAndProjectExec::same_parameters(const SparkPlan &other) const {
    const auto &that = static_cast<const TakeOrderedAndProjectExec &>(other);
    if (limit() != that.limit() || offset() != that.offset() || sort_order().size() != that.sort_order().size() || project_list().size() != that.project_list().size() ||
        alias_projection_options().candidate_limit != that.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible != that.alias_projection_options().empty_to_null_ordering_compatible) return false;
    for (size_t i = 0; i < sort_order().size(); ++i) if (!sort_order()[i]->fast_equals(*that.sort_order()[i])) return false;
    for (size_t i = 0; i < project_list().size(); ++i) if (!project_list()[i]->fast_equals(*that.project_list()[i])) return false;
    return true;
}
size_t TakeOrderedAndProjectExec::parameter_hash() const {
    size_t result = std::hash<int32_t>{}(limit()) * size_t(31) + std::hash<int32_t>{}(offset());
    result = result * 31 + alias_projection_options().candidate_limit;
    result = result * 31 + alias_projection_options().empty_to_null_ordering_compatible;
    for (const auto &key : sort_order()) result = result * 31 + key->hash_code();
    for (const auto &project : project_list()) result = result * 31 + project->hash_code();
    return result;
}
std::string TakeOrderedAndProjectExec::arg_string(int32_t fields) const {
    std::string result = "limit=" + std::to_string(limit()) + ", offset=" + std::to_string(offset()) + ", orderBy=[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), sort_order().size()); ++i) { if (i) result += ','; result += sort_order()[i]->simple_string(fields); }
    return result + "], " + format_field("Output", output());
}
std::string TakeOrderedAndProjectExec::code_arguments() const {
    std::string result = std::to_string(limit()) + ",[";
    for (size_t i = 0; i < sort_order().size(); ++i) { if (i) result += ','; result += sort_order()[i]->as_code(); }
    result += "],[";
    for (size_t i = 0; i < project_list().size(); ++i) { if (i) result += ','; result += project_list()[i]->as_code(); }
    return result + "]," + child()->as_code() + ',' + std::to_string(offset());
}
SparkPlan::JsonFields TakeOrderedAndProjectExec::json_fields() const {
    std::string order = "[", projects = "[";
    for (size_t i = 0; i < sort_order().size(); ++i) { if (i) order += ','; order += sort_order()[i]->to_json(); }
    for (size_t i = 0; i < project_list().size(); ++i) { if (i) projects += ','; projects += project_list()[i]->to_json(); }
    return {{"limit", std::to_string(limit())}, {"offset", std::to_string(offset())}, {"sortOrder", order + ']'}, {"projectList", projects + ']'}};
}
PlanningRDD::Ptr TakeOrderedAndProjectExec::do_execute() const {
    auto result=rdd_backend()->take_ordered(catalyst::CurrentAccess::get().cast<const TakeOrderedAndProjectExec>(self()),child()->execute());
    if(!result)throw std::logic_error("TakeOrdered RDD backend returned null");
    return result;
}
} // namespace lemo::execution
