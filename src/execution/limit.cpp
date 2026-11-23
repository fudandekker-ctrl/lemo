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
#include "cspark/execution/limit.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
#include <algorithm>
#include <algorithm>
namespace cspark::execution {
SparkPlan::Ptr BaseLimitExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Limit has no expression fields");
    return copy_with_children({child()});
}
bool BaseLimitExec::same_parameters(const SparkPlan &other) const {
    return limit() == static_cast<const BaseLimitExec &>(other).limit();
}
SparkPlan::BatchRDDPtr BaseLimitExec::do_execute() const {
    auto backend=rdd_backend();
    auto result=backend->limit(std::dynamic_pointer_cast<const BaseLimitExec>(self()),child()->execute());
    if(!result)throw std::logic_error("Limit RDD backend returned null");
    return result;
}
SparkPlan::Ptr LocalLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("LocalLimit requires one child");
    return std::make_shared<LocalLimitExec>(limit(), children[0]);
}
GlobalLimitExec::GlobalLimitExec(int32_t limit, Ptr child, int32_t offset)
    : BaseLimitExec(limit, std::move(child)), offset_(offset) {
    if (!(limit >= 0 || (limit == -1 && offset > 0)))
        throw std::invalid_argument("GlobalLimit requires a nonnegative upper bound or offset-only -1");
}
std::vector<std::shared_ptr<const catalyst::Distribution>> GlobalLimitExec::required_child_distribution() const {
    return {std::make_shared<catalyst::AllTuples>()};
}
std::string GlobalLimitExec::arg_string(size_t) const { return std::to_string(limit()) + ", " + std::to_string(offset_); }
std::string GlobalLimitExec::code_arguments() const {
    return std::to_string(limit()) + "," + child()->as_code() + "," + std::to_string(offset_);
}
SparkPlan::JsonFields GlobalLimitExec::json_fields() const {
    return {{"limit", std::to_string(limit())}, {"offset", std::to_string(offset_)}};
}
SparkPlan::Ptr GlobalLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("GlobalLimit requires one child");
    return std::make_shared<GlobalLimitExec>(limit(), children[0], offset_);
}
bool GlobalLimitExec::same_parameters(const SparkPlan &other) const {
    return BaseLimitExec::same_parameters(other) && offset_ == static_cast<const GlobalLimitExec &>(other).offset_;
}
size_t GlobalLimitExec::parameter_hash() const { return BaseLimitExec::parameter_hash() * size_t(31) + std::hash<int32_t>{}(offset_); }
CollectLimitExec::CollectLimitExec(int32_t limit, Ptr child, int32_t offset)
    : LimitExec(std::move(child)), limit_(limit), offset_(offset) {
    if (!(limit >= 0 || (limit == -1 && offset > 0)))
        throw std::invalid_argument("CollectLimit requires a nonnegative upper bound or offset-only -1");
}
std::string CollectLimitExec::code_arguments() const {
    return std::to_string(limit_) + "," + child()->as_code() + "," + std::to_string(offset_);
}
SparkPlan::JsonFields CollectLimitExec::json_fields() const {
    return {{"limit", std::to_string(limit_)}, {"offset", std::to_string(offset_)}};
}
SparkPlan::Ptr CollectLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("CollectLimit requires one child");
    return std::make_shared<CollectLimitExec>(limit_, children[0], offset_);
}
SparkPlan::Ptr CollectLimitExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("CollectLimit has no expression fields");
    return copy_with_children({child()});
}
bool CollectLimitExec::same_parameters(const SparkPlan &other) const {
    const auto &that = static_cast<const CollectLimitExec &>(other);
    return limit_ == that.limit_ && offset_ == that.offset_;
}
size_t CollectLimitExec::parameter_hash() const { return std::hash<int32_t>{}(limit_) * size_t(31) + std::hash<int32_t>{}(offset_); }
SparkPlan::BatchRDDPtr CollectLimitExec::do_execute() const {
    auto result=rdd_backend()->collect_limit(std::dynamic_pointer_cast<const CollectLimitExec>(self()),child()->execute());
    if(!result)throw std::logic_error("CollectLimit RDD backend returned null");
    return result;
}
CollectTailExec::CollectTailExec(int32_t limit, Ptr child) : LimitExec(std::move(child)), limit_(limit) {
    if (limit < 0) throw std::invalid_argument("CollectTail requires a nonnegative limit");
}
SparkPlan::Ptr CollectTailExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("CollectTail requires one child");
    return std::make_shared<CollectTailExec>(limit_, children[0]);
}
SparkPlan::Ptr CollectTailExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("CollectTail has no expression fields");
    return copy_with_children({child()});
}
bool CollectTailExec::same_parameters(const SparkPlan &other) const {
    return limit_ == static_cast<const CollectTailExec &>(other).limit_;
}
SparkPlan::BatchRDDPtr CollectTailExec::do_execute() const {
    throw std::logic_error("CollectTail requires distributed native collection and Task lowering");
}
TakeOrderedAndProjectExec::TakeOrderedAndProjectExec(int32_t limit, catalyst::SortOrder::Ordering order,
    NamedList projects, Ptr child, int32_t offset, catalyst::AliasProjectionOptions options)
    : OrderPreservingUnaryExecNode(options, std::move(child)), limit_(limit), offset_(offset),
      order_(std::move(order)), projects_(std::move(projects)) {
    for (const auto &key : order_) if (!key) throw std::invalid_argument("TakeOrdered requires SortOrder keys");
    for (const auto &project : projects_) if (!project) throw std::invalid_argument("TakeOrdered requires NamedExpression outputs");
}
SparkPlan::Attributes TakeOrderedAndProjectExec::output() const {
    Attributes result; for (const auto &project : projects_) result.push_back(project->to_attribute()); return result;
}
SparkPlan::Expressions TakeOrderedAndProjectExec::expression_arguments() const {
    Expressions result(order_.begin(), order_.end()); result.insert(result.end(), projects_.begin(), projects_.end()); return result;
}
SparkPlan::Ptr TakeOrderedAndProjectExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("TakeOrdered requires one child");
    return std::make_shared<TakeOrderedAndProjectExec>(limit_, order_, projects_, children[0], offset_, alias_projection_options());
}
SparkPlan::Ptr TakeOrderedAndProjectExec::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != order_.size() + projects_.size()) throw std::invalid_argument("TakeOrdered expression field arity changed");
    catalyst::SortOrder::Ordering order; NamedList projects;
    for (size_t i = 0; i < expressions.size(); ++i) {
        if (i < order_.size()) {
            auto key = std::dynamic_pointer_cast<const catalyst::SortOrder>(expressions[i]);
            if (!key) throw std::invalid_argument("TakeOrdered requires SortOrder fields");
            order.push_back(std::move(key));
        } else {
            auto project = std::dynamic_pointer_cast<const catalyst::NamedExpression>(expressions[i]);
            if (!project) throw std::invalid_argument("TakeOrdered requires NamedExpression fields");
            projects.push_back(std::move(project));
        }
    }
    return std::make_shared<TakeOrderedAndProjectExec>(limit_, std::move(order), std::move(projects), child(), offset_, alias_projection_options());
}
bool TakeOrderedAndProjectExec::same_parameters(const SparkPlan &other) const {
    const auto &that = static_cast<const TakeOrderedAndProjectExec &>(other);
    if (limit_ != that.limit_ || offset_ != that.offset_ || order_.size() != that.order_.size() || projects_.size() != that.projects_.size() ||
        alias_projection_options().candidate_limit != that.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible != that.alias_projection_options().empty_to_null_ordering_compatible) return false;
    for (size_t i = 0; i < order_.size(); ++i) if (!order_[i]->fast_equals(*that.order_[i])) return false;
    for (size_t i = 0; i < projects_.size(); ++i) if (!projects_[i]->fast_equals(*that.projects_[i])) return false;
    return true;
}
size_t TakeOrderedAndProjectExec::parameter_hash() const {
    size_t result = std::hash<int32_t>{}(limit_) * size_t(31) + std::hash<int32_t>{}(offset_);
    result = result * 31 + alias_projection_options().candidate_limit;
    result = result * 31 + alias_projection_options().empty_to_null_ordering_compatible;
    for (const auto &key : order_) result = result * 31 + key->hash_code();
    for (const auto &project : projects_) result = result * 31 + project->hash_code();
    return result;
}
std::string TakeOrderedAndProjectExec::arg_string(size_t fields) const {
    std::string result = "limit=" + std::to_string(limit_) + ", offset=" + std::to_string(offset_) + ", orderBy=[";
    for (size_t i = 0; i < std::min(fields, order_.size()); ++i) { if (i) result += ','; result += order_[i]->simple_string(fields); }
    return result + "], " + format_field("Output", output());
}
std::string TakeOrderedAndProjectExec::code_arguments() const {
    std::string result = std::to_string(limit_) + ",[";
    for (size_t i = 0; i < order_.size(); ++i) { if (i) result += ','; result += order_[i]->as_code(); }
    result += "],[";
    for (size_t i = 0; i < projects_.size(); ++i) { if (i) result += ','; result += projects_[i]->as_code(); }
    return result + "]," + child()->as_code() + ',' + std::to_string(offset_);
}
SparkPlan::JsonFields TakeOrderedAndProjectExec::json_fields() const {
    std::string order = "[", projects = "[";
    for (size_t i = 0; i < order_.size(); ++i) { if (i) order += ','; order += order_[i]->to_json(); }
    for (size_t i = 0; i < projects_.size(); ++i) { if (i) projects += ','; projects += projects_[i]->to_json(); }
    return {{"limit", std::to_string(limit_)}, {"offset", std::to_string(offset_)}, {"sortOrder", order + ']'}, {"projectList", projects + ']'}};
}
SparkPlan::BatchRDDPtr TakeOrderedAndProjectExec::do_execute() const {
    auto result=rdd_backend()->take_ordered(std::dynamic_pointer_cast<const TakeOrderedAndProjectExec>(self()),child()->execute());
    if(!result)throw std::logic_error("TakeOrdered RDD backend returned null");
    return result;
}
} // namespace cspark::execution
