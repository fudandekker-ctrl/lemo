#include "cspark/execution/spark_plan_rdd_backend.hpp"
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
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <unordered_map>
namespace cspark::execution {
std::shared_ptr<const ProjectExec> ProjectExec::with_project_list_and_child(NamedList projects, Ptr child) const {
    auto result = std::make_shared<ProjectExec>(std::move(projects), std::move(child), alias_projection_options());
    result->copy_tags_from(*this);
    return result;
}
namespace c=catalyst;
ProjectExec::ProjectExec(NamedList projects,Ptr child,c::AliasProjectionOptions options)
    : Base(options,std::move(child)),projects_(std::move(projects)) {
    for (const auto &project:projects_) if (!project) throw std::invalid_argument("Project requires named expressions");
}
SparkPlan::Attributes ProjectExec::output() const { Attributes result; for(const auto &project:projects_)result.push_back(project->to_attribute());return result; }
c::AttributeSet ProjectExec::used_inputs() const {
    std::unordered_map<c::ExprId,size_t,c::ExprIdHash> counts;
    for (const auto &project:projects_) project->foreach([&](const c::Expression::Ptr &expression){
        if (const auto *attribute=dynamic_cast<const c::Attribute *>(expression.get())) ++counts[attribute->expr_id()];
    });
    return references().filter([&](const c::AttributePtr &attribute){return counts[attribute->expr_id()]>1;});
}
std::string ProjectExec::arg_string(size_t fields) const {
    std::string result;for(size_t i=0;i<std::min(fields,projects_.size());++i){if(i)result+=", ";result+=projects_[i]->simple_string(fields);}return result;
}
SparkPlan::Ptr ProjectExec::copy_with_children(Children children) const {
    if(children.size()!=1)throw std::invalid_argument("Project requires one child");
    return std::make_shared<ProjectExec>(projects_,children[0],alias_projection_options());
}
SparkPlan::Ptr ProjectExec::copy_with_expressions(Expressions expressions) const {
    NamedList projects;for(const auto &expression:expressions){auto named=std::dynamic_pointer_cast<const c::NamedExpression>(expression);if(!named)throw std::invalid_argument("Project requires named expressions");projects.push_back(named);}
    return std::make_shared<ProjectExec>(projects,child(),alias_projection_options());
}
bool ProjectExec::same_parameters(const SparkPlan &plan) const {
    const auto &other=static_cast<const ProjectExec &>(plan);
    if(alias_projection_options().candidate_limit!=other.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible!=other.alias_projection_options().empty_to_null_ordering_compatible || projects_.size()!=other.projects_.size())return false;
    for(size_t i=0;i<projects_.size();++i)if(!projects_[i]->fast_equals(*other.projects_[i]))return false;return true;
}
size_t ProjectExec::parameter_hash() const {
    size_t hash=alias_projection_options().candidate_limit;hash=hash*31+alias_projection_options().empty_to_null_ordering_compatible;
    for(const auto &project:projects_)hash=hash*31+project->hash_code();return hash;
}
FilterExec::FilterExec(c::Expression::Ptr condition,Ptr child):UnaryExecNode(std::move(child)),condition_(std::move(condition)) {
    if(!condition_)throw std::invalid_argument("Filter requires a condition");
}
SparkPlan::Attributes FilterExec::output() const {
    std::vector<c::ExprId> non_null;
    for(const auto &predicate:c::PredicateHelper::split_conjunctive_predicates(condition_)) {
        const auto *check=dynamic_cast<const c::IsNotNull *>(predicate.get());
        if(!check || !c::PredicateHelper::is_null_intolerant(check->child()) || !check->child()->references().subset_of(child()->output_set()))continue;
        const auto references=check->child()->references();
        for(const auto &attribute:references.iterator())non_null.push_back(attribute->expr_id());
    }
    auto result=child()->output();
    for(auto &attribute:result)if(attribute->nullable() && std::find(non_null.begin(),non_null.end(),attribute->expr_id())!=non_null.end())attribute=attribute->with_nullability(false);
    return result;
}
SparkPlan::Ptr FilterExec::copy_with_children(Children children) const {
    if(children.size()!=1)throw std::invalid_argument("Filter requires one child");return std::make_shared<FilterExec>(condition_,children[0]);
}
SparkPlan::Ptr FilterExec::copy_with_expressions(Expressions expressions) const {
    if(expressions.size()!=1)throw std::invalid_argument("Filter requires one condition");return std::make_shared<FilterExec>(expressions[0],child());
}
bool FilterExec::same_parameters(const SparkPlan &plan) const { return condition_->fast_equals(*static_cast<const FilterExec &>(plan).condition_); }
SparkPlan::BatchRDDPtr ProjectExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->project(std::dynamic_pointer_cast<const ProjectExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Project RDD backend returned null");
    return result;
}
SparkPlan::BatchRDDPtr FilterExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->filter(std::dynamic_pointer_cast<const FilterExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Filter RDD backend returned null");
    return result;
}
UnionExec::UnionExec(Children children) : children_(std::move(children)) {
    for (const auto &child : children_) if (!child) throw std::invalid_argument("Union requires nonnull children");
}
SparkPlan::Attributes UnionExec::output() const {
    std::vector<Attributes> outputs;
    for (const auto &child : children_) outputs.push_back(child->output());
    // Reuse the established native type/recursive nullability adaptation of
    // source unionLikeMerge; this never performs casts or chooses execution.
    return catalyst::Union::merge_child_outputs(outputs);
}
bool UnionExec::supports_columnar() const {
    return std::all_of(children_.begin(), children_.end(), [](const Ptr &child) { return child->supports_columnar(); });
}
bool UnionExec::supports_row_based() const {
    return std::all_of(children_.begin(), children_.end(), [](const Ptr &child) { return child->supports_row_based(); });
}
std::string UnionExec::code_arguments() const {
    std::string text = "[";
    for (size_t i = 0; i < children_.size(); ++i) { if (i) text += ','; text += children_[i]->as_code(); }
    return text + ']';
}
SparkPlan::Ptr UnionExec::copy_with_children(Children children) const { return std::make_shared<UnionExec>(std::move(children)); }
SparkPlan::Ptr UnionExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Union has no ordinary expression fields");
    return std::make_shared<UnionExec>(children_);
}
SparkPlan::BatchRDDPtr UnionExec::do_execute() const {
    auto backend=rdd_backend();
    std::vector<BatchRDDPtr> parents;
    for(const auto &child:children_)parents.push_back(child->execute());
    auto result=backend->union_all(std::dynamic_pointer_cast<const UnionExec>(self()),std::move(parents));
    if(!result)throw std::logic_error("Union RDD backend returned null");
    return result;
}
SparkPlan::BatchRDDPtr UnionExec::do_execute_columnar() const {
    auto backend=rdd_backend();
    std::vector<BatchRDDPtr> parents;
    for(const auto &child:children_)parents.push_back(child->execute_columnar());
    auto result=backend->union_all(std::dynamic_pointer_cast<const UnionExec>(self()),std::move(parents));
    if(!result)throw std::logic_error("Union RDD backend returned null");
    return result;
}
catalyst::PartitioningPtr CoalesceExec::output_partitioning() const {
    if (count_ == 1) return catalyst::SinglePartition::instance();
    return std::make_shared<catalyst::UnknownPartitioning>(count_);
}
SparkPlan::Ptr CoalesceExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Coalesce requires one child");
    return std::make_shared<CoalesceExec>(count_, children[0]);
}
SparkPlan::Ptr CoalesceExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("Coalesce has no ordinary expression fields");
    return std::make_shared<CoalesceExec>(count_, child());
}
SparkPlan::BatchRDDPtr CoalesceExec::do_execute() const {
    auto backend=rdd_backend();
    auto result=backend->coalesce(std::dynamic_pointer_cast<const CoalesceExec>(self()),child()->execute());
    if(!result)throw std::logic_error("Coalesce RDD backend returned null");
    return result;
}
} // namespace cspark::execution
