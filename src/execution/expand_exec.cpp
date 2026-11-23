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
#include "cspark/execution/expand_exec.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
namespace cspark::execution {
ExpandExec::ExpandExec(Projections projections,Attributes output,Ptr child)
    : UnaryExecNode(std::move(child)),projections_(std::move(projections)),output_(std::move(output)) {
    for(const auto &attribute:output_)if(!attribute)throw std::invalid_argument("Expand requires output attributes");
    for(const auto &projection:projections_){
        if(projection.size()!=output_.size())throw std::invalid_argument("Expand projection width differs from output");
        for(const auto &expression:projection)if(!expression)throw std::invalid_argument("Expand requires projection expressions");
    }
}
catalyst::AttributeSet ExpandExec::references() const {
    std::vector<catalyst::AttributeSet> references;
    for(const auto &projection:projections_)for(const auto &expression:projection)references.push_back(expression->references());
    return catalyst::AttributeSet::from_attribute_sets(references);
}
SparkPlan::Expressions ExpandExec::expression_arguments() const {return catalyst::collect_expression_arguments(projections_,output_);}
SparkPlan::Ptr ExpandExec::copy_with_children(Children children) const {
    if(children.size()!=1)throw std::invalid_argument("Expand requires one child");return std::make_shared<ExpandExec>(projections_,output_,children[0]);
}
SparkPlan::Ptr ExpandExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);auto projections=rewrite.rewrite(projections_);auto output=rewrite.rewrite(output_);rewrite.require_consumed();
    return std::make_shared<ExpandExec>(projections,output,child());
}
bool ExpandExec::same_parameters(const SparkPlan &plan) const {
    const auto &other=static_cast<const ExpandExec &>(plan);if(projections_.size()!=other.projections_.size() || output_.size()!=other.output_.size())return false;
    for(size_t i=0;i<projections_.size();++i)if(projections_[i].size()!=other.projections_[i].size())return false;
    const auto left=expression_arguments(),right=other.expression_arguments();
    for(size_t i=0;i<left.size();++i)if(!left[i]->fast_equals(*right[i]))return false;return true;
}
size_t ExpandExec::parameter_hash() const {
    size_t hash=output_.size();for(const auto &projection:projections_)hash=hash*31+projection.size();
    for(const auto &expression:expression_arguments())hash=hash*31+expression->hash_code();return hash;
}
std::string ExpandExec::arg_string(size_t fields) const {
    std::string result;for(size_t i=0;i<std::min(fields,projections_.size());++i){if(i)result+=", ";result+='[';
        for(size_t j=0;j<std::min(fields,projections_[i].size());++j){if(j)result+=", ";result+=projections_[i][j]->simple_string(fields);}result+=']';}return result;
}
SparkPlan::BatchRDDPtr ExpandExec::do_execute() const {throw std::logic_error("Expand requires the complete DuckDB Task backend");}
} // namespace cspark::execution
