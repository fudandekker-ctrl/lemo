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
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution {
ExpandExec::Prepared ExpandExec::prepare(PlanningOwnerAccess &access,
        Projections projections, Attributes output, Ptr child) {
    StoredProjections stored_projections;
    StoredOutput stored_output;
    stored_output.reserve(output.size());
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("Expand requires output attributes");
        stored_output.push_back(access.member(attribute));
    }
    stored_projections.reserve(projections.size());
    for (const auto &projection : projections) {
        if (projection.size() != output.size()) throw std::invalid_argument("Expand projection width differs from output");
        std::vector<cppgc::Member<const catalyst::Expression>> stored;
        stored.reserve(projection.size());
        for (auto expression : projection) {
            if (!expression) throw std::invalid_argument("Expand requires projection expressions");
            stored.push_back(access.member(expression));
        }
        stored_projections.push_back(std::move(stored));
    }
    return {{prepare_base(access, std::move(child)), {std::move(stored_projections), std::move(stored_output)}}};
}
ExpandExec::ExpandExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
catalyst::PartitioningPtr ExpandExec::output_partitioning() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<catalyst::UnknownPartitioning>::make(access, 0);
}
catalyst::AttributeSet ExpandExec::references() const {
    std::vector<catalyst::AttributeSet> references;
    for(const auto &projection:projections())for(const auto &expression:projection)references.push_back(expression->references());
    return catalyst::AttributeSet::from_attribute_sets(references);
}
SparkPlan::Expressions ExpandExec::expression_arguments() const {return catalyst::collect_expression_arguments(projections(),output());}
SparkPlan::Ptr ExpandExec::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if(children.size()!=1)throw std::invalid_argument("Expand requires one child");return catalyst::NodeFactory<ExpandExec>::make(access, projections(),output(),children[0]);
}
SparkPlan::Ptr ExpandExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter rewrite(expressions);auto projections=rewrite.rewrite(this->projections());auto output=rewrite.rewrite(this->output());rewrite.require_consumed();
    return catalyst::NodeFactory<ExpandExec>::make(access, projections,output,child());
}
bool ExpandExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ExpandExec &>(plan);
    if (fields_.get<0>().size() != other.fields_.get<0>().size() ||
            fields_.get<1>().size() != other.fields_.get<1>().size())
        return false;
    const auto rows = projections(), other_rows = other.projections();
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].size() != other_rows[i].size()) return false;
        for (size_t j = 0; j < rows[i].size(); ++j)
            if (!rows[i][j]->fast_equals(*other_rows[i][j])) return false;
    }
    const auto attributes = output(), other_attributes = other.output();
    for (size_t i = 0; i < attributes.size(); ++i)
        if (!attributes[i]->fast_equals(*other_attributes[i])) return false;
    return true;
}
size_t ExpandExec::parameter_hash() const {
    size_t hash=output().size();for(const auto &projection:projections())hash=hash*31+projection.size();
    for(const auto &expression:expression_arguments())hash=hash*31+expression->hash_code();return hash;
}
std::string ExpandExec::arg_string(int32_t fields) const {
    const auto rows = projections();
    const auto limit = lemo::catalyst::diagnostic_field_count(fields);
    std::string result;
    for (size_t i = 0; i < std::min(limit, rows.size()); ++i) {
        if (i != 0) result += ", ";
        result += '[';
        for (size_t j = 0; j < std::min(limit, rows[i].size()); ++j) {
            if (j != 0) result += ", ";
            result += rows[i][j]->simple_string(fields);
        }
        result += ']';
    }
    return result;
}
PlanningRDD::Ptr ExpandExec::do_execute() const {
    auto access = catalyst::CurrentAccess::get();
    auto result = rdd_backend()->expand(access.cast<const ExpandExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Expand RDD backend returned null");
    return result;
}
} // namespace lemo::execution
