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
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include <algorithm>
namespace lemo::execution::joins {
FullOuterStageExec::Prepared FullOuterStageExec::prepare(PlanningOwnerAccess &a, FullOuterStage phase,
        Attributes output, Ptr child) {
    if (!child || child->output().empty()) throw std::invalid_argument("Full BNLJ stage requires its typed input");
    for(auto value:output)if(!value)throw std::invalid_argument("null Full BNLJ output");
    const auto input=child->output();
    if (phase==FullOuterStage::NumberBuild) {
        if (output.size()!=input.size()+1 || output.back()->data_type()!=duckdb::LogicalType::BIGINT || output.back()->nullable())
            throw std::invalid_argument("Full BNLJ numbering requires one fresh non-null BIGINT identity (input width " +
                std::to_string(input.size()) + ", output width " + std::to_string(output.size()) +
                (output.empty() ? ")" : ", last field " + output.back()->data_type().ToString() +
                    (output.back()->nullable() ? " nullable)" : " non-null)")));
        for(size_t i=0;i<input.size();++i) {
            if(!input[i]->fast_equals(*output[i]) || input[i]->expr_id()==output.back()->expr_id())
                throw std::invalid_argument("Full BNLJ numbering changed its input occurrences (slot " +
                    std::to_string(i) + ", input #" + std::to_string(input[i]->expr_id().id) +
                    ", output #" + std::to_string(output[i]->expr_id().id) + ", row ID #" +
                    std::to_string(output.back()->expr_id().id) + ", child " + child->node_name() + ")");
        }
    } else if (phase==FullOuterStage::MatchedBuildIds) {
        if(input.size()!=1 || output.size()!=1 || input[0]->data_type()!=duckdb::LogicalType::BIGINT ||
            !output[0]->fast_equals(*input[0]->with_nullability(false)))
            throw std::invalid_argument("Full BNLJ match set requires its single BIGINT identity column");
    } else throw std::invalid_argument("unknown Full BNLJ stage");
    Output stored;for(auto value:output){if(!value)throw std::invalid_argument("null Full BNLJ output");stored.push_back(a.member(value));}
    return {{prepare_base(a,std::move(child)),{phase,std::move(stored)}}};
}
FullOuterStageExec::FullOuterStageExec(PlanningOwnerAccess &a,GCArgs &&args) noexcept
    : UnaryExecNode(a,std::move(args.base)),fields_(std::move(args.fields)) {}
catalyst::PartitioningPtr FullOuterStageExec::output_partitioning() const {return catalyst::SinglePartition::instance();}
std::vector<PlanningBorrow<const catalyst::Distribution>> FullOuterStageExec::required_child_distribution() const {
    auto a=catalyst::CurrentAccess::get();return {catalyst::NodeFactory<catalyst::AllTuples>::make(a)};
}
SparkPlan::Expressions FullOuterStageExec::expression_arguments() const {auto values=output();return Expressions(values.begin(),values.end());}
SparkPlan::Ptr FullOuterStageExec::copy_with_children(Children children) const {
    if(children.size()!=1)throw std::invalid_argument("Full BNLJ stage requires one child");
    auto a=catalyst::CurrentAccess::get();return catalyst::NodeFactory<FullOuterStageExec>::make(a,phase(),output(),children[0]);
}
SparkPlan::Ptr FullOuterStageExec::copy_with_expressions(Expressions expressions) const {
    auto a=catalyst::CurrentAccess::get();catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto result=rewrite.rewrite(output());rewrite.require_consumed();return catalyst::NodeFactory<FullOuterStageExec>::make(a,phase(),result,child());
}
SparkPlan::Ptr FullOuterStageExec::do_canonicalize() const {
    auto access = catalyst::CurrentAccess::get();
    const auto canonical_child = child()->canonicalized();
    auto fields = canonical_child->output();
    if (phase() == FullOuterStage::NumberBuild) {
        // Keep passthrough occurrences tied to the canonical child, and
        // reserve a distinct slot for the ID defined by this node.
        int64_t id = 0;
        while (std::any_of(fields.begin(), fields.end(), [&](const auto &field) {
            return field->expr_id() == catalyst::ExprId(id);
        })) ++id;
        fields.push_back(access.cast<const catalyst::Attribute>(
            output().back()->with_expr_id(catalyst::ExprId(id))->canonicalized())->with_nullability(false));
    } else {
        fields.front() = fields.front()->with_nullability(false);
    }
    return catalyst::NodeFactory<FullOuterStageExec>::make(access, phase(), std::move(fields), canonical_child);
}
bool FullOuterStageExec::same_parameters(const SparkPlan &p) const {
    const auto &other=static_cast<const FullOuterStageExec &>(p);if(phase()!=other.phase() || output().size()!=other.output().size())return false;
    const auto left=output(),right=other.output();for(size_t i=0;i<left.size();++i)if(!left[i]->fast_equals(*right[i]))return false;return true;
}
size_t FullOuterStageExec::parameter_hash() const {size_t hash=unsigned(phase());for(auto a:output())hash=hash*31+a->hash_code();return hash;}
PlanningRDD::Ptr FullOuterStageExec::do_execute() const {
    auto a=catalyst::CurrentAccess::get();auto result=rdd_backend()->full_outer_stage(a.cast<const FullOuterStageExec>(self()),child()->execute());
    if(!result)throw std::logic_error("Full BNLJ stage returned no native RDD");return result;
}
}
