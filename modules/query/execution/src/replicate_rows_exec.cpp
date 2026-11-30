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
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::execution {
ReplicateRowsExec::Prepared ReplicateRowsExec::prepare(PlanningOwnerAccess &access,
        Expressions arguments, Attributes output, Ptr child) {
    StoredProjections stored_projections;
    StoredOutput stored_output;
    stored_output.reserve(output.size());
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("ReplicateRows requires output attributes");
        stored_output.push_back(access.member(attribute));
    }
    if (arguments.size() != output.size() + 1 || output.empty() || !arguments[0])
        throw std::invalid_argument("ReplicateRows requires one multiplier and a nonempty payload");
    const auto type = arguments[0]->data_type().id();
    if (type != duckdb::LogicalTypeId::BIGINT && type != duckdb::LogicalTypeId::HUGEINT)
        throw std::invalid_argument("ReplicateRows requires a native integral count");
    std::vector<cppgc::Member<const catalyst::Expression>> stored;
    for (auto expression : arguments) {
        if (!expression || !access.cast<const catalyst::AttributeReference>(expression))
            throw std::invalid_argument("Set ReplicateRows requires bound input attributes");
        stored.push_back(access.member(expression));
    }
    for (size_t i = 0; i < output.size(); ++i)
        if (!arguments[i + 1]->data_type().EqualsIncludingCollation(output[i]->data_type()) ||
            !catalyst::same_type_annotations(arguments[i + 1]->type_annotations(), output[i]->type_annotations()) ||
            (!output[i]->nullable() && arguments[i + 1]->nullable()))
            throw std::invalid_argument("ReplicateRows payload type/nullability differs");
    stored_projections.push_back(std::move(stored));
    return {{prepare_base(access, std::move(child)), {std::move(stored_projections), std::move(stored_output)}}};
}
ReplicateRowsExec::ReplicateRowsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
catalyst::PartitioningPtr ReplicateRowsExec::output_partitioning() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<catalyst::UnknownPartitioning>::make(access, 0);
}
catalyst::AttributeSet ReplicateRowsExec::references() const {
    std::vector<catalyst::AttributeSet> references;
    for(const auto &projection:projections())for(const auto &expression:projection)references.push_back(expression->references());
    return catalyst::AttributeSet::from_attribute_sets(references);
}
SparkPlan::Expressions ReplicateRowsExec::expression_arguments() const {return catalyst::collect_expression_arguments(projections(),output());}
SparkPlan::Ptr ReplicateRowsExec::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if(children.size()!=1)throw std::invalid_argument("ReplicateRows requires one child");return catalyst::NodeFactory<ReplicateRowsExec>::make(access, arguments(),output(),children[0]);
}
SparkPlan::Ptr ReplicateRowsExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter rewrite(expressions);auto arguments=rewrite.rewrite(this->arguments());auto output=rewrite.rewrite(this->output());rewrite.require_consumed();
    return catalyst::NodeFactory<ReplicateRowsExec>::make(access, arguments,output,child());
}
bool ReplicateRowsExec::same_parameters(const SparkPlan &plan) const {
    const auto &other=static_cast<const ReplicateRowsExec &>(plan);if(projections().size()!=other.projections().size() || output().size()!=other.output().size())return false;
    for(size_t i=0;i<projections().size();++i)if(projections()[i].size()!=other.projections()[i].size())return false;
    const auto left=expression_arguments(),right=other.expression_arguments();
    for(size_t i=0;i<left.size();++i)if(!left[i]->fast_equals(*right[i]))return false;return true;
}
size_t ReplicateRowsExec::parameter_hash() const {
    size_t hash=output().size();for(const auto &projection:projections())hash=hash*31+projection.size();
    for(const auto &expression:expression_arguments())hash=hash*31+expression->hash_code();return hash;
}
std::string ReplicateRowsExec::arg_string(int32_t fields) const {
    std::string result;for(size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),projections().size());++i){if(i)result+=", ";result+='[';
        for(size_t j=0;j<std::min(lemo::catalyst::diagnostic_field_count(fields),projections()[i].size());++j){if(j)result+=", ";result+=projections()[i][j]->simple_string(fields);}result+=']';}return result;
}
PlanningRDD::Ptr ReplicateRowsExec::do_execute() const {
    auto access = catalyst::CurrentAccess::get();
    auto result = rdd_backend()->replicate_rows(access.cast<const ReplicateRowsExec>(self()), child()->execute());
    if (!result) throw std::logic_error("ReplicateRows RDD backend returned null");
    return result;
}
} // namespace lemo::execution
