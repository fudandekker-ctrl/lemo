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
// Apache Spark 4.0.1 AttachDistributedSequenceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/python/attach_distributed_sequence_exec.hpp"

namespace lemo::execution::python {
AttachDistributedSequenceExec::GCArgs AttachDistributedSequenceExec::prepare(PlanningOwnerAccess &access,
        catalyst::AttributePtr sequence, Ptr child) {
    if (!sequence || !child) throw std::invalid_argument("AttachDistributedSequenceExec requires its attribute and child");
    StoredOutput output{access.member(sequence)};
    for (auto attribute : child->output()) output.push_back(access.member(attribute));
    return {prepare_base(access, child), {access.member(sequence), std::move(output)}};
}
std::string AttachDistributedSequenceExec::arg_string(int32_t max_fields) const {
    // Spark SQL StringUtils.truncatedString: preserve up to maxFields items
    // and append the number omitted. Attribute rendering uses the C++ tree.
    const auto attributes = output();
    std::string result = "[";
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += attributes[i]->simple_string();
    }
    if (attributes.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(attributes.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "] Index: " + sequence_attr()->simple_string();
}
SparkPlan::Ptr AttachDistributedSequenceExec::copy_with_children(Children replacement) const {
    if (replacement.size() != 1) throw std::invalid_argument("AttachDistributedSequenceExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AttachDistributedSequenceExec>::make(access, sequence_attr(), replacement[0]);
}
SparkPlan::Ptr AttachDistributedSequenceExec::copy_with_expressions(Expressions replacement) const {
    if (replacement.size() != 1) throw std::invalid_argument("AttachDistributedSequenceExec requires one attribute field");
    auto access = catalyst::CurrentAccess::get();
    const auto attribute = access.cast<const catalyst::Attribute>(replacement[0]);
    if (!attribute) throw std::invalid_argument("AttachDistributedSequenceExec sequence field must remain an Attribute");
    return catalyst::NodeFactory<AttachDistributedSequenceExec>::make(access, attribute, child());
}
bool AttachDistributedSequenceExec::same_parameters(const SparkPlan &other) const {
    return sequence_attr()->fast_equals(*static_cast<const AttachDistributedSequenceExec &>(other).sequence_attr());
}
PlanningRDD::Ptr AttachDistributedSequenceExec::do_execute() const {
    throw std::logic_error("AttachDistributedSequenceExec execution is not implemented (definition-only translation)");
}
void AttachDistributedSequenceExec::cleanup_resources() const {
    // There is no owned cached RDD while execution is mocked. Preserve child
    // cleanup; source persist/localCheckpoint/unpersist is a later increment.
    SparkPlan::cleanup_resources();
}
} // namespace lemo::execution::python
