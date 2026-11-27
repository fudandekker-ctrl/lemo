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
// Spark 4.0.1 objects.scala MapPartitionsExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/map_partitions_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution {
MapPartitionsExec::GCArgs MapPartitionsExec::prepare(PlanningOwnerAccess &access, ObjectIteratorFunction1::Ptr func,
        catalyst::AttributePtr output, Ptr child) {
    auto base = ObjectConsumerExec::prepare_base(access, child);
    if (!func || !output) throw std::invalid_argument("MapPartitionsExec requires its function and output object attribute");
    return {std::move(base), Fields(std::make_tuple(access.member(func), access.member(output)))};
}
SparkPlan::Ptr MapPartitionsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MapPartitionsExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MapPartitionsExec>::make(access, func(), output_obj_attr(), children[0]);
}
SparkPlan::Ptr MapPartitionsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto output = rewrite.rewrite(output_obj_attr());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MapPartitionsExec>::make(access, func(), output, child());
}
bool MapPartitionsExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const MapPartitionsExec &>(other);
    return catalyst::CurrentAccess::get().same_identity(func(), plan.func()) && output_obj_attr()->fast_equals(*plan.output_obj_attr());
}
size_t MapPartitionsExec::parameter_hash() const {
    return catalyst::CurrentAccess::get().identity_hash(func()) * 31U + output_obj_attr()->hash_code();
}
PlanningRDD::Ptr MapPartitionsExec::do_execute() const {
    throw std::logic_error("MapPartitionsExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution
