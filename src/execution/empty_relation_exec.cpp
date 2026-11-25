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
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
namespace lemo::execution {
EmptyRelationExec::Prepared EmptyRelationExec::prepare(PlanningOwnerAccess &access,
        catalyst::LogicalPlan::Ptr logical) {
    if (!logical) throw std::invalid_argument("EmptyRelationExec requires the eliminated logical plan");
    std::vector<cppgc::Member<const catalyst::Attribute>> output;
    for (auto attribute : logical->output()) output.push_back(access.member(attribute));
    return {{prepare_base(access), {access.member(logical), std::move(output)}}};
}
EmptyRelationExec::EmptyRelationExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
SparkPlan::Ptr EmptyRelationExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("EmptyRelationExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<EmptyRelationExec>::make(access, logical());
}
SparkPlan::Ptr EmptyRelationExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("EmptyRelationExec has no ordinary expression fields");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<EmptyRelationExec>::make(access, logical());
}
SparkPlan::Ptr EmptyRelationExec::do_canonicalize() const {
    auto access = catalyst::CurrentAccess::get();
    auto empty = catalyst::NodeFactory<catalyst::LocalRelation>::make(access, output());
    return catalyst::NodeFactory<EmptyRelationExec>::make(access, empty->canonicalized());
}
PlanningRDD::Ptr EmptyRelationExec::do_execute() const {
    return rdd_backend()->empty_relation(catalyst::CurrentAccess::get().cast<const EmptyRelationExec>(self()));
}
PlanningRDD::Ptr EmptyRelationExec::do_execute_columnar() const {
    return rdd_backend()->empty_relation(catalyst::CurrentAccess::get().cast<const EmptyRelationExec>(self()));
}
} // namespace lemo::execution
