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
#include "cspark/catalyst/plans/logical/empty_relation.hpp"
namespace cspark::catalyst {
EmptyRelation::GCArgs EmptyRelation::prepare(PlanningOwnerAccess &access, Ptr logical) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    const bool streaming = logical ? logical->is_streaming() : false;
    auto ordering = logical ? logical->output_ordering() : SortOrder::Ordering{};
    if (!logical) throw std::invalid_argument("EmptyRelation requires the eliminated logical plan");
    std::vector<cppgc::Member<const SortOrder>> stored;
    stored.reserve(ordering.size());
    for (const auto &order : ordering) stored.push_back(access.member(order));
    return {std::move(origin), std::move(children), {access.member(logical), streaming, std::move(stored)}};
}
EmptyRelation::EmptyRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr EmptyRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("EmptyRelation is a leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<EmptyRelation>::make(access, logical());
}
LogicalPlan::Ptr EmptyRelation::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("EmptyRelation has no ordinary expression fields");
    auto access = CurrentAccess::get();
    return NodeFactory<EmptyRelation>::make(access, logical());
}
} // namespace cspark::catalyst
