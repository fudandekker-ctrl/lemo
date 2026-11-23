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
EmptyRelation::EmptyRelation(Ptr logical)
    : logical_(std::move(logical)), streaming_(logical_ ? logical_->is_streaming() : false),
      ordering_(logical_ ? logical_->output_ordering() : SortOrder::Ordering{}) {
    if (!logical_) throw std::invalid_argument("EmptyRelation requires the eliminated logical plan");
}
LogicalPlan::Ptr EmptyRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("EmptyRelation is a leaf");
    return std::make_shared<EmptyRelation>(logical_);
}
LogicalPlan::Ptr EmptyRelation::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("EmptyRelation has no ordinary expression fields");
    return std::make_shared<EmptyRelation>(logical_);
}
} // namespace cspark::catalyst
