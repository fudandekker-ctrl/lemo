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
#include "cspark/execution/empty_relation_exec.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
namespace cspark::execution {
EmptyRelationExec::EmptyRelationExec(catalyst::LogicalPlan::Ptr logical)
    : logical_(std::move(logical)), output_(logical_ ? logical_->output() : Attributes{}) {
    if (!logical_) throw std::invalid_argument("EmptyRelationExec requires the eliminated logical plan");
}
SparkPlan::Ptr EmptyRelationExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("EmptyRelationExec is a leaf");
    return std::make_shared<EmptyRelationExec>(logical_);
}
SparkPlan::Ptr EmptyRelationExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("EmptyRelationExec has no ordinary expression fields");
    return std::make_shared<EmptyRelationExec>(logical_);
}
SparkPlan::Ptr EmptyRelationExec::do_canonicalize() const {
    return std::make_shared<EmptyRelationExec>(std::make_shared<catalyst::LocalRelation>(output_)->canonicalized());
}
SparkPlan::BatchRDDPtr EmptyRelationExec::do_execute() const {
    throw std::logic_error("EmptyRelation requires the distributed empty RDD backend");
}
SparkPlan::BatchRDDPtr EmptyRelationExec::do_execute_columnar() const {
    throw std::logic_error("EmptyRelation requires the distributed empty RDD backend");
}
} // namespace cspark::execution
