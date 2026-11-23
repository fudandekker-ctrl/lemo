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
#pragma once
#include "cspark/execution/spark_plan.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::execution {
class EmptyRelationExec final : public LeafExecNode {
public:
    explicit EmptyRelationExec(catalyst::LogicalPlan::Ptr logical);
    const catalyst::LogicalPlan::Ptr &logical() const { return logical_; }
    Attributes output() const override { return output_; }
    std::string node_name() const override { return "EmptyRelation"; }
    std::string arg_string(size_t) const override { return "[plan_id=" + std::to_string(id()) + ']'; }
    std::string code_arguments() const override { return logical_->as_code(); }
    JsonFields json_fields() const override { return {{"logical", logical_->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &other) const override { return logical_->fast_equals(*static_cast<const EmptyRelationExec &>(other).logical_); }
    size_t parameter_hash() const override { return logical_->hash_code(); }
    Ptr do_canonicalize() const override;
    BatchRDDPtr do_execute() const override;
    BatchRDDPtr do_execute_columnar() const override;
private:
    const catalyst::LogicalPlan::Ptr logical_;
    const Attributes output_; // frozen before the transient logical field leaves the driver
};
} // namespace cspark::execution
