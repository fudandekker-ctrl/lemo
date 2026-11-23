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
#include "cspark/catalyst/expressions/attribute_map.hpp"

namespace cspark::execution::exchange {
// Exchange.scala. Concrete Shuffle/Broadcast execution and materialization are
// separate source modules; this abstract node introduces no local data boundary.
class Exchange : public UnaryExecNode {
public:
    Attributes output() const override { return child()->output(); }
    std::string arg_string(size_t max_fields = 25) const override;
protected:
    explicit Exchange(Ptr child) : UnaryExecNode(std::move(child)) {}
    std::vector<catalyst::TreePattern> node_patterns() const final override {
        return {catalyst::TreePattern::EXCHANGE};
    }
};
class ReusedExchangeExec final : public LeafExecNode {
public:
    ReusedExchangeExec(Attributes output, std::shared_ptr<const Exchange> child);
    const std::shared_ptr<const Exchange> &child() const { return child_; }
    Attributes output() const override { return output_; }
    bool supports_columnar() const override { return child_->supports_columnar(); }
    catalyst::PartitioningPtr output_partitioning() const override;
    catalyst::SortOrder::Ordering output_ordering() const override;
    std::string node_name() const override { return "ReusedExchange"; }
    std::string arg_string(size_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override { return child_->canonicalized(); }
    BatchRDDPtr do_execute() const override { return child_->execute(); }
    BatchRDDPtr do_execute_columnar() const override { return child_->execute_columnar(); }
    std::any do_execute_broadcast() const override { return child_->execute_broadcast_value(); }
private:
    catalyst::Expression::Ptr update_attr(const catalyst::Expression::Ptr &) const;
    const Attributes output_;
    const std::shared_ptr<const Exchange> child_; // source Product field, not tree child
    mutable std::once_flag update_attr_once_;
    mutable catalyst::AttributeMap<catalyst::AttributePtr> original_to_new_;
};
} // namespace cspark::execution::exchange
