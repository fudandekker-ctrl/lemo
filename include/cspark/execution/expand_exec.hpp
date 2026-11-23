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
namespace cspark::execution {
class ExpandExec final : public UnaryExecNode {
public:
    using Projections=std::vector<Expressions>;
    ExpandExec(Projections,Attributes,Ptr child);
    const Projections &projections() const { return projections_; }
    Attributes output() const override { return output_; }
    catalyst::PartitioningPtr output_partitioning() const override { return std::make_shared<catalyst::UnknownPartitioning>(0); }
    catalyst::AttributeSet references() const override;
    bool need_copy_result() const { return true; }
    std::string node_name() const override { return "Expand"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"projectionCount",std::to_string(projections_.size())}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const Projections projections_;
    const Attributes output_;
};
} // namespace cspark::execution
