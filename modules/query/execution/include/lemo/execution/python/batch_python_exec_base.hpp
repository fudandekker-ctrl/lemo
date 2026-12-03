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

// Apache Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/detail/batch_pp_fields.hpp"
#include "lemo/catalyst/expressions/python_udf.hpp"
#include "lemo/execution/python/python_sql_metrics.hpp"
#include "lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp"
namespace lemo::execution::python {
class MapInBatchExec : public PythonSQLMetricsNode<UnaryExecNode> {
    using Shape = PythonSQLMetricsNode<UnaryExecNode>;
public:
    virtual catalyst::Expression::Ptr func() const = 0;
    virtual bool is_barrier() const = 0;
    virtual PlanningBorrow<const catalyst::ResourceProfileDescription> profile() const = 0;
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
protected:
    MapInBatchExec(PlanningOwnerAccess &access, PreparedPythonMetrics &&metrics, GCBase &&base) noexcept
        : Shape(access, std::move(metrics), std::move(base)) {}
    virtual int32_t python_eval_type() const = 0;
    PlanningRDD::Ptr do_execute() const override {
        throw std::logic_error("MapInBatchExec requires native batch evaluation with barrier/profile support");
    }
};
class FlatMapGroupsInBatchExec : public PythonSQLMetricsNode<UnaryExecNode> {
    using Shape = PythonSQLMetricsNode<UnaryExecNode>;
public:
    virtual Attributes grouping_attributes() const = 0;
    virtual catalyst::Expression::Ptr func() const = 0;
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override {
        return {batch_pp_detail::clustered(grouping_attributes())};
    }
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override {
        return {batch_pp_detail::ascending(grouping_attributes())};
    }
protected:
    FlatMapGroupsInBatchExec(PlanningOwnerAccess &access, PreparedPythonMetrics &&metrics, GCBase &&base) noexcept
        : Shape(access, std::move(metrics), std::move(base)) {}
    virtual int32_t python_eval_type() const = 0;
    virtual catalyst::PlanSchema grouped_schema(const Attributes &attributes) const {
        catalyst::PlanSchema schema;
        for (auto a : attributes) schema.fields.push_back({a->name(), a->data_type(), a->nullable(), a->metadata(), a->type_annotations()});
        return schema;
    }
    // Arrow grouped-map preserves the source singleton-STRUCT batch envelope.
    virtual bool grouped_data_has_struct_envelope() const { return false; }
    PlanningRDD::Ptr do_execute() const override {
        throw std::logic_error("FlatMapGroupsInBatchExec native grouped evaluator is not installed");
    }
};
class FlatMapCoGroupsInBatchExec : public PythonSQLMetricsNode<BinaryExecNode> {
    using Shape = PythonSQLMetricsNode<BinaryExecNode>;
public:
    virtual Attributes left_group() const = 0;
    virtual Attributes right_group() const = 0;
    virtual catalyst::Expression::Ptr func() const = 0;
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    catalyst::PartitioningPtr output_partitioning() const override { return left()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override {
        return {batch_pp_detail::clustered(left_group()), batch_pp_detail::clustered(right_group())};
    }
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override {
        return {batch_pp_detail::ascending(left_group()), batch_pp_detail::ascending(right_group())};
    }
protected:
    FlatMapCoGroupsInBatchExec(PlanningOwnerAccess &access, PreparedPythonMetrics &&metrics, GCBase &&base) noexcept
        : Shape(access, std::move(metrics), std::move(base)) {}
    virtual int32_t python_eval_type() const = 0;
    PlanningRDD::Ptr do_execute() const override {
        throw std::logic_error("FlatMapCoGroupsInBatchExec native cogroup evaluator is not installed");
    }
};
} // namespace lemo::execution::python
