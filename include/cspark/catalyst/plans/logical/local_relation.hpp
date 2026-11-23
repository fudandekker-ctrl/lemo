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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/analysis/multi_instance_relation.hpp"
#include "cspark/catalyst/plans/logical/stream_source_aware_logical_plan.hpp"
namespace cspark::catalyst {
// Read-only data identity contract. Concrete native storage and scans belong
// to the upper backend adapter, outside the planning library.
class LocalRelationData {
public:
    virtual ~LocalRelationData() = default;
    virtual uint64_t row_count() const = 0;
    virtual const duckdb::vector<duckdb::LogicalType> &types() const = 0;
    virtual bool equals(const LocalRelationData &) const = 0;
};
class LocalRelation final : public LeafNode, public MultiInstanceRelation, public StreamSourceAwareLogicalPlan {
public:
    // A null data handle denotes the default empty collection, with types
    // owned by output. No engine connection is required to express emptiness.
    explicit LocalRelation(Attributes output, std::shared_ptr<const LocalRelationData> data = {},
                           bool is_streaming = false, std::shared_ptr<SparkDataStream> stream = {});
    static std::shared_ptr<const LocalRelation> from_schema(const PlanSchema &);
    Attributes output() const override { return output_; }
    const std::shared_ptr<const LocalRelationData> &data() const { return data_; }
    bool is_streaming() const override { return streaming_; }
    std::shared_ptr<SparkDataStream> get_stream() const override { return stream_; }
    Ptr with_stream(std::shared_ptr<SparkDataStream>) const override;
    Ptr new_instance() const final;
    std::optional<int64_t> max_rows() const override;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "LocalRelation"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LOCAL_RELATION}; }
private:
    const Attributes output_;
    const std::shared_ptr<const LocalRelationData> data_;
    const bool streaming_;
    const std::shared_ptr<SparkDataStream> stream_;
};
class Project;
class Filter;
// Query-owned native computation for optimizer-owned LocalRelation data only.
// No evaluator is stored in the returned logical plan.
class LocalRelationEvaluator {
public:
    virtual ~LocalRelationEvaluator() = default;
    virtual std::shared_ptr<const LocalRelationData> project(const Project &, const LocalRelation &) const = 0;
    virtual std::shared_ptr<const LocalRelationData> filter(const Filter &, const LocalRelation &) const = 0;
    virtual std::shared_ptr<const LocalRelationData> limit(const LocalRelation &, int32_t) const = 0;
};
} // namespace cspark::catalyst
