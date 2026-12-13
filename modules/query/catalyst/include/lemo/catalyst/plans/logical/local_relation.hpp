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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/plans/logical/stream_source_aware_logical_plan.hpp"
#include "lemo/common/native_batch_iterator.hpp"
namespace lemo::catalyst {
using LocalRelationDataIterator = ::lemo::NativeBatchIterator;
// Read-only data identity contract. Concrete native storage and scans belong
// to the upper backend adapter, outside the planning library.
class LocalRelationData : public execution::PlanningHeapObject {
protected:
    explicit LocalRelationData(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~LocalRelationData() = default;
    virtual uint64_t row_count() const = 0;
    virtual const duckdb::vector<duckdb::LogicalType> &types() const = 0;
    virtual bool equals(const LocalRelationData &) const = 0;
    virtual execution::PlanningBorrow<const LocalRelationData> slice(uint64_t, uint64_t) const {
        throw std::logic_error("completed native data slicing provider unavailable");
    }
    virtual NativeBatchIteratorPtr to_iterator() const {
        throw std::logic_error("completed native data batch iterator provider unavailable");
    }
};
class LocalRelation final : public LeafNode, public MultiInstanceRelation, public StreamSourceAwareLogicalPlan {
private:
    using Data = PlanningBorrow<const LocalRelationData>;
    using Stream = PlanningBorrow<const SparkDataStream>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredOutput, cppgc::Member<const LocalRelationData>, bool, cppgc::Member<const SparkDataStream>> fields;
    };
    friend struct NodeFactory<LocalRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, Data = {}, bool = false, Stream = {});
public:
    LocalRelation(PlanningOwnerAccess &, GCArgs &&) noexcept;
    static void validate_data_output(const Attributes &, const Data &);
    static PlanningBorrow<const LocalRelation> from_schema(PlanningOwnerAccess &, const PlanSchema &);
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<0>()); }
    Data data() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool is_streaming() const override { return fields_.get<2>(); }
    Stream get_stream() const override { auto access = CurrentAccess::get(); return access.local(fields_.get<3>()); }
    Ptr with_stream(Stream) const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    Ptr new_instance() const final;
    std::optional<int64_t> max_rows() const override;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "LocalRelation"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LOCAL_RELATION}; }
private:
    PlanningFields<StoredOutput, cppgc::Member<const LocalRelationData>, bool, cppgc::Member<const SparkDataStream>> fields_;
};
class Project;
class Filter;
// Query-owned native computation for optimizer-owned LocalRelation data only.
// No evaluator is stored in the returned logical plan.
class LocalRelationEvaluator : public execution::PlanningHeapObject {
protected:
    explicit LocalRelationEvaluator(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~LocalRelationEvaluator() = default;
    virtual PlanningBorrow<const LocalRelationData> project(const Project &, const LocalRelation &) const = 0;
    // A speculative rewrite can decline materialization and keep the original plan.
    virtual PlanningBorrow<const LocalRelationData> try_project(const Project &node, const LocalRelation &input) const {
        auto data=project(node,input);
        if(!data)throw std::logic_error("native LocalRelation evaluator returned no data snapshot");
        return data;
    }
    virtual PlanningBorrow<const LocalRelationData> filter(const Filter &, const LocalRelation &) const = 0;
    virtual PlanningBorrow<const LocalRelationData> limit(const LocalRelation &, int32_t) const = 0;
};
} // namespace lemo::catalyst
