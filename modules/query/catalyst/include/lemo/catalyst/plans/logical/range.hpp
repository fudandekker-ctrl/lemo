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
namespace lemo::catalyst {
// Synchronous construction service. Range never retains this adapter, its
// expressions, or an engine connection. An absent result means no implicit cast;
// a present NULL value is evaluated NULL. Evaluation errors propagate unchanged.
class RangeExpressionAdapter {
public:
    virtual ~RangeExpressionAdapter() = default;
    virtual std::optional<duckdb::Value> cast_and_evaluate(
        Expression::Ptr, const duckdb::LogicalType &) const = 0;
};
class Range final : public LeafNode, public MultiInstanceRelation {
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    using Values = std::tuple<int64_t, int64_t, int64_t, std::optional<int32_t>, StoredOutput, bool, QualifiedNative<BigInt>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; Values fields; };
    friend struct NodeFactory<Range>;
    static GCArgs prepare(PlanningOwnerAccess &, int64_t, int64_t, int64_t = 1,
        std::optional<int32_t> = {}, Attributes = get_output_attrs(), bool = false);
public:
    static Attributes get_output_attrs();
    static int64_t to_long(Expression::Ptr, int32_t param_index, const std::string &param_name,
        const RangeExpressionAdapter * = nullptr);
    static int32_t to_int(Expression::Ptr, int32_t param_index, const std::string &param_name,
        const RangeExpressionAdapter * = nullptr);
    static PlanningBorrow<const Range> from_expressions(PlanningOwnerAccess &, const Expressions &,
        const RangeExpressionAdapter * = nullptr);
    Range(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    int64_t start() const { return fields_.get<0>(); }
    int64_t end() const { return fields_.get<1>(); }
    int64_t step() const { return fields_.get<2>(); }
    std::optional<int32_t> num_slices() const { return fields_.get<3>(); }
    const BigInt &num_elements() const { return fields_.get<6>().get(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<4>()); }
    bool is_streaming() const override { return fields_.get<5>(); }
    SortOrder::Ordering output_ordering() const override;
    Ptr new_instance() const override;
    std::optional<int64_t> max_rows() const override;
    std::optional<int64_t> max_rows_per_partition() const override;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "Range"; }
    std::string to_sql() const;
    std::string simple_string(int32_t max_fields = 25) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<int64_t, int64_t, int64_t, std::optional<int32_t>, StoredOutput, bool, QualifiedNative<BigInt>> fields_;
};
} // namespace lemo::catalyst
