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
#include <duckdb/common/types/interval.hpp>
#include <array>

namespace cspark::catalyst {
// UUID bytes and DuckDB 2.0.0 interval_t (months/days/micros) own no pointers.
// These metadata values retain their exact components; no SQL normalization.
template<> struct NativeQualification<std::array<uint8_t,16>> {
    static std::array<uint8_t,16> prepare(std::array<uint8_t,16> value) noexcept { return value; }
    static void validate(const std::array<uint8_t,16> &) noexcept {}
};
template<> struct NativeQualification<duckdb::interval_t> {
    static duckdb::interval_t prepare(duckdb::interval_t value) noexcept { return value; }
    static void validate(const duckdb::interval_t &) noexcept {}
};
class EventTimeWatermark final : public UnaryNode {
public:
    using NodeId = std::array<uint8_t,16>;
    inline static const std::string delay_key = "spark.watermarkDelayMs";
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<QualifiedNative<NodeId>, cppgc::Member<const Attribute>, QualifiedNative<duckdb::interval_t>, StoredOutput> fields;
    };
    friend struct NodeFactory<EventTimeWatermark>;
    static GCArgs prepare(PlanningOwnerAccess &, NodeId, AttributePtr, duckdb::interval_t, Ptr);
public:
    EventTimeWatermark(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const NodeId &node_id() const { return fields_.get<0>().get(); }
    AttributePtr event_time() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    const duckdb::interval_t &delay() const { return fields_.get<2>().get(); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<3>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    // Source watermark-policy metadata conversion, not a SQL interval cast or
    // row evaluator. It intentionally retains Spark's 31-day month policy.
    static int64_t get_delay_ms(const duckdb::interval_t &);
    static Attributes update_event_time_column(const Attributes &,int64_t,const AttributePtr &);
    std::string node_name() const override { return "EventTimeWatermark"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {event_time()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EVENT_TIME_WATERMARK}; }
private:
    PlanningFields<QualifiedNative<NodeId>, cppgc::Member<const Attribute>, QualifiedNative<duckdb::interval_t>, StoredOutput> fields_;
};
class UpdateEventTimeWatermarkColumn final : public UnaryNode {
public:
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Attribute>, std::optional<QualifiedNative<duckdb::interval_t>>> fields;
    };
    friend struct NodeFactory<UpdateEventTimeWatermarkColumn>;
    static GCArgs prepare(PlanningOwnerAccess &, AttributePtr, std::optional<duckdb::interval_t>, Ptr);
public:
    UpdateEventTimeWatermarkColumn(PlanningOwnerAccess &, GCArgs &&) noexcept;
    AttributePtr event_time() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    std::optional<duckdb::interval_t> delay() const { const auto &value = fields_.get<1>(); return value ? std::optional<duckdb::interval_t>(value->get()) : std::nullopt; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override;
    std::string node_name() const override { return "UpdateEventTimeWatermarkColumn"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {event_time()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UPDATE_EVENT_TIME_WATERMARK_COLUMN}; }
private:
    PlanningFields<cppgc::Member<const Attribute>, std::optional<QualifiedNative<duckdb::interval_t>>> fields_;
};
} // namespace cspark::catalyst
