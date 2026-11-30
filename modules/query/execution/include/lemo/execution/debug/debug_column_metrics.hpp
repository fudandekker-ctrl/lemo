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
// Spark 4.0.1 debug/package.scala:238-246, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/debug/debug_metric_lease.hpp"
#include "lemo/execution/query_execution.hpp"
#include <any>
#include <limits>

namespace lemo::execution::debug {
namespace detail {
// Native implicit-outer adapter, not another PP or runtime context. Each
// DebugExec creates a fresh scope per instance, never key it by Session.
// ColumnMetrics observes only outer identity and the captured Session context;
// no parent back-pointer or partially constructed managed object is needed.
class ColumnMetricsScope final : public PlanningHeapObject {
    using Fields = catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<ColumnMetricsScope>;
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session) {
        return {Fields(std::make_tuple(access.member(session)))};
    }
public:
    using Ptr = PlanningBorrow<const ColumnMetricsScope>;
    ColumnMetricsScope(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    QueryExecutionSession::Ptr captured_session() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    std::shared_ptr<SparkContext> context() const {
        auto session = catalyst::CurrentAccess::get().local(fields_.get<0>());
        if (!session) throw std::logic_error("ColumnMetrics requires the actual outer Session");
        auto result = session->spark_context();
        if (!result) throw std::logic_error("ColumnMetrics requires the actual outer SparkContext");
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
}
// Native definition of DebugExec.ColumnMetrics(). The explicit scope models
// the implicit outer; it is not a case field. DebugExec exposes this exact
// type via its ColumnMetrics alias and original-scope constructor.
class DebugColumnMetrics final : public PlanningHeapObject {
    using Fields = catalyst::PlanningFields<cppgc::Member<const detail::ColumnMetricsScope>,
        catalyst::QualifiedNative<ElementTypesLease>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<DebugColumnMetrics>;
    static GCArgs prepare(PlanningOwnerAccess &access, detail::ColumnMetricsScope::Ptr scope) {
        if (!scope) throw std::invalid_argument("ColumnMetrics requires an outer scope");
        auto context = scope->context();
        auto metric = catalyst::qualify_native(ElementTypesLease::create_registered(*context));
        return {Fields(std::make_tuple(access.member(scope), std::move(metric)))};
    }
public:
    using Ptr = PlanningBorrow<const DebugColumnMetrics>;
    DebugColumnMetrics(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    std::shared_ptr<ElementTypesAccumulator> element_types() const { return fields_.get<1>().get().get(); }
    Ptr copy() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<DebugColumnMetrics>::make(access, access.local(fields_.get<0>()));
    }
    bool operator==(const DebugColumnMetrics &other) const {
        auto access = catalyst::CurrentAccess::get();
        return access.same_identity(access.local(fields_.get<0>()), access.local(other.fields_.get<0>()));
    }
    bool operator!=(const DebugColumnMetrics &other) const { return !(*this == other); }
    // Source product hash has no case fields; different outers may collide.
    size_t hash_code() const { return std::hash<std::string>{}("ColumnMetrics"); }
    int32_t product_arity() const { return 0; }
    std::string product_prefix() const { return "ColumnMetrics"; }
    std::string to_string() const { return "ColumnMetrics()"; }
    std::any product_element(int32_t index) const { throw std::out_of_range(std::to_string(index)); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
// Fixed-length mutable reference array adapter. This is not a case-class Seq
// or a value vector: each array has identity, slots can be replaced/null, and
// clone copies references without creating or registering ColumnMetrics.
class DebugColumnStatsArray final : public PlanningHeapObject {
    using Stored = std::vector<cppgc::Member<const DebugColumnMetrics>>;
    using Fields = catalyst::PlanningFields<Stored>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<DebugColumnStatsArray>;
    static GCArgs prepare(PlanningOwnerAccess &access, int32_t size, detail::ColumnMetricsScope::Ptr scope) {
        // Scala 2.13.16 Array.fill returns a fresh empty array for n <= 0
        // without evaluating its by-name element constructor.
        if (size <= 0) return {Fields(std::make_tuple(Stored{}))};
        Stored values;
        values.reserve(static_cast<size_t>(size));
        for (int32_t index = 0; index < size; ++index) {
            auto metric = catalyst::NodeFactory<DebugColumnMetrics>::make(access, scope);
            values.push_back(access.member(metric));
        }
        return {Fields(std::make_tuple(std::move(values)))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<DebugColumnMetrics::Ptr> slots) {
        if (slots.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
            throw std::length_error("ColumnMetrics array exceeds source Int length");
        Stored values;
        values.reserve(slots.size());
        for (auto slot : slots) values.push_back(access.member(slot));
        return {Fields(std::make_tuple(std::move(values)))};
    }
public:
    using Ptr = PlanningBorrow<const DebugColumnStatsArray>;
    DebugColumnStatsArray(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    int32_t size() const { return static_cast<int32_t>(fields_.get<0>().size()); }
    DebugColumnMetrics::Ptr get(int32_t index) const {
        check_index(index);
        return catalyst::CurrentAccess::get().local(fields_.get<0>()[static_cast<size_t>(index)]);
    }
    void set(int32_t index, DebugColumnMetrics::Ptr value) const {
        check_index(index);
        auto access = catalyst::CurrentAccess::get();
        fields_.get<0>()[static_cast<size_t>(index)] = access.member(value);
    }
    std::vector<DebugColumnMetrics::Ptr> snapshot() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Stored>::read(access, fields_.get<0>());
    }
    Ptr clone_array() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<DebugColumnStatsArray>::make(access, snapshot());
    }
    bool operator==(const DebugColumnStatsArray &other) const { return this == &other; }
    bool operator!=(const DebugColumnStatsArray &other) const { return !(*this == other); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    void check_index(int32_t index) const {
        if (index < 0 || index >= size()) throw std::out_of_range(std::to_string(index));
    }
    mutable Fields fields_;
};
} // namespace lemo::execution::debug
