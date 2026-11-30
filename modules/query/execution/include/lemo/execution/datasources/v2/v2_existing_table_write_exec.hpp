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

// Spark 4.0.1 WriteToDataSourceV2Exec.scala:351-379; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_table_write_exec.hpp"
#include "lemo/execution/unit_function0.hpp"
#include "lemo/catalyst/connector/write/write.hpp"
#include "lemo/catalyst/connector/metric/custom_metric.hpp"

namespace lemo::execution::datasources::v2 {
class V2ExistingTableWriteExec : public V2TableWriteExec {
    using MetricLease = catalyst::QualifiedNative<metric::SQLMetricMapLease>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::connector::Write>, MetricLease>;
public:
    virtual UnitFunction0::Ptr refresh_cache() const = 0;
    virtual catalyst::connector::Write::Ptr write() const = 0;
    // The source override val omits protected and is public at this layer.
    metric::SQLMetricMap custom_metrics() const override { return fields_.get<1>().get().get(); }
    void Trace(cppgc::Visitor *visitor) const override {
        V2TableWriteExec::Trace(visitor);
        fields_.Trace(visitor);
    }
protected:
    // Own the concrete source write field once, and eagerly prepare its metric
    // value before GC allocation. Concrete write getters observe prepared_write.
    class PreparedExisting final {
    public:
        PreparedExisting(PreparedExisting &&) noexcept = default;
        PreparedExisting(const PreparedExisting &) = delete;
    private:
        friend class V2ExistingTableWriteExec;
        explicit PreparedExisting(Fields &&fields) noexcept : fields_(std::move(fields)) {}
        Fields fields_;
    };
    static PreparedExisting prepare_existing(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session, catalyst::connector::Write::Ptr write) {
        if (!session || !write) throw std::invalid_argument("V2ExistingTableWriteExec requires actual Session and Write");
        metric::SQLMetricMap metrics;
        const auto supported = write->supported_custom_metrics();
        for (auto custom : supported) {
            if (!custom) throw std::logic_error("V2ExistingTableWriteExec custom metric is null");
            const auto name = custom->name();
            // Source evaluates name, sparkContext, then createV2CustomMetric
            // for each element. Empty input must not demand a SparkContext.
            auto context = session->spark_context();
            if (!context) throw std::logic_error("V2ExistingTableWriteExec custom metrics require actual SparkContext");
            auto value = metric::SQLMetrics::create_v2_custom_metric(*context, *custom);
            metrics.insert_or_assign(name, std::move(value));
        }
        return PreparedExisting(Fields(std::make_tuple(access.member(write),
            catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics)))));
    }
    V2ExistingTableWriteExec(PlanningOwnerAccess &access, GCBase &&base, PreparedSession session,
            PreparedExisting &&existing) noexcept
        : V2TableWriteExec(access, std::move(base), session), fields_(std::move(existing.fields_)) {}
    catalyst::connector::Write::Ptr prepared_write() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    CollectedPlanResult::Ptr run() const override {
        CollectedPlanResult::Ptr rows;
        try {
            auto source = write();
            if (!source) throw std::logic_error("V2ExistingTableWriteExec write is null");
            rows = write_with_v2(source->to_batch());
        } catch (...) {
            // Scala finally: a post failure replaces the original failure.
            // Do not suppress it or run post twice when it fails.
            post_driver_metrics();
            throw;
        }
        post_driver_metrics();
        auto refresh = refresh_cache();
        if (!refresh) throw std::logic_error("V2ExistingTableWriteExec refresh cache is null");
        refresh->apply();
        return rows;
    }
    virtual void post_driver_metrics() const {
        throw std::logic_error("V2ExistingTableWriteExec.postDriverMetrics is definition-only");
    }
private:
    Fields fields_;
};
} // namespace lemo::execution::datasources::v2
