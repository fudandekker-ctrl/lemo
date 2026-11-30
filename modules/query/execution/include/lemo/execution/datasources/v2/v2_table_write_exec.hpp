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

// Spark 4.0.1 WriteToDataSourceV2Exec.scala:384-459; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/datasources/v2/data_writing_spark_task.hpp"
#include "lemo/execution/datasources/v2/stream_writer_commit_progress.hpp"
#include "lemo/catalyst/connector/write/batch_write.hpp"

namespace lemo::execution::datasources::v2 {
class V2TableWriteExec : public V2CommandExecNode<UnaryExecNode> {
    using Shape = V2CommandExecNode<UnaryExecNode>;
    using MetricLease = catalyst::QualifiedNative<metric::SQLMetricMapLease>;
public:
    using Progress = std::optional<StreamWriterCommitProgress::Ptr>;
private:
    using StoredProgress = catalyst::FieldCodec<Progress>::Stored;
    using Fields = catalyst::PlanningFields<StoredProgress, std::optional<MetricLease>>;
public:
    virtual Ptr query() const = 0;
    // Native unary children are the immutable query field prepared by the
    // concrete node, not a second query Member. Retain the source getter bridge.
    virtual Ptr child() const { return query(); }
    virtual AnyWritingSparkTask::Ptr writing_task() const { return DataWritingSparkTask::instance(); }
    virtual Progress commit_progress() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredProgress>::read(access, fields_.get<0>());
    }
    virtual void set_commit_progress(Progress progress) const {
        auto access = catalyst::CurrentAccess::get();
        fields_.get<0>() = catalyst::FieldCodec<Progress>::store(access, progress);
    }
    Attributes output() const override { return {}; }
    metric::SQLMetricMap metrics() const override {
        auto &cached = fields_.get<1>();
        if (!cached) {
            auto value = metric::SQLMetricMapLease::acquire(custom_metrics());
            cached = catalyst::qualify_native(std::move(value));
        }
        return cached->get().get();
    }
    void Trace(cppgc::Visitor *visitor) const override {
        Shape::Trace(visitor);
        fields_.Trace(visitor);
    }
protected:
    V2TableWriteExec(PlanningOwnerAccess &access, GCBase &&base, PreparedSession session) noexcept
        : Shape(access, session, std::move(base)), fields_(std::make_tuple(StoredProgress{}, std::optional<MetricLease>{})) {}
    // Source protected val: immutable empty value by default. Overrides observe
    // the concrete node's prepared readonly metric field, never a second cache.
    virtual metric::SQLMetricMap custom_metrics() const { return {}; }
    virtual CollectedPlanResult::Ptr write_with_v2(catalyst::connector::BatchWrite::Ptr) const {
        throw std::logic_error("V2TableWriteExec.writeWithV2 is definition-only");
    }
private:
    mutable Fields fields_;
};
} // namespace lemo::execution::datasources::v2
