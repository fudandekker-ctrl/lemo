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
#include "lemo/execution/datasources/v2/v2_table_write_exec.hpp"
#include "lemo/execution/unit_function0.hpp"
#include "lemo/catalyst/connector/metric/custom_metric.hpp"
namespace lemo::execution::datasources::v2 {
class WriteToDataSourceV2Exec final : public V2TableWriteExec {
    using Shape = V2TableWriteExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::connector::BatchWrite>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::Stored;
    using Field2 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::connector::CustomMetric>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2>;
    struct GCArgs { GCBase base; Fields fields; PreparedSession session; catalyst::QualifiedNative<metric::SQLMetricMapLease> custom_metrics; };
    friend struct catalyst::NodeFactory<WriteToDataSourceV2Exec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            QueryExecutionSession::Ptr session,
            PlanningBorrow<const catalyst::connector::BatchWrite> batch_write,
            PlanningBorrow<const UnitFunction0> refresh_cache,
            std::vector<PlanningBorrow<const catalyst::connector::CustomMetric>> write_metrics,
            Ptr child) {
        if (!batch_write) throw std::invalid_argument("WriteToDataSourceV2Exec requires batch_write");
        if (!refresh_cache) throw std::invalid_argument("WriteToDataSourceV2Exec requires refresh_cache");
        for (auto v : write_metrics) if (!v) throw std::invalid_argument("WriteToDataSourceV2Exec has null write_metrics element");
        if (!session) throw std::invalid_argument("WriteToDataSourceV2Exec requires Session");
        auto base = prepare_base(access, child);

        metric::SQLMetricMap custom;
        for (auto custom_metric : write_metrics) {
            const auto name = custom_metric->name();
            auto context = session->spark_context();
            if (!context) throw std::logic_error("WriteToDataSourceV2Exec custom metrics require SparkContext");
            custom.insert_or_assign(name, metric::SQLMetrics::create_v2_custom_metric(*context, *custom_metric));
        }
        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::connector::BatchWrite>>::store(access, batch_write),
            catalyst::FieldCodec<PlanningBorrow<const UnitFunction0>>::store(access, refresh_cache),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::connector::CustomMetric>>>::store(access, write_metrics))), prepare_session(access, session),
            catalyst::qualify_native(metric::SQLMetricMapLease::acquire(custom))};
    }
public:
    WriteToDataSourceV2Exec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), args.session), fields_(std::move(args.fields)), custom_metrics_(std::make_tuple(std::move(args.custom_metrics))) {}
    PlanningBorrow<const catalyst::connector::BatchWrite> batch_write() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const UnitFunction0> refresh_cache() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    std::vector<PlanningBorrow<const catalyst::connector::CustomMetric>> write_metrics() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "WriteToDataSourceV2"; }
    std::string arg_string(int32_t max_fields) const override {
        return "batch_write=" + batch_pp_detail::describe(batch_write(), max_fields) + ", " +
            "refresh_cache=" + batch_pp_detail::describe(refresh_cache(), max_fields) + ", " +
            "query=" + batch_pp_detail::describe(query(), max_fields) + ", " +
            "write_metrics=" + batch_pp_detail::describe(write_metrics(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"batchWrite", batch_pp_detail::json(batch_write())},
            {"refreshCache", batch_pp_detail::json(refresh_cache())},
            {"query", batch_pp_detail::json(query())},
            {"writeMetrics", batch_pp_detail::json(write_metrics())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); custom_metrics_.Trace(visitor); }

    Ptr query() const override { return UnaryExecNode::child(); }
    metric::SQLMetricMap custom_metrics() const override { return custom_metrics_.get<0>().get().get(); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("WriteToDataSourceV2Exec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<WriteToDataSourceV2Exec>::make(access, session(), batch_write(), refresh_cache(), write_metrics(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("WriteToDataSourceV2Exec has no expression fields");
        return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const WriteToDataSourceV2Exec &>(plan);
        return batch_pp_detail::same(batch_write(), other.batch_write()) && batch_pp_detail::same(refresh_cache(), other.refresh_cache()) && batch_pp_detail::same(write_metrics(), other.write_metrics());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(batch_write());
        hash = hash * 31U + batch_pp_detail::hash(refresh_cache());
        hash = hash * 31U + batch_pp_detail::hash(write_metrics());
        return hash;
    }
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;
    const catalyst::PlanningFields<catalyst::QualifiedNative<metric::SQLMetricMapLease>> custom_metrics_;
};
}
