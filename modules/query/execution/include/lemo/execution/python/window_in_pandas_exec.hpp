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
// Spark 4.0.1 WindowInPandasExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/window/window_exec_base.hpp"
#include "lemo/execution/python/python_sql_metrics.hpp"
namespace lemo::execution::python {
class WindowInPandasExec final : public PythonSQLMetricsNode<window::WindowExecBase> {
    using Shape = PythonSQLMetricsNode<window::WindowExecBase>;
    using StoredNamed = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<StoredNamed, StoredExpressions, StoredOrdering>;
    struct GCArgs { GCBase base; Stored fields; PreparedPythonMetrics metrics; };
    struct CopyMetrics { PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<WindowInPandasExec>;
    static GCArgs prepare(PlanningOwnerAccess &, NamedList, Expressions, catalyst::SortOrder::Ordering, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, NamedList, Expressions, catalyst::SortOrder::Ordering, Ptr, CopyMetrics);
public:
    WindowInPandasExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
    NamedList window_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredNamed>::read(access, std::get<0>(fields_.get<0>()));
    }
    Expressions partition_spec() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredExpressions>::read(access, std::get<1>(fields_.get<0>()));
    }
    catalyst::SortOrder::Ordering order_spec() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOrdering>::read(access, std::get<2>(fields_.get<0>()));
    }
    bool require_all_cluster_keys_for_distribution() const override;
    metric::SQLMetricMap metrics() const override;
    std::string node_name() const override { return "WindowInPandas"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25) + "," + child()->as_code(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<Stored> fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_{
        std::tuple<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>>{}};
};
} // namespace lemo::execution::python
