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
// Spark 4.0.1 PythonSQLMetrics.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include <type_traits>
namespace lemo::execution::python {
template<class Base> class PythonSQLMetricsNode;
// Source self: SparkPlan is a self-type constraint, not a second plan parent.
class PythonSQLMetrics {
public:
    using Descriptions = std::map<std::string, std::string>;
    virtual ~PythonSQLMetrics() = default;
    static const Descriptions &python_size_metrics_desc();
    static const Descriptions &python_timing_metrics_desc();
    static const Descriptions &python_other_metrics_desc();
    virtual metric::SQLMetricMap metrics() const { return python_metrics(); }
protected:
    struct PreparedPythonMetrics {
        cppgc::Member<const QueryExecutionSession> session;
        catalyst::QualifiedNative<metric::SQLMetricMapLease> metrics;
    };
    static PreparedPythonMetrics prepare_python_metrics(PlanningOwnerAccess &);
    static PreparedPythonMetrics prepare_python_metrics(PlanningOwnerAccess &, PlanningBorrow<const QueryExecutionSession>);
    // A value getter: implementations retain the eagerly prepared metric cells.
    virtual metric::SQLMetricMap python_metrics() const = 0;
private:
    PythonSQLMetrics() = default;
    PythonSQLMetrics(const PythonSQLMetrics &) = delete;
    PythonSQLMetrics &operator=(const PythonSQLMetrics &) = delete;
    template<class Base> friend class PythonSQLMetricsNode;
};
// Composition aid only. A concrete PP retains its original tree family and one
// SparkPlan/GC root. Derived prepare must call prepare_python_metrics eagerly.
template<class Base> class PythonSQLMetricsNode : public Base, public PythonSQLMetrics {
    static_assert(std::is_base_of_v<SparkPlan, Base>, "PythonSQLMetrics requires a SparkPlan self type");
public:
    metric::SQLMetricMap metrics() const override { return PythonSQLMetrics::metrics(); }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); python_metrics_.Trace(visitor); }
protected:
    template<class... BaseArgs>
    PythonSQLMetricsNode(PlanningOwnerAccess &access, PreparedPythonMetrics &&metrics, BaseArgs &&...base_args) noexcept
        : Base(access, std::forward<BaseArgs>(base_args)...), python_metrics_(std::make_tuple(metrics.session, std::move(metrics.metrics))) {}
    PlanningBorrow<const QueryExecutionSession> python_metrics_session() const {
        return catalyst::CurrentAccess::get().local(python_metrics_.template get<0>());
    }
    PreparedPythonMetrics prepare_python_metrics_for_copy(PlanningOwnerAccess &access) const {
        // Public makeCopy already activates the original owner; clone and
        // case-class child replacement use the actual current Session.
        return prepare_python_metrics(access);
    }
    PlanningBorrow<const QueryExecutionSession> copy_context_session() const override {
        return python_metrics_session();
    }
    metric::SQLMetricMap python_metrics() const override { return python_metrics_.template get<1>().get().get(); }
private:
    const catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>,
        catalyst::QualifiedNative<metric::SQLMetricMapLease>> python_metrics_;
};
} // namespace lemo::execution::python
