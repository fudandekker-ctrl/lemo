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
// Spark 4.0.1 AggregateInPandasExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/python/python_sql_metrics.hpp"
#include "lemo/catalyst/expressions/python_udaf.hpp"
namespace lemo::execution::python {
class AggregateInPandasExec final : public PythonSQLMetricsNode<UnaryExecNode> {
    using Shape = PythonSQLMetricsNode<UnaryExecNode>;
public:
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
    using Distributions = std::vector<PlanningBorrow<const catalyst::Distribution>>;
    using Orderings = std::vector<catalyst::SortOrder::Ordering>;
    using Aggregates = std::vector<PlanningBorrow<const catalyst::AggregateExpression>>;
    using Functions = std::vector<PlanningBorrow<const catalyst::PythonUDAF>>;
private:
    using StoredNamed = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using StoredAggregates = std::vector<cppgc::Member<const catalyst::AggregateExpression>>;
    using StoredFunctions = std::vector<cppgc::Member<const catalyst::PythonUDAF>>;
    using StoredAttrs = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredOption = std::optional<cppgc::Member<const catalyst::NamedExpression>>;
    using Fields = catalyst::PlanningFields<StoredNamed, StoredAggregates, StoredNamed, StoredAttrs, StoredOption, StoredNamed, StoredFunctions>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    struct CopyMetrics { PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<AggregateInPandasExec>;
    static GCArgs prepare(PlanningOwnerAccess &, NamedList, Aggregates, NamedList, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, NamedList, Aggregates, NamedList, Ptr, CopyMetrics);
public:
    AggregateInPandasExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    NamedList grouping_expressions() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredNamed>::read(access, fields_.get<0>()); }
    Aggregates agg_expressions() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAggregates>::read(access, fields_.get<1>()); }
    NamedList result_expressions() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredNamed>::read(access, fields_.get<2>()); }
    Attributes output() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttrs>::read(access, fields_.get<3>()); }
    std::optional<PlanningBorrow<const catalyst::NamedExpression>> session_window_option() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOption>::read(access, fields_.get<4>());
    }
    NamedList grouping_without_session_expressions() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredNamed>::read(access, fields_.get<5>()); }
    Functions udf_expressions() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredFunctions>::read(access, fields_.get<6>()); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::AttributeSet produced_attributes() const override {
        const auto attributes = output();
        return catalyst::AttributeSet::from_expressions({attributes.begin(), attributes.end()});
    }
    Distributions required_child_distribution() const override;
    Orderings required_child_ordering() const override;
    std::string node_name() const override { return "AggregateInPandas"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25) + ',' + child()->as_code(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    const Fields fields_;
};
} // namespace lemo::execution::python
