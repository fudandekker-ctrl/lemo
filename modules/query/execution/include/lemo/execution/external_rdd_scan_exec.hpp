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
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/data_source_scan_exec.hpp"
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/execution/datasources/v2/pushed_down_operators.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
namespace lemo::execution {
class ExternalRDDScanExec final : public ObjectProducingExecNode<LeafExecNode> {
    using Shape = ObjectProducingExecNode<LeafExecNode>;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Attribute>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const ExternalObjectRDDDescription>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1>;
    struct GCArgs { GCBase base; Fields fields; cppgc::Member<const QueryExecutionSession> metric_session; };
    friend struct catalyst::NodeFactory<ExternalRDDScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::Attribute> output_obj_attr,
            PlanningBorrow<const ExternalObjectRDDDescription> rdd) {
        if (!output_obj_attr) throw std::invalid_argument("ExternalRDDScanExec requires output_obj_attr");
        if (!rdd) throw std::invalid_argument("ExternalRDDScanExec requires rdd");
        auto base = prepare_base(access);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::Attribute>>::store(access, output_obj_attr),
            catalyst::FieldCodec<PlanningBorrow<const ExternalObjectRDDDescription>>::store(access, rdd))), access.member(QueryExecutionSession::active_session())};
    }
public:
    ExternalRDDScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)), metrics_(std::make_tuple(args.metric_session, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    PlanningBorrow<const catalyst::Attribute> output_obj_attr() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const ExternalObjectRDDDescription> rdd() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    std::string node_name() const override {
        const auto name = rdd()->name();
        return "Scan" + (name ? " " + *name : "");
    }
    std::string arg_string(int32_t max_fields) const override {
        return "output_obj_attr=" + batch_pp_detail::describe(output_obj_attr(), max_fields) + ", " +
            "rdd=" + batch_pp_detail::describe(rdd(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"outputObjAttr", batch_pp_detail::json(output_obj_attr())},
            {"rdd", batch_pp_detail::json(rdd())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
    metric::SQLMetricMap metrics() const override {
        auto &cached = metrics_.get<1>();
        if (!cached) {
            auto session = catalyst::CurrentAccess::get().local(metrics_.get<0>());
            if (!session) throw std::logic_error("ExternalRDDScanExec metrics require their captured Session");
            auto context = session->spark_context();
            if (!context) throw std::logic_error("ExternalRDDScanExec metrics require an actual SparkContext");
            metric::SQLMetricMap map{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
            cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(map)));
        }
        return cached->get().get();
    }

protected:
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(metrics_.get<0>());
    }
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_obj_attr()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("ExternalRDDScanExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ExternalRDDScanExec>::make(access, output_obj_attr(), rdd());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_obj_attr_new = rewrite.rewrite(output_obj_attr());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ExternalRDDScanExec>::make(access, output_obj_attr_new, rdd());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const ExternalRDDScanExec &>(plan);
        return batch_pp_detail::same(output_obj_attr(), other.output_obj_attr()) && batch_pp_detail::same(rdd(), other.rdd());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(output_obj_attr());
        hash = hash * 31U + batch_pp_detail::hash(rdd());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("ExternalRDDScanExec native execution is not implemented (definition-only translation)"); }
private:
    Fields fields_;

    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
}
