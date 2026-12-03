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
#include "lemo/catalyst/analysis/cast_support.hpp"
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/data_source_scan_exec.hpp"
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/execution/datasources/v2/pushed_down_operators.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
namespace lemo::execution::hive {
class HiveTableScanExec final : public LeafExecNode, public catalyst::CastSupport {
    using Shape = LeafExecNode;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::HiveTableRelation>>::Stored;
    using Field2 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Expression>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2>;
    struct GCArgs { GCBase base; Fields fields; cppgc::Member<const QueryExecutionSession> metric_session; PreparedCast cast; };
    friend struct catalyst::NodeFactory<HiveTableScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            std::vector<PlanningBorrow<const catalyst::Attribute>> requested_attributes,
            PlanningBorrow<const catalyst::HiveTableRelation> relation,
            std::vector<PlanningBorrow<const catalyst::Expression>> partition_pruning_pred,
            QueryExecutionSession::Ptr spark_session = QueryExecutionSession::active_session(),
            CastFactory cast_factory = {}) {
        for (auto v : requested_attributes) if (!v) throw std::invalid_argument("HiveTableScanExec has null requested_attributes element");
        if (!relation) throw std::invalid_argument("HiveTableScanExec requires relation");
        for (auto v : partition_pruning_pred) if (!v) throw std::invalid_argument("HiveTableScanExec has null partition_pruning_pred element");
        const auto original = relation->output();
        for (auto requested : requested_attributes) {
            const bool found = std::any_of(original.begin(), original.end(), [&](auto attribute) {
                return requested->expr_id() == attribute->expr_id();
            });
            if (!found) throw std::invalid_argument("HiveTableScanExec requested attribute is outside its relation");
        }
        auto base = prepare_base(access);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, requested_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::HiveTableRelation>>::store(access, relation),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Expression>>>::store(access, partition_pruning_pred))), access.member(spark_session), prepare_cast(access, cast_factory)};
    }
public:
    HiveTableScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), catalyst::CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)), metrics_(std::make_tuple(args.metric_session, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> requested_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::HiveTableRelation> relation() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    std::vector<PlanningBorrow<const catalyst::Expression>> partition_pruning_pred() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    QueryExecutionSession::Ptr spark_session() const { return catalyst::CurrentAccess::get().local(metrics_.get<0>()); }
    std::string node_name() const override { return "Scan hive " + relation()->table_meta().identifier.to_string(); }
    std::string arg_string(int32_t max_fields) const override {
        return "requested_attributes=" + batch_pp_detail::describe(requested_attributes(), max_fields) + ", " +
            "relation=" + batch_pp_detail::describe(relation(), max_fields) + ", " +
            "partition_pruning_pred=" + batch_pp_detail::describe(partition_pruning_pred(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"requestedAttributes", batch_pp_detail::json(requested_attributes())},
            {"relation", batch_pp_detail::json(relation())},
            {"partitionPruningPred", batch_pp_detail::json(partition_pruning_pred())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); catalyst::CastSupport::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
    metric::SQLMetricMap metrics() const override {
        auto &cached = metrics_.get<1>();
        if (!cached) {
            auto session = catalyst::CurrentAccess::get().local(metrics_.get<0>());
            if (!session) throw std::logic_error("HiveTableScanExec metrics require their captured Session");
            auto context = session->spark_context();
            if (!context) throw std::logic_error("HiveTableScanExec metrics require an actual SparkContext");
            metric::SQLMetricMap map{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
            cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(map)));
        }
        return cached->get().get();
    }

    Attributes output() const override;
    catalyst::AttributeSet produced_attributes() const override;
protected:
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(metrics_.get<0>());
    }
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(requested_attributes(), partition_pruning_pred()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("HiveTableScanExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<HiveTableScanExec>::make(access, requested_attributes(), relation(), partition_pruning_pred(), spark_session(), cast_factory());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto requested_attributes_new = rewrite.rewrite(requested_attributes());
        auto partition_pruning_pred_new = rewrite.rewrite(partition_pruning_pred());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<HiveTableScanExec>::make(access, requested_attributes_new, relation(), partition_pruning_pred_new, spark_session(), cast_factory());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const HiveTableScanExec &>(plan);
        return batch_pp_detail::same(requested_attributes(), other.requested_attributes()) && batch_pp_detail::same(relation(), other.relation()) && batch_pp_detail::same(partition_pruning_pred(), other.partition_pruning_pred());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(requested_attributes());
        hash = hash * 31U + batch_pp_detail::hash(relation());
        hash = hash * 31U + batch_pp_detail::hash(partition_pruning_pred());
        return hash;
    }
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("HiveTableScanExec native execution is not implemented (definition-only translation)"); }
private:
    Fields fields_;

    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
}
