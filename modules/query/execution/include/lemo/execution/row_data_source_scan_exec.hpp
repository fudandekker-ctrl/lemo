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
#include "lemo/execution/datasources/data_source_metrics_mixin.hpp"
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/data_source_scan_exec.hpp"
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/execution/datasources/v2/pushed_down_operators.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
namespace lemo::execution {
class RowDataSourceScanExec final : public InputRDDCodegenNode<DataSourceScanExec> {
    using Shape = InputRDDCodegenNode<DataSourceScanExec>;
    using TableIdentValue = std::optional<std::tuple<std::string, std::optional<std::string>, std::optional<std::string>>>;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = catalyst::QualifiedNative<catalyst::PlanSchema>;
    using Field2 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const sql::sources::Filter>>>::Stored;
    using Field3 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const sql::sources::Filter>>>::Stored;
    using Field4 = typename catalyst::FieldCodec<PlanningBorrow<const datasources::v2::PushedDownOperators>>::Stored;
    using Field5 = typename catalyst::FieldCodec<PlanningBorrow<const InternalRowRDDDescription>>::Stored;
    using Field6 = typename catalyst::FieldCodec<PlanningBorrow<const sql::sources::BaseRelation>>::Stored;
    using Field7 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::SparkDataStream>>::Stored;
    using Field8 = typename catalyst::FieldCodec<TableIdentValue>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3, Field4, Field5, Field6, Field7, Field8>;
    struct GCArgs { GCBase base; Fields fields; PreparedScan scan; cppgc::Member<const QueryExecutionSession> metric_session; Metadata metadata; };
    friend struct catalyst::NodeFactory<RowDataSourceScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            catalyst::PlanSchema required_schema,
            std::vector<PlanningBorrow<const sql::sources::Filter>> filters,
            std::vector<PlanningBorrow<const sql::sources::Filter>> handled_filters,
            PlanningBorrow<const datasources::v2::PushedDownOperators> pushed_down_operators,
            PlanningBorrow<const InternalRowRDDDescription> rdd,
            PlanningBorrow<const sql::sources::BaseRelation> relation,
            PlanningBorrow<const catalyst::SparkDataStream> stream,
            std::optional<catalyst::TableIdentifier> table_identifier) {
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("RowDataSourceScanExec has null output_attributes element");
        for (auto v : filters) if (!v) throw std::invalid_argument("RowDataSourceScanExec has null filters element");
        for (auto v : handled_filters) if (!v) throw std::invalid_argument("RowDataSourceScanExec has null handled_filters element");
        if (!pushed_down_operators) throw std::invalid_argument("RowDataSourceScanExec requires pushed_down_operators");
        if (!relation) throw std::invalid_argument("RowDataSourceScanExec requires relation");
        filters = normalize_filter_set(std::move(filters));
        handled_filters = normalize_filter_set(std::move(handled_filters));
        auto base = prepare_base(access);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes),
            catalyst::qualify_native(required_schema),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const sql::sources::Filter>>>::store(access, filters),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const sql::sources::Filter>>>::store(access, handled_filters),
            catalyst::FieldCodec<PlanningBorrow<const datasources::v2::PushedDownOperators>>::store(access, pushed_down_operators),
            catalyst::FieldCodec<PlanningBorrow<const InternalRowRDDDescription>>::store(access, rdd),
            catalyst::FieldCodec<PlanningBorrow<const sql::sources::BaseRelation>>::store(access, relation),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::SparkDataStream>>::store(access, stream),
            catalyst::FieldCodec<TableIdentValue>::store(access, table_identifier ? TableIdentValue(std::make_tuple(table_identifier->table, table_identifier->database, table_identifier->catalog)) : TableIdentValue{}))), prepare_scan(access, relation, table_identifier), access.member(QueryExecutionSession::active_session()), compute_metadata(required_schema, filters, handled_filters, pushed_down_operators)};
    }
public:
    RowDataSourceScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base), std::move(args.scan)), fields_(std::move(args.fields)), metrics_(std::make_tuple(args.metric_session, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})), metadata_(std::make_tuple(std::move(args.metadata))) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    const catalyst::PlanSchema & required_schema() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<1>().get(); }
    std::vector<PlanningBorrow<const sql::sources::Filter>> filters() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::vector<PlanningBorrow<const sql::sources::Filter>> handled_filters() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<3>()); }
    PlanningBorrow<const datasources::v2::PushedDownOperators> pushed_down_operators() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field4>::read(access, fields_.get<4>()); }
    PlanningBorrow<const InternalRowRDDDescription> rdd() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field5>::read(access, fields_.get<5>()); }
    PlanningBorrow<const sql::sources::BaseRelation> relation() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field6>::read(access, fields_.get<6>()); }
    PlanningBorrow<const catalyst::SparkDataStream> stream() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field7>::read(access, fields_.get<7>()); }
    std::optional<catalyst::TableIdentifier> table_identifier() const override {
        auto access = catalyst::CurrentAccess::get();
        auto value = catalyst::FieldRead<Field8>::read(access, fields_.get<8>());
        if (!value) return {};
        return catalyst::TableIdentifier(std::get<0>(*value), std::get<1>(*value), std::get<2>(*value));
    }
    std::string arg_string(int32_t max_fields) const override {
        return "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields) + ", " +
            "required_schema=" + batch_pp_detail::describe(required_schema(), max_fields) + ", " +
            "filters=" + batch_pp_detail::describe(filters(), max_fields) + ", " +
            "handled_filters=" + batch_pp_detail::describe(handled_filters(), max_fields) + ", " +
            "pushed_down_operators=" + batch_pp_detail::describe(pushed_down_operators(), max_fields) + ", " +
            "rdd=" + batch_pp_detail::describe(rdd(), max_fields) + ", " +
            "relation=" + batch_pp_detail::describe(relation(), max_fields) + ", " +
            "stream=" + batch_pp_detail::describe(stream(), max_fields) + ", " +
            "table_identifier=" + batch_pp_detail::describe(table_identifier(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"output", batch_pp_detail::json(output_attributes())},
            {"requiredSchema", batch_pp_detail::json(required_schema())},
            {"filters", batch_pp_detail::json(filters())},
            {"handledFilters", batch_pp_detail::json(handled_filters())},
            {"pushedDownOperators", batch_pp_detail::json(pushed_down_operators())},
            {"rdd", batch_pp_detail::json(rdd())},
            {"relation", batch_pp_detail::json(relation())},
            {"stream", batch_pp_detail::json(stream())},
            {"tableIdentifier", batch_pp_detail::json(table_identifier())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); metadata_.Trace(visitor); }
    metric::SQLMetricMap metrics() const override {
        auto &cached = metrics_.get<1>();
        if (!cached) {
            auto session = catalyst::CurrentAccess::get().local(metrics_.get<0>());
            if (!session) throw std::logic_error("RowDataSourceScanExec metrics require their captured Session");
            auto context = session->spark_context();
            if (!context) throw std::logic_error("RowDataSourceScanExec metrics require an actual SparkContext");
            metric::SQLMetricMap map{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
            auto access = catalyst::CurrentAccess::get();
            if (auto supplied = access.cast<const datasources::DataSourceMetricsMixin>(rdd()))
                for (const auto &entry : supplied->get_metrics()) map.insert_or_assign(entry.first, entry.second);
            cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(map)));
        }
        return cached->get().get();
    }

    Attributes output() const override { return output_attributes(); }
    PlanningBorrow<const catalyst::SparkDataStream> get_stream() const override { return stream(); }
    InputRDDs input_rdds() const override { return {input_rdd()}; }
    PlanningRDD::Ptr input_rdd() const override {
        throw std::logic_error("RowDataSourceScanExec native V1 RDD provider is not installed");
    }
protected:
    bool create_unsafe_projection() const override { return true; }
    Metadata metadata() const override { return metadata_.get<0>(); }
    Ptr do_canonicalize() const override;
public:

protected:
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(metrics_.get<0>());
    }
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 0) throw std::invalid_argument("RowDataSourceScanExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<RowDataSourceScanExec>::make(access, output_attributes(), required_schema(), filters(), handled_filters(), pushed_down_operators(), rdd(), relation(), stream(), table_identifier());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<RowDataSourceScanExec>::make(access, output_attributes_new, required_schema(), filters(), handled_filters(), pushed_down_operators(), rdd(), relation(), stream(), table_identifier());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const RowDataSourceScanExec &>(plan);
        return batch_pp_detail::same(output_attributes(), other.output_attributes()) && batch_pp_detail::same(required_schema(), other.required_schema()) && same_filter_set(filters(), other.filters()) && same_filter_set(handled_filters(), other.handled_filters()) && batch_pp_detail::same(pushed_down_operators(), other.pushed_down_operators()) && batch_pp_detail::same(rdd(), other.rdd()) && batch_pp_detail::same(relation(), other.relation()) && batch_pp_detail::same(stream(), other.stream()) && batch_pp_detail::same(table_identifier(), other.table_identifier());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        hash = hash * 31U + batch_pp_detail::hash(required_schema());
        hash = hash * 31U + hash_filter_set(filters());
        hash = hash * 31U + hash_filter_set(handled_filters());
        hash = hash * 31U + batch_pp_detail::hash(pushed_down_operators());
        hash = hash * 31U + batch_pp_detail::hash(rdd());
        hash = hash * 31U + batch_pp_detail::hash(relation());
        hash = hash * 31U + batch_pp_detail::hash(stream());
        hash = hash * 31U + batch_pp_detail::hash(table_identifier());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("RowDataSourceScanExec native execution is not implemented (definition-only translation)"); }
private:
    using Filters = std::vector<sql::sources::Filter::Ptr>;
    static bool same_filter_set(const Filters &, const Filters &);
    static size_t hash_filter_set(const Filters &);
    static Filters normalize_filter_set(Filters);
    static Metadata compute_metadata(const catalyst::PlanSchema &, const Filters &, const Filters &,
        datasources::v2::PushedDownOperators::Ptr);
    const catalyst::PlanningFields<Metadata> metadata_;
    Fields fields_;

    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
}
