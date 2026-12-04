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
class GenerateExec final : public CodegenSupportNode<UnaryExecNode> {
    using Shape = CodegenSupportNode<UnaryExecNode>;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Generator>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<bool>::Stored;
    using Field3 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { GCBase base; Fields fields; cppgc::Member<const QueryExecutionSession> metric_session; };
    friend struct catalyst::NodeFactory<GenerateExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::Generator> generator,
            std::vector<PlanningBorrow<const catalyst::Attribute>> required_child_output,
            bool outer,
            std::vector<PlanningBorrow<const catalyst::Attribute>> generator_output,
            Ptr child) {
        if (!generator) throw std::invalid_argument("GenerateExec requires generator");
        for (auto v : required_child_output) if (!v) throw std::invalid_argument("GenerateExec has null required_child_output element");
        for (auto v : generator_output) if (!v) throw std::invalid_argument("GenerateExec has null generator_output element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::Generator>>::store(access, generator),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, required_child_output),
            catalyst::FieldCodec<bool>::store(access, outer),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, generator_output))), access.member(QueryExecutionSession::active_session())};
    }
public:
    GenerateExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)), metrics_(std::make_tuple(args.metric_session, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    PlanningBorrow<const catalyst::Generator> generator() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> required_child_output() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    bool outer() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> generator_output() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "Generate"; }
    std::string arg_string(int32_t max_fields) const override {
        return "generator=" + batch_pp_detail::describe(generator(), max_fields) + ", " +
            "required_child_output=" + batch_pp_detail::describe(required_child_output(), max_fields) + ", " +
            "outer=" + batch_pp_detail::describe(outer(), max_fields) + ", " +
            "generator_output=" + batch_pp_detail::describe(generator_output(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"generator", batch_pp_detail::json(generator())},
            {"requiredChildOutput", batch_pp_detail::json(required_child_output())},
            {"outer", batch_pp_detail::json(outer())},
            {"generatorOutput", batch_pp_detail::json(generator_output())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); visitor->Trace(native_observation_); }
    metric::SQLMetricMap metrics() const override {
        if (native_observation_) return catalyst::CurrentAccess::get().local(native_observation_)->metrics();
        auto &cached = metrics_.get<1>();
        if (!cached) {
            auto session = catalyst::CurrentAccess::get().local(metrics_.get<0>());
            if (!session) throw std::logic_error("GenerateExec metrics require their captured Session");
            auto context = session->spark_context();
            if (!context) throw std::logic_error("GenerateExec metrics require an actual SparkContext");
            metric::SQLMetricMap map{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
            cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(map)));
        }
        return cached->get().get();
    }
    // Native views share the actual source metric, unlike ordinary PP copies.
    PlanningBorrow<const GenerateExec> with_native_input(Ptr) const;
    metric::SQLMetric::Ptr native_output_rows_metric(const std::shared_ptr<SparkContext> &expected_context = {}) const;

    InputRDDs input_rdds() const override {
        auto role = catalyst::CurrentAccess::get().cast<const CodegenSupport>(child());
        if (!role) throw std::logic_error("GenerateExec child has no codegen role");
        return role->input_rdds();
    }
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override {
        throw std::logic_error("GenerateExec doConsume is definition-only; local computation belongs to DuckDB");
    }

    Attributes output() const override {
        auto result = required_child_output(); auto generated = generator_output();
        result.insert(result.end(), generated.begin(), generated.end()); return result;
    }
    catalyst::AttributeSet produced_attributes() const override {
        const auto attributes = generator_output();
        return catalyst::AttributeSet::from_expressions(Expressions(attributes.begin(), attributes.end()));
    }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    bool need_copy_result() const override { return true; }

protected:
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(metrics_.get<0>());
    }
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(generator(), required_child_output(), generator_output()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("GenerateExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<GenerateExec>::make(access, generator(), required_child_output(), outer(), generator_output(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto generator_new = rewrite.rewrite(generator());
        auto required_child_output_new = rewrite.rewrite(required_child_output());
        auto generator_output_new = rewrite.rewrite(generator_output());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<GenerateExec>::make(access, generator_new, required_child_output_new, outer(), generator_output_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const GenerateExec &>(plan);
        return batch_pp_detail::same(generator(), other.generator()) && batch_pp_detail::same(required_child_output(), other.required_child_output()) && batch_pp_detail::same(outer(), other.outer()) && batch_pp_detail::same(generator_output(), other.generator_output());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(generator());
        hash = hash * 31U + batch_pp_detail::hash(required_child_output());
        hash = hash * 31U + batch_pp_detail::hash(outer());
        hash = hash * 31U + batch_pp_detail::hash(generator_output());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &context) const override {
        auto access = catalyst::CurrentAccess::get();
        auto role = access.cast<const CodegenSupport>(child());
        if (!role) throw std::logic_error("GenerateExec child has no codegen role");
        return role->produce(context, access.cast<const CodegenSupport>(self()));
    }
private:
    mutable cppgc::Member<const GenerateExec> native_observation_;
    Fields fields_;

    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
}
