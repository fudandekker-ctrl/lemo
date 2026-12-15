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
#include "lemo/execution/object_consumer_exec.hpp"
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/any_function1.hpp"
namespace lemo::execution {
class MapElementsExec final : public CodegenSupportNode<ObjectProducingExecNode<ObjectConsumerExec>> {
    using Shape = CodegenSupportNode<ObjectProducingExecNode<ObjectConsumerExec>>;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const AnyFunction1>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Attribute>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<MapElementsExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const AnyFunction1> func,
            PlanningBorrow<const catalyst::Attribute> output_obj_attr,
            Ptr child) {
        if (!func) throw std::invalid_argument("MapElementsExec requires func");
        if (!output_obj_attr) throw std::invalid_argument("MapElementsExec requires output_obj_attr");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const AnyFunction1>>::store(access, func),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Attribute>>::store(access, output_obj_attr)))};
    }
public:
    MapElementsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const AnyFunction1> func() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::Attribute> output_obj_attr() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    std::string node_name() const override { return "MapElements"; }
    std::string arg_string(int32_t max_fields) const override {
        return "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_obj_attr=" + batch_pp_detail::describe(output_obj_attr(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"func", batch_pp_detail::json(func())},
            {"outputObjAttr", batch_pp_detail::json(output_obj_attr())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    InputRDDs input_rdds() const override {
        auto role = catalyst::CurrentAccess::get().cast<const CodegenSupport>(child());
        if (!role) throw std::logic_error("MapElementsExec child has no codegen role");
        return role->input_rdds();
    }
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override {
        throw std::logic_error("MapElementsExec doConsume is definition-only; local computation belongs to DuckDB");
    }

    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_obj_attr()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapElementsExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapElementsExec>::make(access, func(), output_obj_attr(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_obj_attr_new = rewrite.rewrite(output_obj_attr());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapElementsExec>::make(access, func(), output_obj_attr_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const MapElementsExec &>(plan);
        return batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_obj_attr(), other.output_obj_attr());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_obj_attr());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("MapElementsExec native execution is not implemented (definition-only translation)"); }
    std::string do_produce(Context &context) const override {
        auto access = catalyst::CurrentAccess::get();
        auto role = access.cast<const CodegenSupport>(child());
        if (!role) throw std::logic_error("MapElementsExec child has no codegen role");
        return role->produce(context, access.cast<const CodegenSupport>(self()));
    }
private:
    Fields fields_;

};



} // namespace lemo::execution
