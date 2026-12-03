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
#include "lemo/catalyst/plans/logical/r_object_descriptions.hpp"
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
class MapPartitionsInRWithArrowExec final : public UnaryExecNode {
    using Shape = UnaryExecNode;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RBroadcastArrayDescription>>::Stored;
    using Field3 = catalyst::QualifiedNative<catalyst::PlanSchema>;
    using Field4 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3, Field4>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<MapPartitionsInRWithArrowExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::RByteArrayDescription> func,
            PlanningBorrow<const catalyst::RByteArrayDescription> package_names,
            PlanningBorrow<const catalyst::RBroadcastArrayDescription> broadcast_vars,
            catalyst::PlanSchema input_schema,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            Ptr child) {
        if (!func) throw std::invalid_argument("MapPartitionsInRWithArrowExec requires func");
        if (!package_names) throw std::invalid_argument("MapPartitionsInRWithArrowExec requires package_names");
        if (!broadcast_vars) throw std::invalid_argument("MapPartitionsInRWithArrowExec requires broadcast_vars");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("MapPartitionsInRWithArrowExec has null output_attributes element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::store(access, func),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::store(access, package_names),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::RBroadcastArrayDescription>>::store(access, broadcast_vars),
            catalyst::qualify_native(input_schema),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes)))};
    }
public:
    MapPartitionsInRWithArrowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::RByteArrayDescription> func() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::RByteArrayDescription> package_names() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::RBroadcastArrayDescription> broadcast_vars() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    const catalyst::PlanSchema & input_schema() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<3>().get(); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field4>::read(access, fields_.get<4>()); }
    std::string node_name() const override { return "MapPartitionsInRWithArrow"; }
    std::string arg_string(int32_t max_fields) const override {
        return "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "package_names=" + batch_pp_detail::describe(package_names(), max_fields) + ", " +
            "broadcast_vars=" + batch_pp_detail::describe(broadcast_vars(), max_fields) + ", " +
            "input_schema=" + batch_pp_detail::describe(input_schema(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"func", batch_pp_detail::json(func())},
            {"packageNames", batch_pp_detail::json(package_names())},
            {"broadcastVars", batch_pp_detail::json(broadcast_vars())},
            {"inputSchema", batch_pp_detail::json(input_schema())},
            {"output", batch_pp_detail::json(output_attributes())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapPartitionsInRWithArrowExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapPartitionsInRWithArrowExec>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_attributes(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapPartitionsInRWithArrowExec>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_attributes_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const MapPartitionsInRWithArrowExec &>(plan);
        return batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(package_names(), other.package_names()) && batch_pp_detail::same(broadcast_vars(), other.broadcast_vars()) && batch_pp_detail::same(input_schema(), other.input_schema()) && batch_pp_detail::same(output_attributes(), other.output_attributes());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(package_names());
        hash = hash * 31U + batch_pp_detail::hash(broadcast_vars());
        hash = hash * 31U + batch_pp_detail::hash(input_schema());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("MapPartitionsInRWithArrowExec native execution is not implemented (definition-only translation)"); }
private:
    Fields fields_;

};
class FlatMapGroupsInRExec final : public ObjectProducingExecNode<UnaryExecNode> {
    using Shape = ObjectProducingExecNode<UnaryExecNode>;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RBroadcastArrayDescription>>::Stored;
    using Field3 = catalyst::QualifiedNative<catalyst::PlanSchema>;
    using Field4 = catalyst::QualifiedNative<catalyst::PlanSchema>;
    using Field5 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field6 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field7 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field8 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field9 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Attribute>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3, Field4, Field5, Field6, Field7, Field8, Field9>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<FlatMapGroupsInRExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::RByteArrayDescription> func,
            PlanningBorrow<const catalyst::RByteArrayDescription> package_names,
            PlanningBorrow<const catalyst::RBroadcastArrayDescription> broadcast_vars,
            catalyst::PlanSchema input_schema,
            catalyst::PlanSchema output_schema,
            PlanningBorrow<const catalyst::Expression> key_deserializer,
            PlanningBorrow<const catalyst::Expression> value_deserializer,
            std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes,
            std::vector<PlanningBorrow<const catalyst::Attribute>> data_attributes,
            PlanningBorrow<const catalyst::Attribute> output_obj_attr,
            Ptr child) {
        if (!func) throw std::invalid_argument("FlatMapGroupsInRExec requires func");
        if (!package_names) throw std::invalid_argument("FlatMapGroupsInRExec requires package_names");
        if (!broadcast_vars) throw std::invalid_argument("FlatMapGroupsInRExec requires broadcast_vars");
        if (!key_deserializer) throw std::invalid_argument("FlatMapGroupsInRExec requires key_deserializer");
        if (!value_deserializer) throw std::invalid_argument("FlatMapGroupsInRExec requires value_deserializer");
        for (auto v : grouping_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInRExec has null grouping_attributes element");
        for (auto v : data_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInRExec has null data_attributes element");
        if (!output_obj_attr) throw std::invalid_argument("FlatMapGroupsInRExec requires output_obj_attr");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::store(access, func),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::store(access, package_names),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::RBroadcastArrayDescription>>::store(access, broadcast_vars),
            catalyst::qualify_native(input_schema),
            catalyst::qualify_native(output_schema),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, key_deserializer),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, value_deserializer),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, grouping_attributes),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, data_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Attribute>>::store(access, output_obj_attr)))};
    }
public:
    FlatMapGroupsInRExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::RByteArrayDescription> func() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::RByteArrayDescription> package_names() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::RBroadcastArrayDescription> broadcast_vars() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    const catalyst::PlanSchema & input_schema() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<3>().get(); }
    const catalyst::PlanSchema & output_schema() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<4>().get(); }
    PlanningBorrow<const catalyst::Expression> key_deserializer() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field5>::read(access, fields_.get<5>()); }
    PlanningBorrow<const catalyst::Expression> value_deserializer() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field5>::read(access, fields_.get<6>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field7>::read(access, fields_.get<7>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> data_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field7>::read(access, fields_.get<8>()); }
    PlanningBorrow<const catalyst::Attribute> output_obj_attr() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field9>::read(access, fields_.get<9>()); }
    std::string node_name() const override { return "FlatMapGroupsInR"; }
    std::string arg_string(int32_t max_fields) const override {
        return "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "package_names=" + batch_pp_detail::describe(package_names(), max_fields) + ", " +
            "broadcast_vars=" + batch_pp_detail::describe(broadcast_vars(), max_fields) + ", " +
            "input_schema=" + batch_pp_detail::describe(input_schema(), max_fields) + ", " +
            "output_schema=" + batch_pp_detail::describe(output_schema(), max_fields) + ", " +
            "key_deserializer=" + batch_pp_detail::describe(key_deserializer(), max_fields) + ", " +
            "value_deserializer=" + batch_pp_detail::describe(value_deserializer(), max_fields) + ", " +
            "grouping_attributes=" + batch_pp_detail::describe(grouping_attributes(), max_fields) + ", " +
            "data_attributes=" + batch_pp_detail::describe(data_attributes(), max_fields) + ", " +
            "output_obj_attr=" + batch_pp_detail::describe(output_obj_attr(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"func", batch_pp_detail::json(func())},
            {"packageNames", batch_pp_detail::json(package_names())},
            {"broadcastVars", batch_pp_detail::json(broadcast_vars())},
            {"inputSchema", batch_pp_detail::json(input_schema())},
            {"outputSchema", batch_pp_detail::json(output_schema())},
            {"keyDeserializer", batch_pp_detail::json(key_deserializer())},
            {"valueDeserializer", batch_pp_detail::json(value_deserializer())},
            {"groupingAttributes", batch_pp_detail::json(grouping_attributes())},
            {"dataAttributes", batch_pp_detail::json(data_attributes())},
            {"outputObjAttr", batch_pp_detail::json(output_obj_attr())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override {
        auto access = catalyst::CurrentAccess::get();
        auto keys = grouping_attributes();
        return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, Expressions(keys.begin(), keys.end()), sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution())};
    }
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override { return {batch_pp_detail::ascending(grouping_attributes())}; }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(key_deserializer(), value_deserializer(), grouping_attributes(), data_attributes(), output_obj_attr()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("FlatMapGroupsInRExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInRExec>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_schema(), key_deserializer(), value_deserializer(), grouping_attributes(), data_attributes(), output_obj_attr(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto key_deserializer_new = rewrite.rewrite(key_deserializer());
        auto value_deserializer_new = rewrite.rewrite(value_deserializer());
        auto grouping_attributes_new = rewrite.rewrite(grouping_attributes());
        auto data_attributes_new = rewrite.rewrite(data_attributes());
        auto output_obj_attr_new = rewrite.rewrite(output_obj_attr());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInRExec>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_schema(), key_deserializer_new, value_deserializer_new, grouping_attributes_new, data_attributes_new, output_obj_attr_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const FlatMapGroupsInRExec &>(plan);
        return batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(package_names(), other.package_names()) && batch_pp_detail::same(broadcast_vars(), other.broadcast_vars()) && batch_pp_detail::same(input_schema(), other.input_schema()) && batch_pp_detail::same(output_schema(), other.output_schema()) && batch_pp_detail::same(key_deserializer(), other.key_deserializer()) && batch_pp_detail::same(value_deserializer(), other.value_deserializer()) && batch_pp_detail::same(grouping_attributes(), other.grouping_attributes()) && batch_pp_detail::same(data_attributes(), other.data_attributes()) && batch_pp_detail::same(output_obj_attr(), other.output_obj_attr());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(package_names());
        hash = hash * 31U + batch_pp_detail::hash(broadcast_vars());
        hash = hash * 31U + batch_pp_detail::hash(input_schema());
        hash = hash * 31U + batch_pp_detail::hash(output_schema());
        hash = hash * 31U + batch_pp_detail::hash(key_deserializer());
        hash = hash * 31U + batch_pp_detail::hash(value_deserializer());
        hash = hash * 31U + batch_pp_detail::hash(grouping_attributes());
        hash = hash * 31U + batch_pp_detail::hash(data_attributes());
        hash = hash * 31U + batch_pp_detail::hash(output_obj_attr());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("FlatMapGroupsInRExec native execution is not implemented (definition-only translation)"); }
private:
    Fields fields_;

};
class FlatMapGroupsInRWithArrowExec final : public UnaryExecNode {
    using Shape = UnaryExecNode;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::RBroadcastArrayDescription>>::Stored;
    using Field3 = catalyst::QualifiedNative<catalyst::PlanSchema>;
    using Field4 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field5 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field6 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3, Field4, Field5, Field6>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<FlatMapGroupsInRWithArrowExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::RByteArrayDescription> func,
            PlanningBorrow<const catalyst::RByteArrayDescription> package_names,
            PlanningBorrow<const catalyst::RBroadcastArrayDescription> broadcast_vars,
            catalyst::PlanSchema input_schema,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            PlanningBorrow<const catalyst::Expression> key_deserializer,
            std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes,
            Ptr child) {
        if (!func) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec requires func");
        if (!package_names) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec requires package_names");
        if (!broadcast_vars) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec requires broadcast_vars");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec has null output_attributes element");
        if (!key_deserializer) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec requires key_deserializer");
        for (auto v : grouping_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec has null grouping_attributes element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::store(access, func),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::RByteArrayDescription>>::store(access, package_names),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::RBroadcastArrayDescription>>::store(access, broadcast_vars),
            catalyst::qualify_native(input_schema),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, key_deserializer),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, grouping_attributes)))};
    }
public:
    FlatMapGroupsInRWithArrowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::RByteArrayDescription> func() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::RByteArrayDescription> package_names() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::RBroadcastArrayDescription> broadcast_vars() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    const catalyst::PlanSchema & input_schema() const { auto access = catalyst::CurrentAccess::get(); return fields_.get<3>().get(); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field4>::read(access, fields_.get<4>()); }
    PlanningBorrow<const catalyst::Expression> key_deserializer() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field5>::read(access, fields_.get<5>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field4>::read(access, fields_.get<6>()); }
    std::string node_name() const override { return "FlatMapGroupsInRWithArrow"; }
    std::string arg_string(int32_t max_fields) const override {
        return "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "package_names=" + batch_pp_detail::describe(package_names(), max_fields) + ", " +
            "broadcast_vars=" + batch_pp_detail::describe(broadcast_vars(), max_fields) + ", " +
            "input_schema=" + batch_pp_detail::describe(input_schema(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields) + ", " +
            "key_deserializer=" + batch_pp_detail::describe(key_deserializer(), max_fields) + ", " +
            "grouping_attributes=" + batch_pp_detail::describe(grouping_attributes(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"func", batch_pp_detail::json(func())},
            {"packageNames", batch_pp_detail::json(package_names())},
            {"broadcastVars", batch_pp_detail::json(broadcast_vars())},
            {"inputSchema", batch_pp_detail::json(input_schema())},
            {"output", batch_pp_detail::json(output_attributes())},
            {"keyDeserializer", batch_pp_detail::json(key_deserializer())},
            {"groupingAttributes", batch_pp_detail::json(grouping_attributes())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override {
        auto access = catalyst::CurrentAccess::get();
        auto keys = grouping_attributes();
        return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, Expressions(keys.begin(), keys.end()), sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution())};
    }
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override { return {batch_pp_detail::ascending(grouping_attributes())}; }
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(output_attributes(), key_deserializer(), grouping_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("FlatMapGroupsInRWithArrowExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInRWithArrowExec>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_attributes(), key_deserializer(), grouping_attributes(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        auto key_deserializer_new = rewrite.rewrite(key_deserializer());
        auto grouping_attributes_new = rewrite.rewrite(grouping_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInRWithArrowExec>::make(access, func(), package_names(), broadcast_vars(), input_schema(), output_attributes_new, key_deserializer_new, grouping_attributes_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const FlatMapGroupsInRWithArrowExec &>(plan);
        return batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(package_names(), other.package_names()) && batch_pp_detail::same(broadcast_vars(), other.broadcast_vars()) && batch_pp_detail::same(input_schema(), other.input_schema()) && batch_pp_detail::same(output_attributes(), other.output_attributes()) && batch_pp_detail::same(key_deserializer(), other.key_deserializer()) && batch_pp_detail::same(grouping_attributes(), other.grouping_attributes());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(package_names());
        hash = hash * 31U + batch_pp_detail::hash(broadcast_vars());
        hash = hash * 31U + batch_pp_detail::hash(input_schema());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        hash = hash * 31U + batch_pp_detail::hash(key_deserializer());
        hash = hash * 31U + batch_pp_detail::hash(grouping_attributes());
        return hash;
    }
    PlanningRDD::Ptr do_execute() const override { throw std::logic_error("FlatMapGroupsInRWithArrowExec native execution is not implemented (definition-only translation)"); }
private:
    Fields fields_;

};
} // namespace lemo::execution
