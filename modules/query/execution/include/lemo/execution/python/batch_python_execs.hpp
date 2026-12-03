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
#include "lemo/execution/python/batch_python_exec_base.hpp"
namespace lemo::execution::python {
class MapInPandasExec final : public MapInBatchExec {
    using Shape = MapInBatchExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<bool>::Stored;
    using Field3 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::ResourceProfileDescription>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<MapInPandasExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::Expression> func,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            bool is_barrier,
            PlanningBorrow<const catalyst::ResourceProfileDescription> profile,
            Ptr child) {
        if (!func) throw std::invalid_argument("MapInPandasExec requires func");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("MapInPandasExec has null output_attributes element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, func),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes),
            catalyst::FieldCodec<bool>::store(access, is_barrier),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::ResourceProfileDescription>>::store(access, profile))), prepare_python_metrics(access)};
    }
public:
    MapInPandasExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::Expression> func() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    bool is_barrier() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    PlanningBorrow<const catalyst::ResourceProfileDescription> profile() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field3>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "MapInPandas"; }
    std::string arg_string(int32_t max_fields) const override {
        return "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields) + ", " +
            "is_barrier=" + batch_pp_detail::describe(is_barrier(), max_fields) + ", " +
            "profile=" + batch_pp_detail::describe(profile(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"func", batch_pp_detail::json(func())},
            {"output", batch_pp_detail::json(output_attributes())},
            {"isBarrier", batch_pp_detail::json(is_barrier())},
            {"profile", batch_pp_detail::json(profile())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    int32_t python_eval_type() const override { return 205; }
public:
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(func(), output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapInPandasExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapInPandasExec>::make(access, func(), output_attributes(), is_barrier(), profile(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto func_new = rewrite.rewrite(func());
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapInPandasExec>::make(access, func_new, output_attributes_new, is_barrier(), profile(), child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const MapInPandasExec &>(plan);
        return batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_attributes(), other.output_attributes()) && batch_pp_detail::same(is_barrier(), other.is_barrier()) && batch_pp_detail::same(profile(), other.profile());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        hash = hash * 31U + batch_pp_detail::hash(is_barrier());
        hash = hash * 31U + batch_pp_detail::hash(profile());
        return hash;
    }

private:
    Fields fields_;

};
class MapInArrowExec final : public MapInBatchExec {
    using Shape = MapInBatchExec;
    using Field0 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<bool>::Stored;
    using Field3 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::ResourceProfileDescription>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<MapInArrowExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            PlanningBorrow<const catalyst::Expression> func,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            bool is_barrier,
            PlanningBorrow<const catalyst::ResourceProfileDescription> profile,
            Ptr child) {
        if (!func) throw std::invalid_argument("MapInArrowExec requires func");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("MapInArrowExec has null output_attributes element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, func),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes),
            catalyst::FieldCodec<bool>::store(access, is_barrier),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::ResourceProfileDescription>>::store(access, profile))), prepare_python_metrics(access)};
    }
public:
    MapInArrowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::Expression> func() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    bool is_barrier() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    PlanningBorrow<const catalyst::ResourceProfileDescription> profile() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field3>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "MapInArrow"; }
    std::string arg_string(int32_t max_fields) const override {
        return "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields) + ", " +
            "is_barrier=" + batch_pp_detail::describe(is_barrier(), max_fields) + ", " +
            "profile=" + batch_pp_detail::describe(profile(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"func", batch_pp_detail::json(func())},
            {"output", batch_pp_detail::json(output_attributes())},
            {"isBarrier", batch_pp_detail::json(is_barrier())},
            {"profile", batch_pp_detail::json(profile())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    int32_t python_eval_type() const override { return 207; }
public:
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(func(), output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapInArrowExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapInArrowExec>::make(access, func(), output_attributes(), is_barrier(), profile(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto func_new = rewrite.rewrite(func());
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<MapInArrowExec>::make(access, func_new, output_attributes_new, is_barrier(), profile(), child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const MapInArrowExec &>(plan);
        return batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_attributes(), other.output_attributes()) && batch_pp_detail::same(is_barrier(), other.is_barrier()) && batch_pp_detail::same(profile(), other.profile());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        hash = hash * 31U + batch_pp_detail::hash(is_barrier());
        hash = hash * 31U + batch_pp_detail::hash(profile());
        return hash;
    }

private:
    Fields fields_;

};
class FlatMapGroupsInPandasExec final : public FlatMapGroupsInBatchExec {
    using Shape = FlatMapGroupsInBatchExec;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field2 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<FlatMapGroupsInPandasExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes,
            PlanningBorrow<const catalyst::Expression> func,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            Ptr child) {
        for (auto v : grouping_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInPandasExec has null grouping_attributes element");
        if (!func || !access.cast<const catalyst::PythonUDF>(func)) throw std::invalid_argument("FlatMapGroupsInPandasExec requires func");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInPandasExec has null output_attributes element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, grouping_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, func),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes))), prepare_python_metrics(access)};
    }
public:
    FlatMapGroupsInPandasExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::Expression> func() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "FlatMapGroupsInPandas"; }
    std::string arg_string(int32_t max_fields) const override {
        return "grouping_attributes=" + batch_pp_detail::describe(grouping_attributes(), max_fields) + ", " +
            "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"groupingAttributes", batch_pp_detail::json(grouping_attributes())},
            {"func", batch_pp_detail::json(func())},
            {"output", batch_pp_detail::json(output_attributes())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    int32_t python_eval_type() const override { return 201; }
public:
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(grouping_attributes(), func(), output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("FlatMapGroupsInPandasExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInPandasExec>::make(access, grouping_attributes(), func(), output_attributes(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto grouping_attributes_new = rewrite.rewrite(grouping_attributes());
        auto func_new = rewrite.rewrite(func());
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInPandasExec>::make(access, grouping_attributes_new, func_new, output_attributes_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const FlatMapGroupsInPandasExec &>(plan);
        return batch_pp_detail::same(grouping_attributes(), other.grouping_attributes()) && batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_attributes(), other.output_attributes());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(grouping_attributes());
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        return hash;
    }

private:
    Fields fields_;

};
class FlatMapGroupsInArrowExec final : public FlatMapGroupsInBatchExec {
    using Shape = FlatMapGroupsInBatchExec;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field2 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<FlatMapGroupsInArrowExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes,
            PlanningBorrow<const catalyst::Expression> func,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            Ptr child) {
        for (auto v : grouping_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInArrowExec has null grouping_attributes element");
        if (!func || !access.cast<const catalyst::PythonUDF>(func)) throw std::invalid_argument("FlatMapGroupsInArrowExec requires func");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("FlatMapGroupsInArrowExec has null output_attributes element");
        auto base = prepare_base(access, child);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, grouping_attributes),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, func),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes))), prepare_python_metrics(access)};
    }
public:
    FlatMapGroupsInArrowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> grouping_attributes() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    PlanningBorrow<const catalyst::Expression> func() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field1>::read(access, fields_.get<1>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "FlatMapGroupsInArrow"; }
    std::string arg_string(int32_t max_fields) const override {
        return "grouping_attributes=" + batch_pp_detail::describe(grouping_attributes(), max_fields) + ", " +
            "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"groupingAttributes", batch_pp_detail::json(grouping_attributes())},
            {"func", batch_pp_detail::json(func())},
            {"output", batch_pp_detail::json(output_attributes())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    int32_t python_eval_type() const override { return 209; }
    bool grouped_data_has_struct_envelope() const override { return true; }
    catalyst::PlanSchema grouped_schema(const Attributes &attributes) const override {
        auto schema = FlatMapGroupsInBatchExec::grouped_schema(attributes);
        return catalyst::PlanSchema{{catalyst::StructField{"struct", schema.data_type(), true, {},
            catalyst::TypeAnnotations::struct_type(schema.data_type(), schema.fields)}}};
    }

public:
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(grouping_attributes(), func(), output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("FlatMapGroupsInArrowExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInArrowExec>::make(access, grouping_attributes(), func(), output_attributes(), children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto grouping_attributes_new = rewrite.rewrite(grouping_attributes());
        auto func_new = rewrite.rewrite(func());
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapGroupsInArrowExec>::make(access, grouping_attributes_new, func_new, output_attributes_new, child());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const FlatMapGroupsInArrowExec &>(plan);
        return batch_pp_detail::same(grouping_attributes(), other.grouping_attributes()) && batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_attributes(), other.output_attributes());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(grouping_attributes());
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        return hash;
    }

private:
    Fields fields_;

};
class FlatMapCoGroupsInPandasExec final : public FlatMapCoGroupsInBatchExec {
    using Shape = FlatMapCoGroupsInBatchExec;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field3 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<FlatMapCoGroupsInPandasExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            std::vector<PlanningBorrow<const catalyst::Attribute>> left_group,
            std::vector<PlanningBorrow<const catalyst::Attribute>> right_group,
            PlanningBorrow<const catalyst::Expression> func,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            Ptr left,
            Ptr right) {
        for (auto v : left_group) if (!v) throw std::invalid_argument("FlatMapCoGroupsInPandasExec has null left_group element");
        for (auto v : right_group) if (!v) throw std::invalid_argument("FlatMapCoGroupsInPandasExec has null right_group element");
        if (!func || !access.cast<const catalyst::PythonUDF>(func)) throw std::invalid_argument("FlatMapCoGroupsInPandasExec requires func");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("FlatMapCoGroupsInPandasExec has null output_attributes element");
        auto base = prepare_base(access, left, right);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, left_group),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, right_group),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, func),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes))), prepare_python_metrics(access)};
    }
public:
    FlatMapCoGroupsInPandasExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> left_group() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> right_group() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::Expression> func() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "FlatMapCoGroupsInPandas"; }
    std::string arg_string(int32_t max_fields) const override {
        return "left_group=" + batch_pp_detail::describe(left_group(), max_fields) + ", " +
            "right_group=" + batch_pp_detail::describe(right_group(), max_fields) + ", " +
            "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"leftGroup", batch_pp_detail::json(left_group())},
            {"rightGroup", batch_pp_detail::json(right_group())},
            {"func", batch_pp_detail::json(func())},
            {"output", batch_pp_detail::json(output_attributes())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    int32_t python_eval_type() const override { return 206; }
public:
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(left_group(), right_group(), func(), output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("FlatMapCoGroupsInPandasExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapCoGroupsInPandasExec>::make(access, left_group(), right_group(), func(), output_attributes(), children[0], children[1]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto left_group_new = rewrite.rewrite(left_group());
        auto right_group_new = rewrite.rewrite(right_group());
        auto func_new = rewrite.rewrite(func());
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapCoGroupsInPandasExec>::make(access, left_group_new, right_group_new, func_new, output_attributes_new, left(), right());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const FlatMapCoGroupsInPandasExec &>(plan);
        return batch_pp_detail::same(left_group(), other.left_group()) && batch_pp_detail::same(right_group(), other.right_group()) && batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_attributes(), other.output_attributes());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(left_group());
        hash = hash * 31U + batch_pp_detail::hash(right_group());
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        return hash;
    }

private:
    Fields fields_;

};
class FlatMapCoGroupsInArrowExec final : public FlatMapCoGroupsInBatchExec {
    using Shape = FlatMapCoGroupsInBatchExec;
    using Field0 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field1 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Field2 = typename catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::Stored;
    using Field3 = typename catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::Stored;
    using Fields = catalyst::PlanningFields<Field0, Field1, Field2, Field3>;
    struct GCArgs { GCBase base; Fields fields; PreparedPythonMetrics metrics; };
    friend struct catalyst::NodeFactory<FlatMapCoGroupsInArrowExec>;
    static GCArgs prepare(PlanningOwnerAccess &access,
            std::vector<PlanningBorrow<const catalyst::Attribute>> left_group,
            std::vector<PlanningBorrow<const catalyst::Attribute>> right_group,
            PlanningBorrow<const catalyst::Expression> func,
            std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes,
            Ptr left,
            Ptr right) {
        for (auto v : left_group) if (!v) throw std::invalid_argument("FlatMapCoGroupsInArrowExec has null left_group element");
        for (auto v : right_group) if (!v) throw std::invalid_argument("FlatMapCoGroupsInArrowExec has null right_group element");
        if (!func || !access.cast<const catalyst::PythonUDF>(func)) throw std::invalid_argument("FlatMapCoGroupsInArrowExec requires func");
        for (auto v : output_attributes) if (!v) throw std::invalid_argument("FlatMapCoGroupsInArrowExec has null output_attributes element");
        auto base = prepare_base(access, left, right);

        return {std::move(base), Fields(std::make_tuple(catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, left_group),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, right_group),
            catalyst::FieldCodec<PlanningBorrow<const catalyst::Expression>>::store(access, func),
            catalyst::FieldCodec<std::vector<PlanningBorrow<const catalyst::Attribute>>>::store(access, output_attributes))), prepare_python_metrics(access)};
    }
public:
    FlatMapCoGroupsInArrowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.metrics), std::move(args.base)), fields_(std::move(args.fields)) {}
    std::vector<PlanningBorrow<const catalyst::Attribute>> left_group() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> right_group() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<1>()); }
    PlanningBorrow<const catalyst::Expression> func() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field2>::read(access, fields_.get<2>()); }
    std::vector<PlanningBorrow<const catalyst::Attribute>> output_attributes() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Field0>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return "FlatMapCoGroupsInArrow"; }
    std::string arg_string(int32_t max_fields) const override {
        return "left_group=" + batch_pp_detail::describe(left_group(), max_fields) + ", " +
            "right_group=" + batch_pp_detail::describe(right_group(), max_fields) + ", " +
            "func=" + batch_pp_detail::describe(func(), max_fields) + ", " +
            "output_attributes=" + batch_pp_detail::describe(output_attributes(), max_fields);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"leftGroup", batch_pp_detail::json(left_group())},
            {"rightGroup", batch_pp_detail::json(right_group())},
            {"func", batch_pp_detail::json(func())},
            {"output", batch_pp_detail::json(output_attributes())}};
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }

    Attributes output() const override { return output_attributes(); }
protected:
    int32_t python_eval_type() const override { return 210; }
public:
protected:
    Expressions expression_arguments() const override { return catalyst::collect_expression_arguments(left_group(), right_group(), func(), output_attributes()); }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("FlatMapCoGroupsInArrowExec child arity");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapCoGroupsInArrowExec>::make(access, left_group(), right_group(), func(), output_attributes(), children[0], children[1]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        catalyst::ExpressionFieldRewriter rewrite(expressions);
        auto left_group_new = rewrite.rewrite(left_group());
        auto right_group_new = rewrite.rewrite(right_group());
        auto func_new = rewrite.rewrite(func());
        auto output_attributes_new = rewrite.rewrite(output_attributes());
        rewrite.require_consumed();
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<FlatMapCoGroupsInArrowExec>::make(access, left_group_new, right_group_new, func_new, output_attributes_new, left(), right());
    }
    bool same_parameters(const SparkPlan &plan) const override {
        const auto &other = static_cast<const FlatMapCoGroupsInArrowExec &>(plan);
        return batch_pp_detail::same(left_group(), other.left_group()) && batch_pp_detail::same(right_group(), other.right_group()) && batch_pp_detail::same(func(), other.func()) && batch_pp_detail::same(output_attributes(), other.output_attributes());
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        hash = hash * 31U + batch_pp_detail::hash(left_group());
        hash = hash * 31U + batch_pp_detail::hash(right_group());
        hash = hash * 31U + batch_pp_detail::hash(func());
        hash = hash * 31U + batch_pp_detail::hash(output_attributes());
        return hash;
    }

private:
    Fields fields_;

};
} // namespace lemo::execution::python
