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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"

namespace cspark::catalyst {
enum class NativeMapFunctionKind { Sort, FromArrays };
class NativeMapFunctionDefinition : public NativeScalarFunction {
protected:
    explicit NativeMapFunctionDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual NativeMapFunctionKind kind() const = 0;
};
class MapSort final : public InputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeMapFunctionDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<MapSort>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr base, execution::PlanningBorrow<const NativeMapFunctionDefinition> definition = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(base)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(definition)))}};
    }
public:
    using Definition = execution::PlanningBorrow<const NativeMapFunctionDefinition>;
    MapSort(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputTypesExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr base() const { return child(); }
    execution::PlanningBorrow<const NativeMapFunctionDefinition> definition() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input(); }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "MapSort"; }
    std::string pretty_name() const override { return "map_sort"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<MapSort>::make(access, children.at(0), definition()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return definition() ? definition()->hash_code() : 0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { InputTypesExpression<UnaryExpression>::Trace(v); fields_.Trace(v); }
};
class MapFromArrays final : public InputTypesExpression<BinaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeMapFunctionDefinition>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<MapFromArrays>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, execution::PlanningBorrow<const NativeMapFunctionDefinition> definition = {}) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(left), std::move(right)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(definition)))}};
    }
public:
    using Definition = execution::PlanningBorrow<const NativeMapFunctionDefinition>;
    MapFromArrays(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputTypesExpression<BinaryExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    execution::PlanningBorrow<const NativeMapFunctionDefinition> definition() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input(); }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "MapFromArrays"; }
    std::string pretty_name() const override { return "map_from_arrays"; }
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<MapFromArrays>::make(access, children.at(0), children.at(1), definition()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return definition() ? definition()->hash_code() : 0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { InputTypesExpression<BinaryExpression>::Trace(v); fields_.Trace(v); }
};
// Query-owned native type semantics and expression construction. The decision
// covers the whole annotated type: native ordered MAP must not be normalized
// using Spark's unordered-MAP equivalence. Unknown domains must throw.
class MapSortBackend : public execution::PlanningHeapObject {
protected:
    explicit MapSortBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~MapSortBackend() = default;
    virtual bool requires_map_sort(const AnnotatedType &) const = 0;
    virtual Expression::Ptr map_sort(Expression::Ptr) const = 0;
    virtual Expression::Ptr map_from_arrays(Expression::Ptr keys, Expression::Ptr values) const = 0;
    virtual Expression::Ptr create_struct(Expression::Children name_value_pairs) const = 0;
};
} // namespace cspark::catalyst
