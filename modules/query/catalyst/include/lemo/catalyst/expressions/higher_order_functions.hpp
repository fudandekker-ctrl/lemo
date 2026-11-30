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
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/expects_input_types.hpp"
#include "lemo/sql/internal/sql_conf.hpp"

namespace lemo::catalyst {
class HigherOrderFunction : public InputTypesExpression<Expression> {
public:
    using ArgumentTypes = std::vector<std::pair<AnnotatedType, bool>>;
    using BindFunction = std::function<PlanningBorrow<const LambdaFunction>(const Ptr &, const ArgumentTypes &)>;
    virtual Children arguments() const = 0;
    virtual InputTypes argument_types() const = 0;
    virtual Children functions() const = 0;
    virtual InputTypes function_types() const = 0;
    InputTypes input_types() const override;
    bool nullable() const override;
    bool arguments_resolved() const;
    TypeCheckResult check_argument_data_types() const;
    bool resolved() const override;
    PlanningBorrow<const HigherOrderFunction> bind(const BindFunction &) const;
    PlanningChildrenView<const Expression> functions_for_eval() const;
    void Trace(cppgc::Visitor *v) const override { InputTypesExpression<Expression>::Trace(v); state_.Trace(v); }
protected:
    HigherOrderFunction(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : InputTypesExpression(access, std::move(origin)), state_(std::make_tuple(false, false, std::vector<cppgc::Member<const Expression>>{})) {}
    virtual PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const = 0;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::HIGH_ORDER_FUNCTION}; }
private:
    mutable std::once_flag arguments_once_, resolved_once_, functions_once_;
    mutable PlanningFields<bool, bool, std::vector<cppgc::Member<const Expression>>> state_;
};
class SimpleHigherOrderFunction : public BinaryLike<HigherOrderFunction> {
public:
    Ptr argument() const { return left(); }
    Ptr function() const { return right(); }
    Children arguments() const override { return {argument()}; }
    Children functions() const override { return {function()}; }
    virtual NativeInputType argument_type() const = 0;
    virtual NativeInputType function_type() const { return NativeInputType::any(); }
    InputTypes argument_types() const override { return {argument_type()}; }
    InputTypes function_types() const override { return {function_type()}; }
    Ptr function_for_eval() const { return functions_for_eval()[0]; }
protected:
    SimpleHigherOrderFunction(PlanningOwnerAccess &access, PreparedOrigin &&origin,
                             BinaryLike<HigherOrderFunction>::PreparedChildren &&children) noexcept
        : BinaryLike(access, std::move(origin), std::move(children)) {}
};
class ArrayBasedSimpleHigherOrderFunction : public SimpleHigherOrderFunction {
public:
    NativeInputType argument_type() const override { return NativeInputType::array(); }
protected:
    using SimpleHigherOrderFunction::SimpleHigherOrderFunction;
};
class MapBasedSimpleHigherOrderFunction : public SimpleHigherOrderFunction {
public:
    NativeInputType argument_type() const override { return NativeInputType::map(); }
protected:
    using SimpleHigherOrderFunction::SimpleHigherOrderFunction;
};
class ArrayTransform final : public ArrayBasedSimpleHigherOrderFunction {
public:
private:
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ArrayTransform>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function) {
        auto origin = capture_origin();
        auto children = BinaryLike<HigherOrderFunction>::prepare_children(access, Children{std::move(argument), std::move(function)});
        return {{std::move(origin), std::move(children)}};
    }
public:
    ArrayTransform(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ArrayBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)),
          variables_(std::make_tuple(cppgc::Member<const NamedLambdaVariable>{}, cppgc::Member<const NamedLambdaVariable>{})) {}
    void Trace(cppgc::Visitor *v) const override { ArrayBasedSimpleHigherOrderFunction::Trace(v); variables_.Trace(v); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(function()->data_type()); }
    TypeAnnotationsPtr type_annotations() const override {
        return TypeAnnotations::collection(data_type(), function()->nullable(), function()->type_annotations());
    }
    PlanningBorrow<const NamedLambdaVariable> element_variable() const;
    PlanningBorrow<const NamedLambdaVariable> index_variable() const;
    std::string node_name() const override { return "transform"; }
    std::string arg_string(int32_t fields) const override { return argument()->simple_string(fields) + ", " + function()->simple_string(fields); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    void initialize_variables() const;
    mutable std::once_flag variables_once_;
    mutable PlanningFields<cppgc::Member<const NamedLambdaVariable>, cppgc::Member<const NamedLambdaVariable>> variables_;
};
// Source higherOrderFunctions.scala; planning/binding only. DuckDB owns evaluation.
// Fixed Spark ArraySort: comparator arguments retain element NULL facts.
// The NULL-result policy is captured in the bound LP, never read by a Worker.
class ArraySort final : public ArrayBasedSimpleHigherOrderFunction {
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<ArraySort>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function, bool allow_null_result = false) {
        return {capture_origin(), BinaryLike<HigherOrderFunction>::prepare_children(access, {argument, function}), {allow_null_result}};
    }
public:
    ArraySort(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ArrayBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)),
          allow_null_result_(std::move(args.fields)) {}
    bool allow_null_comparison_result() const { return allow_null_result_.get<0>(); }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override { return argument()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return argument()->type_annotations(); }
    NativeInputType function_type() const override { return NativeInputType::exact(duckdb::LogicalType::INTEGER); }
    std::string node_name() const override { return "array_sort"; }
    std::string arg_string(int32_t limit) const override { return argument()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code() + ", " + (allow_null_comparison_result() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}, {"allowNullComparisonResult", allow_null_comparison_result() ? "true" : "false"}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArraySort>::make(access, children.at(0), children.at(1), allow_null_comparison_result());
    }
    bool same_parameters(const Expression &other) const override { return allow_null_comparison_result() == static_cast<const ArraySort &>(other).allow_null_comparison_result(); }
    size_t parameter_hash() const override { return allow_null_comparison_result(); }
private:
    PlanningFields<bool> allow_null_result_;
};

class ArrayFilter final : public ArrayBasedSimpleHigherOrderFunction {
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; };
    friend struct NodeFactory<ArrayFilter>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function) {
        return {capture_origin(), BinaryLike<HigherOrderFunction>::prepare_children(access, {argument, function})};
    }
public:
    ArrayFilter(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ArrayBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)) {}
    duckdb::LogicalType data_type() const override { return argument()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return argument()->type_annotations(); }
    NativeInputType function_type() const override { return NativeInputType::exact(duckdb::LogicalType::BOOLEAN); }
    std::string node_name() const override { return "filter"; }
    std::string arg_string(int32_t limit) const override { return argument()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArrayFilter>::make(access, children.at(0), children.at(1));
    }
    bool same_parameters(const Expression &other) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};

// Source higherOrderFunctions.scala; planning/binding only. DuckDB owns evaluation.
class ArrayExists final : public ArrayBasedSimpleHigherOrderFunction {
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<ArrayExists>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function, bool three_valued) {
        return {capture_origin(), BinaryLike<HigherOrderFunction>::prepare_children(access, {argument, function}), {three_valued}};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function) {
        return prepare(access, argument, function, lemo::sql::internal::SQLConf::get()->legacy_array_exists_follows_three_valued_logic());
    }

public:
    ArrayExists(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ArrayBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)), three_valued_(std::move(args.fields)) {}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotationsPtr{}; }
    NativeInputType function_type() const override { return NativeInputType::exact(duckdb::LogicalType::BOOLEAN); }
    bool follow_three_valued_logic() const { return three_valued_.get<0>(); }
    bool nullable() const override { return SimpleHigherOrderFunction::nullable() || (follow_three_valued_logic() && function()->nullable()); }
    void Trace(cppgc::Visitor *visitor) const override { ArrayBasedSimpleHigherOrderFunction::Trace(visitor); three_valued_.Trace(visitor); }

    std::string node_name() const override { return "exists"; }
    std::string arg_string(int32_t limit) const override { return argument()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArrayExists>::make(access, children.at(0), children.at(1), follow_three_valued_logic());
    }
    bool same_parameters(const Expression &other) const override { return follow_three_valued_logic() == static_cast<const ArrayExists &>(other).follow_three_valued_logic(); }
    size_t parameter_hash() const override { return follow_three_valued_logic(); }
private:
    PlanningFields<bool> three_valued_;
};

// Source higherOrderFunctions.scala; planning/binding only. DuckDB owns evaluation.
class ArrayForAll final : public ArrayBasedSimpleHigherOrderFunction {
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; };
    friend struct NodeFactory<ArrayForAll>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function) {
        return {capture_origin(), BinaryLike<HigherOrderFunction>::prepare_children(access, {argument, function})};
    }
public:
    ArrayForAll(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ArrayBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)) {}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return argument()->nullable() || function()->nullable(); }
    NativeInputType function_type() const override { return NativeInputType::exact(duckdb::LogicalType::BOOLEAN); }
    std::string node_name() const override { return "forall"; }
    std::string arg_string(int32_t limit) const override { return argument()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArrayForAll>::make(access, children.at(0), children.at(1));
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};

// Source ArrayAggregate is a sequential fold with a separate finish scope.
// These are planning definitions; no accumulator values live in Catalyst.
class ArrayAggregate final : public QuaternaryLike<HigherOrderFunction> {
    struct GCArgs { PreparedOrigin origin; QuaternaryLike<HigherOrderFunction>::PreparedChildren children; };
    friend struct NodeFactory<ArrayAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr zero, Ptr merge, Ptr finish) {
        return {capture_origin(), QuaternaryLike<HigherOrderFunction>::prepare_children(access, {argument, zero, merge, finish})};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr zero, Ptr merge) {
        return prepare(access, argument, zero, merge, LambdaFunction::identity());
    }
public:
    ArrayAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : QuaternaryLike<HigherOrderFunction>(access, std::move(args.origin), std::move(args.children)) {}
    Ptr argument() const { return first(); }
    Ptr zero() const { return second(); }
    Ptr merge() const { return third(); }
    Ptr finish() const { return fourth(); }
    Children arguments() const override { return {argument(), zero()}; }
    InputTypes argument_types() const override { return {NativeInputType::array(), NativeInputType::any()}; }
    Children functions() const override { return {merge(), finish()}; }
    InputTypes function_types() const override { return {NativeInputType::exact(zero()->data_type()), NativeInputType::any()}; }
    duckdb::LogicalType data_type() const override { return finish()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return finish()->type_annotations(); }
    bool nullable() const override { return argument()->nullable() || finish()->nullable(); }
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "aggregate"; }
    std::string arg_string(int32_t limit) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArrayAggregate>::make(access, children.at(0), children.at(1), children.at(2), children.at(3));
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};

// Source ZipWith retains distinct input element types and nullable parameters
// because either input can be shorter. Native list execution owns the padding.
class ZipWith final : public TernaryLike<HigherOrderFunction> {
    struct GCArgs { PreparedOrigin origin; TernaryLike<HigherOrderFunction>::PreparedChildren children; };
    friend struct NodeFactory<ZipWith>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Ptr function) {
        return {capture_origin(), TernaryLike<HigherOrderFunction>::prepare_children(access, {left, right, function})};
    }
public:
    ZipWith(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TernaryLike<HigherOrderFunction>(access, std::move(args.origin), std::move(args.children)) {}
    Ptr left() const { return first(); }
    Ptr right() const { return second(); }
    Ptr function() const { return third(); }
    Children arguments() const override { return {left(), right()}; }
    InputTypes argument_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    Children functions() const override { return {function()}; }
    InputTypes function_types() const override { return {NativeInputType::any()}; }
    Ptr function_for_eval() const { return functions_for_eval()[0]; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(function()->data_type()); }
    TypeAnnotationsPtr type_annotations() const override {
        return TypeAnnotations::collection(data_type(), function()->nullable(), function()->type_annotations());
    }
    std::string node_name() const override { return "zip_with"; }
    std::string arg_string(int32_t limit) const override { return left()->simple_string(limit) + ", " + right()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ZipWith>::make(access, children.at(0), children.at(1), children.at(2));
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};

// Fixed higherOrderFunctions.scala MapZipWith: one common key type, distinct
// value types and nullable value parameters for keys absent on either side.
class MapZipWith final : public TernaryLike<HigherOrderFunction> {
    struct GCArgs { PreparedOrigin origin; TernaryLike<HigherOrderFunction>::PreparedChildren children; };
    friend struct NodeFactory<MapZipWith>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Ptr function) {
        return {capture_origin(), TernaryLike<HigherOrderFunction>::prepare_children(access, {left, right, function})};
    }
public:
    MapZipWith(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TernaryLike<HigherOrderFunction>(access, std::move(args.origin), std::move(args.children)) {}
    Ptr left() const { return first(); }
    Ptr right() const { return second(); }
    Ptr function() const { return third(); }
    Children arguments() const override { return {left(), right()}; }
    InputTypes argument_types() const override { return {NativeInputType::map(), NativeInputType::map()}; }
    Children functions() const override { return {function()}; }
    InputTypes function_types() const override { return {NativeInputType::any()}; }
    Ptr function_for_eval() const { return functions_for_eval()[0]; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "map_zip_with"; }
    std::string arg_string(int32_t limit) const override { return left()->simple_string(limit) + ", " + right()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<MapZipWith>::make(access, children.at(0), children.at(1), children.at(2));
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    AnnotatedType key_type() const;
};

class MapFilter final : public MapBasedSimpleHigherOrderFunction {
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; };
    friend struct NodeFactory<MapFilter>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function) {
        return {capture_origin(), BinaryLike<HigherOrderFunction>::prepare_children(access, {argument, function})};
    }
public:
    MapFilter(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : MapBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)) {}
    duckdb::LogicalType data_type() const override { return argument()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return argument()->type_annotations(); }
    NativeInputType function_type() const override { return NativeInputType::exact(duckdb::LogicalType::BOOLEAN); }
    std::string node_name() const override { return "map_filter"; }
    std::string arg_string(int32_t limit) const override { return argument()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<MapFilter>::make(access, children.at(0), children.at(1));
    }
    bool same_parameters(const Expression &other) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};

// Bound LP captures the duplicate-key policy; native Task restoration never
// reads a session-global SQLConf. DuckDB owns both map validation and folding.
class TransformKeys final : public MapBasedSimpleHigherOrderFunction {
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<HigherOrderFunction>::PreparedChildren children;
        std::tuple<bool> fields;
    };
    friend struct NodeFactory<TransformKeys>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function, bool last_win = false) {
        return {capture_origin(), BinaryLike<HigherOrderFunction>::prepare_children(access, {argument, function}), {last_win}};
    }
public:
    TransformKeys(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : MapBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)),
          last_win_(std::move(args.fields)) {}
    bool last_win() const { return last_win_.get<0>(); }
    bool stateful() const override { return true; }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "transform_keys"; }
    std::string arg_string(int32_t limit) const override { return argument()->simple_string(limit) + ", " + function()->simple_string(limit); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code() + ", " + (last_win() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}, {"lastWin", last_win() ? "true" : "false"}}; }
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<TransformKeys>::make(access, children.at(0), children.at(1), last_win());
    }
    bool same_parameters(const Expression &other) const override { return last_win() == static_cast<const TransformKeys &>(other).last_win(); }
    size_t parameter_hash() const override { return last_win(); }
private:
    PlanningFields<bool> last_win_;
};

// Fixed higherOrderFunctions.scala:974-1009; native evaluation is external.
class TransformValues final : public MapBasedSimpleHigherOrderFunction {
public:
private:
    struct GCArgs { PreparedOrigin origin; BinaryLike<HigherOrderFunction>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<TransformValues>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr argument, Ptr function) {
        auto origin = capture_origin();
        auto children = BinaryLike<HigherOrderFunction>::prepare_children(access, Children{std::move(argument), std::move(function)});
        return {{std::move(origin), std::move(children)}};
    }
public:
    TransformValues(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : MapBasedSimpleHigherOrderFunction(access, std::move(args.origin), std::move(args.children)),
          variables_(std::make_tuple(cppgc::Member<const NamedLambdaVariable>{}, cppgc::Member<const NamedLambdaVariable>{})) {}
    void Trace(cppgc::Visitor *v) const override { MapBasedSimpleHigherOrderFunction::Trace(v); variables_.Trace(v); }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    PlanningBorrow<const NamedLambdaVariable> key_variable() const;
    PlanningBorrow<const NamedLambdaVariable> value_variable() const;
    std::string node_name() const override { return "transform_values"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    PlanningBorrow<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    void initialize_variables() const;
    mutable std::once_flag variables_once_;
    mutable PlanningFields<cppgc::Member<const NamedLambdaVariable>, cppgc::Member<const NamedLambdaVariable>> variables_;
};
} // namespace lemo::catalyst
