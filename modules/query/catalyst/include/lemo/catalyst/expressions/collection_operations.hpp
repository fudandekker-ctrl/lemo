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
#include "lemo/catalyst/expressions/expects_input_types.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/conditional_expression.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/support_query_context.hpp"
#include <optional>

namespace lemo::catalyst {
// Fixed Spark MapFromEntries captures map builder policies at plan construction.
class MapFromEntries final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    using Fields = PlanningFields<bool, bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<MapFromEntries>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr child, std::optional<bool> last_win = {}, std::optional<bool> normalize_keys = {});
public:
    MapFromEntries(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool last_win() const { return fields_.get<0>(); }
    bool normalize_keys() const { return fields_.get<1>(); }
    InputTypes input_types() const override { return {NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "MapFromEntries"; }
    std::string pretty_name() const override { return "map_from_entries"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + ", " + (last_win() ? "true" : "false") + ", " + (normalize_keys() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"lastWin", last_win() ? "true" : "false"}, {"normalizeKeys", normalize_keys() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &map = static_cast<const MapFromEntries &>(other);
        return last_win() == map.last_win() && normalize_keys() == map.normalize_keys();
    }
    size_t parameter_hash() const override { return size_t(last_win()) | (size_t(normalize_keys()) << 1); }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<MapFromEntries>::make(access, children.at(0), last_win(), normalize_keys());
    }
private:
    const Fields fields_;
};
// Fixed Spark collectionOperations.scala; prepared native MAP arguments.
class MapEntries final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<MapEntries>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child})};
    }
public:
    MapEntries(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return child()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "MapEntries"; }
    std::string pretty_name() const override { return "map_entries"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<MapEntries>::make(access, children.at(0));
    }
};
// Fixed Spark collectionOperations.scala; prepared native MAP arguments.
class MapContainsKey final : public InputTypesExpression<Predicate<BinaryExpression>> {
    using Shape = InputTypesExpression<Predicate<BinaryExpression>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<MapContainsKey>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr map, Ptr key) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {map, key})};
    }
public:
    MapContainsKey(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override { return left()->nullable() || right()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "MapContainsKey"; }
    std::string pretty_name() const override { return "map_contains_key"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"map", left()->to_json()}, {"key", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<MapContainsKey>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala; native computation owns all values.
class SortArray final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<SortArray>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr array, Ptr ascending = {});
public:
    SortArray(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::exact(duckdb::LogicalType::BOOLEAN)}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return left()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return left()->type_annotations(); }
    bool nullable() const override { return left()->nullable() || right()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "SortArray"; }
    std::string pretty_name() const override { return "sort_array"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"array", left()->to_json()}, {"ascendingOrder", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<SortArray>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala; native computation owns all values.
class ArrayCompact final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayCompact>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr child);
public:
    ArrayCompact(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return child()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayCompact"; }
    std::string pretty_name() const override { return "array_compact"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayCompact>::make(access, children.at(0));
    }
};
// Fixed Spark ArrayInsert and its append/prepend replacements.
class ArrayInsert final : public SupportQueryContextExpression<InputTypesExpression<TernaryExpression>> {
    using Shape = SupportQueryContextExpression<InputTypesExpression<TernaryExpression>>;
    using Fields = PlanningFields<bool>;
    struct GCArgs { PreparedOrigin origin; PreparedQueryContext context; TernaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ArrayInsert>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr array, Ptr position, Ptr item, std::optional<bool> legacy = {});
public:
    ArrayInsert(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children), std::move(args.context)), fields_(std::move(args.fields)) {}
    bool legacy_negative_index() const { return fields_.get<0>(); }
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return first()->nullable() || second()->nullable(); }
    bool null_intolerant() const override { return false; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayInsert"; }
    std::string pretty_name() const override { return "array_insert"; }
    std::string arg_string(int32_t fields) const override { return first()->simple_string(fields) + ", " + second()->simple_string(fields) + ", " + third()->simple_string(fields); }
    std::string code_arguments() const override { return first()->as_code() + ", " + second()->as_code() + ", " + third()->as_code() + ", " + (legacy_negative_index() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"array", first()->to_json()}, {"position", second()->to_json()}, {"item", third()->to_json()}, {"legacyNegativeIndex", legacy_negative_index() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    std::shared_ptr<const QueryContext> init_query_context() const override;
protected:
    bool same_parameters(const Expression &other) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayInsert>::make(access, children.at(0), children.at(1), children.at(2), legacy_negative_index());
    }
private:
    const Fields fields_;
};
// Fixed Spark ArrayInsert and its append/prepend replacements.
class ArrayAppend final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    using Fields = PlanningFields<bool>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ArrayAppend>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr array, Ptr item, std::optional<bool> legacy = {});
public:
    ArrayAppend(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool legacy_negative_index() const { return fields_.get<0>(); }
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return left()->nullable(); }
    bool null_intolerant() const override { return false; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayAppend"; }
    std::string pretty_name() const override { return "array_append"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code() + ", " + (legacy_negative_index() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"array", left()->to_json()}, {"item", right()->to_json()}, {"legacyNegativeIndex", legacy_negative_index() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool same_parameters(const Expression &other) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayAppend>::make(access, children.at(0), children.at(1), legacy_negative_index());
    }
private:
    const Fields fields_;
};
// Fixed Spark ArrayInsert and its append/prepend replacements.
class ArrayPrepend final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayPrepend>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr array, Ptr item);
public:
    ArrayPrepend(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return left()->nullable(); }
    bool null_intolerant() const override { return false; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayPrepend"; }
    std::string pretty_name() const override { return "array_prepend"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"array", left()->to_json()}, {"item", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayPrepend>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala / SQLOpenHashSet; prepared operand types.
class ArrayDistinct final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayDistinct>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child})};
    }
public:
    ArrayDistinct(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return child()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayDistinct"; }
    std::string pretty_name() const override { return "array_distinct"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayDistinct>::make(access, children.at(0));
    }
};
// Fixed Spark collectionOperations.scala / SQLOpenHashSet; prepared operand types.
class ArrayUnion final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayUnion>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {left, right})};
    }
public:
    ArrayUnion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return left()->nullable() || right()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayUnion"; }
    std::string pretty_name() const override { return "array_union"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayUnion>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala / SQLOpenHashSet; prepared operand types.
class ArrayIntersect final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayIntersect>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {left, right})};
    }
public:
    ArrayIntersect(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return left()->nullable() || right()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayIntersect"; }
    std::string pretty_name() const override { return "array_intersect"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayIntersect>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala / SQLOpenHashSet; prepared operand types.
class ArrayExcept final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayExcept>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {left, right})};
    }
public:
    ArrayExcept(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override { return left()->nullable() || right()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayExcept"; }
    std::string pretty_name() const override { return "array_except"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayExcept>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark ArrayJoin.eval; optional replacement is a real third child.
class ArrayJoin final : public InputTypesExpression<Expression> {
    using Shape = InputTypesExpression<Expression>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ArrayJoin>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr array, Ptr delimiter, Ptr replacement = {});
public:
    ArrayJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr array() const { return children()[0]; }
    Ptr delimiter() const { return children()[1]; }
    Ptr null_replacement() const { return children().size() == 3 ? children()[2] : Ptr{}; }
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool foldable() const override;
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayJoin"; }
    std::string pretty_name() const override { return "array_join"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
};
// Fixed Spark ArrayRemove; comparison types have already been prepared.
class ArrayRemove final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayRemove>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr array, Ptr value) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, value})};
    }
public:
    ArrayRemove(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::any()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayRemove"; }
    std::string pretty_name() const override { return "array_remove"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayRemove>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark ArrayRepeat.eval: count first; a NULL count skips the element.
class ArrayRepeat final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayRepeat>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr element, Ptr count) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {element, count})};
    }
public:
    ArrayRepeat(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::any(), NativeInputType::exact(duckdb::LogicalType::INTEGER)}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(left()->data_type()); }
    TypeAnnotationsPtr type_annotations() const override {
        return TypeAnnotations::collection(data_type(), left()->nullable(), left()->type_annotations());
    }
    bool nullable() const override { return right()->nullable(); }
    // A NULL element is repeated; it does not make the array itself NULL.
    bool null_intolerant() const override { return false; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayRepeat"; }
    std::string pretty_name() const override { return "array_repeat"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayRepeat>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala Slice, with prepared INTEGER controls.
class Slice final : public InputTypesExpression<TernaryExpression> {
    using Shape = InputTypesExpression<TernaryExpression>;
    struct GCArgs { PreparedOrigin origin; TernaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<Slice>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr array, Ptr start, Ptr length) {
        return {capture_origin(), TernaryLike<Expression>::prepare_children(access, {array, start, length})};
    }
public:
    Slice(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr x() const { return first(); }
    Ptr start() const { return second(); }
    Ptr length() const { return third(); }
    InputTypes input_types() const override {
        return {NativeInputType::array(), NativeInputType::exact(duckdb::LogicalType::INTEGER),
            NativeInputType::exact(duckdb::LogicalType::INTEGER)};
    }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "Slice"; }
    std::string pretty_name() const override { return "slice"; }
    std::string arg_string(int32_t fields) const override { return x()->simple_string(fields) + ", " + start()->simple_string(fields) + ", " + length()->simple_string(fields); }
    std::string code_arguments() const override { return x()->as_code() + "," + start()->as_code() + "," + length()->as_code(); }
    JsonFields json_fields() const override { return {{"x", x()->to_json()}, {"start", start()->to_json()}, {"length", length()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Slice>::make(access, children.at(0), children.at(1), children.at(2));
    }
};
// Fixed Spark collectionOperations.scala; scan in source order, skipping NULL elements.
class ArrayMin final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayMin>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child})};
    }
public:
    ArrayMin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override {
        const auto facts = child()->type_annotations();
        return facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayMin"; }
    std::string pretty_name() const override { return "array_min"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayMin>::make(access, children.at(0));
    }
};
// Fixed Spark collectionOperations.scala; scan in source order, skipping NULL elements.
class ArrayMax final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayMax>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child})};
    }
public:
    ArrayMax(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override {
        const auto facts = child()->type_annotations();
        return facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayMax"; }
    std::string pretty_name() const override { return "array_max"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayMax>::make(access, children.at(0));
    }
};
// Fixed Spark collectionOperations.scala; native local execution owns values.
class Reverse final : public ImplicitCastInputTypesExpression<UnaryExpression> {
    using Shape = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<Reverse>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, PlanningBorrow<const NativeScalarFunction> function = {}) {
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child}), Fields(std::make_tuple(access.member(function)))};
    }
public:
    Reverse(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeScalarFunction> function() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<0>()); }
    bool binding_matches_input() const;
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v);fields_.Trace(v); }
    InputTypes input_types() const override { return {NativeInputType::one_of({NativeInputType::string(), NativeInputType::array()})}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    bool null_intolerant() const override { return true; }
    bool deterministic() const override { return (!function() || (binding_matches_input() && function()->deterministic())) && Expression::deterministic(); }
    bool foldable() const override { return deterministic() && child()->foldable(); }
    bool throwable() const override { return function() ? (!binding_matches_input() || function()->throwable() || Expression::throwable()) : true; }
    std::string node_name() const override { return "Reverse"; }
    std::string pretty_name() const override { return "reverse"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &node=static_cast<const Reverse &>(other);
        return bool(function())==bool(node.function()) && (!function() || function()->equals(*node.function()));
    }
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Reverse>::make(access, children.at(0), function());
    }
private:
    const Fields fields_;
};
// Fixed Spark collectionOperations.scala; native local execution owns values.
class Flatten final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<Flatten>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {child})};
    }
public:
    Flatten(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "Flatten"; }
    std::string pretty_name() const override { return "flatten"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Flatten>::make(access, children.at(0));
    }
};
// Fixed Spark collectionOperations.scala; operands are already type-prepared.
class ArraysOverlap final : public InputTypesExpression<Predicate<BinaryExpression>> {
    using Shape = InputTypesExpression<Predicate<BinaryExpression>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArraysOverlap>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr array, Ptr value) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, value})};
    }
public:
    ArraysOverlap(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArraysOverlap"; }
    std::string pretty_name() const override { return "arrays_overlap"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArraysOverlap>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala; operands are already type-prepared.
class ArrayContains final : public InputTypesExpression<Predicate<BinaryExpression>> {
    using Shape = InputTypesExpression<Predicate<BinaryExpression>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayContains>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr array, Ptr value) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, value})};
    }
public:
    ArrayContains(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::any()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayContains"; }
    std::string pretty_name() const override { return "array_contains"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayContains>::make(access, children.at(0), children.at(1));
    }
};
// Fixed Spark collectionOperations.scala; operands are already type-prepared.
class ArrayPosition final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<ArrayPosition>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr array, Ptr value) {
        return {capture_origin(), BinaryLike<Expression>::prepare_children(access, {array, value})};
    }
public:
    ArrayPosition(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::any()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "ArrayPosition"; }
    std::string pretty_name() const override { return "array_position"; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<ArrayPosition>::make(access, children.at(0), children.at(1));
    }
};
class MapKeys final : public InputTypesExpression<UnaryExpression> {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<MapKeys>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children)}};
    }
public:
    MapKeys(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputTypesExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    bool null_intolerant() const override { return true; }
    // Both fixed native functions are SetFallible; no NoThrow claim.
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::string node_name() const override { return "MapKeys"; }
    std::string pretty_name() const override { return "map_keys"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<MapKeys>::make(access, children.at(0)); }
};
class MapValues final : public InputTypesExpression<UnaryExpression> {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<MapValues>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children)}};
    }
public:
    MapValues(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputTypesExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    bool null_intolerant() const override { return true; }
    // Both fixed native functions are SetFallible; no NoThrow claim.
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::string node_name() const override { return "MapValues"; }
    std::string pretty_name() const override { return "map_values"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<MapValues>::make(access, children.at(0)); }
};
class Size final : public InputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Size>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, bool legacy = false) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(legacy))}};
    }
public:
    Size(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputTypesExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool legacy_size_of_null() const { return fields_.get<0>(); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::array(), NativeInputType::map()})};
    }
    bool nullable() const override { return !legacy_size_of_null() && child()->nullable(); }
    // Native cardinality -> INTEGER may overflow; never assert NoThrow.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "Size"; }
    std::string arg_string(int32_t max_fields) const override { return child()->simple_string(max_fields); }
    std::string code_arguments() const override { return child()->as_code() + (legacy_size_of_null() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"legacySizeOfNull", legacy_size_of_null() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &other) const override {
        return legacy_size_of_null() == static_cast<const Size &>(other).legacy_size_of_null();
    }
    size_t parameter_hash() const override { return fields_.get<0>(); }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<Size>::make(access, children.at(0), legacy_size_of_null());
    }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { InputTypesExpression::Trace(v); fields_.Trace(v); }
};
enum class NativeConcatKind { Operator, Function };
class NativeConcatDefinition : public NativeScalarFunction {
protected:
    explicit NativeConcatDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual NativeConcatKind kind() const = 0;
    virtual bool propagates_any_null() const = 0;
};
class Concat final : public ComplexTypeMergingExpression<> {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, cppgc::Member<const NativeConcatDefinition>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<Concat>;
    static Prepared prepare(PlanningOwnerAccess &, Children, execution::PlanningBorrow<const NativeConcatDefinition> = {});
public:
    using Definition = execution::PlanningBorrow<const NativeConcatDefinition>;
    Concat(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ComplexTypeMergingExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Definition function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Concat"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Concat>::make(access, std::move(children),function()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function() ? function()->hash_code() : 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CONCAT}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { ComplexTypeMergingExpression::Trace(v); fields_.Trace(v); }
};
} // namespace lemo::catalyst
