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
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include "lemo/catalyst/expressions/expects_input_types.hpp"
namespace lemo::catalyst {
class WindowDescriptionError : public std::invalid_argument {
public:
    WindowDescriptionError(std::string condition, std::map<std::string, std::string> parameters)
        : std::invalid_argument(condition), condition(std::move(condition)), parameters(std::move(parameters)) {}
    const std::string condition;
    const std::string sql_state = "22023";
    const std::map<std::string, std::string> parameters;
};
class WindowSpec { public: virtual ~WindowSpec() = default; };
struct WindowSpecReference final : WindowSpec {
    explicit WindowSpecReference(std::string value) : name(std::move(value)) {}
    std::string name;
};
class FrameType final {
public:
    enum class Kind { Rows, Range, Groups };
    explicit constexpr FrameType(Kind kind) : kind_(kind) {}
    bool operator==(FrameType other) const { return kind_ == other.kind_; }
    NativeInputType input_type() const { return kind_ == Kind::Range ? NativeInputType::numeric_or_interval() : NativeInputType::exact(duckdb::LogicalType::BIGINT); }
    std::string sql() const { return kind_ == Kind::Rows ? "ROWS" : kind_ == Kind::Range ? "RANGE" : "GROUPS"; }
private:
    Kind kind_;
};
// Native SQL extension; NoOthers retains the fixed Spark frame contract.
enum class WindowFrameExclusion { NoOthers, CurrentRow, Group, Ties };
inline constexpr FrameType RowFrame{FrameType::Kind::Rows};
inline constexpr FrameType RangeFrame{FrameType::Kind::Range};
inline constexpr FrameType GroupsFrame{FrameType::Kind::Groups};
class SpecialFrameBoundary : public UnevaluableExpression<LeafExpression> {
public:
    duckdb::LogicalType data_type() const final { return duckdb::LogicalType::SQLNULL; }
    bool nullable() const final { return false; }
    std::string arg_string(int32_t) const final { return {}; }
    std::string code_arguments() const final { return {}; }
    JsonFields json_fields() const final { return {}; }
protected:
    SpecialFrameBoundary(PlanningOwnerAccess &access, PreparedOrigin &&origin, LeafLike<Expression>::PreparedChildren &&children) noexcept
        : UnevaluableExpression(access, std::move(origin), std::move(children)) {}
    bool same_parameters(const Expression &) const final { return true; }
    size_t parameter_hash() const final { return 0; }
};
class UnboundedPreceding final : public SpecialFrameBoundary {
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnboundedPreceding>;
    static Prepared prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children)}};
    }
public:
    UnboundedPreceding(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SpecialFrameBoundary(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "UnboundedPreceding"; }
    std::string sql() const override { return "UNBOUNDED PRECEDING"; }
protected:
    Ptr copy_with_children(Children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<UnboundedPreceding>::make(access); }
};
class UnboundedFollowing final : public SpecialFrameBoundary {
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnboundedFollowing>;
    static Prepared prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children)}};
    }
public:
    UnboundedFollowing(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SpecialFrameBoundary(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "UnboundedFollowing"; }
    std::string sql() const override { return "UNBOUNDED FOLLOWING"; }
protected:
    Ptr copy_with_children(Children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<UnboundedFollowing>::make(access); }
};
class CurrentRow final : public SpecialFrameBoundary {
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CurrentRow>;
    static Prepared prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children)}};
    }
public:
    CurrentRow(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SpecialFrameBoundary(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "CurrentRow"; }
    std::string sql() const override { return "CURRENT ROW"; }
protected:
    Ptr copy_with_children(Children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentRow>::make(access); }
};

class WindowFrame : public Unevaluable {
protected:
    WindowFrame(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Unevaluable(access, std::move(origin)) {}
public:
    duckdb::LogicalType data_type() const final { throw std::logic_error("WindowFrame does not support dataType"); }
    bool nullable() const final { return false; }
};
class UnspecifiedFrame final : public LeafLike<WindowFrame> {
public:
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<WindowFrame>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnspecifiedFrame>;
    static Prepared prepare(PlanningOwnerAccess &access) { auto origin = capture_origin(); auto children = LeafLike<WindowFrame>::prepare_children(access, Children{}); return {{std::move(origin), std::move(children)}}; }
public:
    UnspecifiedFrame(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafLike(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "UnspecifiedFrame"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<UnspecifiedFrame>::make(access); }
};
// Native constant evaluation facts depend on both immutable expression operands.
// They contain no DuckDB connection, callable, bound kernel or runtime state.
struct NativeFrameComparison {
    Expression::Ptr lower, upper;
    bool greater = false;
    bool operator==(const NativeFrameComparison &other) const {
        return greater == other.greater && lower && other.lower && upper && other.upper &&
            lower->fast_equals(*other.lower) && upper->fast_equals(*other.upper);
    }
};
enum class NativeFrameDirection { Infer, Preceding, Following };
template<> struct NativeQualification<FrameType> {
    static FrameType prepare(FrameType value) { return value; }
    static void validate(const FrameType &) {}
};
class SpecifiedWindowFrame final : public BinaryLike<WindowFrame> {
public:
private:
    using StoredComparison = std::tuple<cppgc::Member<const Expression>, cppgc::Member<const Expression>, bool>;
    using Fields = PlanningFields<QualifiedNative<FrameType>, std::optional<StoredComparison>, bool, bool, int32_t,
        NativeFrameDirection, NativeFrameDirection>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<WindowFrame>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<SpecifiedWindowFrame>;
    static Prepared prepare(PlanningOwnerAccess &, FrameType, Ptr, Ptr, std::optional<NativeFrameComparison> = {},
        bool native_rows_allow_empty = false, bool native_range_semantics = false,
        WindowFrameExclusion exclusion = WindowFrameExclusion::NoOthers,
        NativeFrameDirection lower_direction = NativeFrameDirection::Infer,
        NativeFrameDirection upper_direction = NativeFrameDirection::Infer);
public:
    SpecifiedWindowFrame(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { BinaryLike<WindowFrame>::Trace(v); fields_.Trace(v); }
    FrameType frame_type() const { return fields_.get<0>().get(); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SPECIFIED_WINDOW_FRAME}; }
    Ptr lower() const { return left(); }
    Ptr upper() const { return right(); }
    Children value_boundary() const;
    bool is_unbounded() const;
    bool is_value_bound() const { return !value_boundary().empty(); }
    WindowFrameExclusion exclusion() const { return static_cast<WindowFrameExclusion>(fields_.get<4>()); }
    PlanningBorrow<const SpecifiedWindowFrame> with_exclusion(WindowFrameExclusion) const;
    bool is_offset() const { return exclusion() == WindowFrameExclusion::NoOthers && frame_type() == RowFrame && lower()->fast_equals(*upper()); }
    bool comparison_matches_input() const;
    std::optional<NativeFrameComparison> native_comparison() const { auto access = execution::CurrentAccess::get(); const auto &c = fields_.get<1>(); return c ? std::optional<NativeFrameComparison>(NativeFrameComparison{access.local(std::get<0>(*c)), access.local(std::get<1>(*c)), std::get<2>(*c)}) : std::nullopt; }
    PlanningBorrow<const SpecifiedWindowFrame> with_native_comparison(NativeFrameComparison) const;
    // Spark's default rejects reversed numeric bounds. Native SQL ROWS
    // treats them as an empty frame; the PG adapter selects this explicitly.
    bool native_rows_allow_empty() const { return fields_.get<2>(); }
    PlanningBorrow<const SpecifiedWindowFrame> with_native_row_semantics(
        NativeFrameDirection lower_direction = NativeFrameDirection::Infer,
        NativeFrameDirection upper_direction = NativeFrameDirection::Infer) const;
    // DuckDB binds each RANGE offset independently and permits empty frames.
    // Keep this explicit so the default Spark coercion/checks remain intact.
    bool native_range_semantics() const { return fields_.get<3>(); }
    NativeFrameDirection native_frame_direction(bool start) const { return start ? fields_.get<5>() : fields_.get<6>(); }
    PlanningBorrow<const SpecifiedWindowFrame> with_native_range_semantics(
        NativeFrameDirection lower_direction = NativeFrameDirection::Infer,
        NativeFrameDirection upper_direction = NativeFrameDirection::Infer) const;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "SpecifiedWindowFrame"; }
    std::string sql() const override;
    std::string arg_string(int32_t) const override { return sql(); }
    std::string code_arguments() const override { return sql(); }
    JsonFields json_fields() const override { return {{"frameType", quote_json(frame_type().sql())}, {"nativeRowsAllowEmpty", native_rows_allow_empty() ? "true" : "false"}, {"nativeRangeSemantics", native_range_semantics() ? "true" : "false"}, {"exclusion", std::to_string(fields_.get<4>())}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    TypeCheckResult check_boundary(const Ptr &, const std::string &) const;
    const Fields fields_;
};
struct NativeRangeFrameBinding {
    duckdb::LogicalType order_type, offset_type;
    bool accepted = false;
    // Absent means all numeric boundaries use offset_type, preserving the
    // original single-type proof. Native RANGE can have a second type.
    std::optional<duckdb::LogicalType> second_offset_type;
    bool operator==(const NativeRangeFrameBinding &other) const {
        return accepted == other.accepted && order_type.EqualsIncludingCollation(other.order_type) &&
            offset_type.EqualsIncludingCollation(other.offset_type) &&
            second_offset_type.has_value() == other.second_offset_type.has_value() &&
            (!second_offset_type || second_offset_type->EqualsIncludingCollation(*other.second_offset_type));
    }
};
template<> struct NativeQualification<NativeRangeFrameBinding> {
    static NativeRangeFrameBinding prepare(NativeRangeFrameBinding value) {
        validate(value);
        value.order_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.order_type));
        value.offset_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.offset_type));
        if (value.second_offset_type)
            value.second_offset_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(*value.second_offset_type));
        return value;
    }
    static void validate(const NativeRangeFrameBinding &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.order_type);
        NativeQualification<duckdb::LogicalType>::validate(value.offset_type);
        if (value.second_offset_type) NativeQualification<duckdb::LogicalType>::validate(*value.second_offset_type);
    }
};
class WindowSpecDefinition final : public Unevaluable, public WindowSpec {
public:
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, std::vector<cppgc::Member<const SortOrder>>,
        cppgc::Member<const WindowFrame>, std::optional<QualifiedNative<NativeRangeFrameBinding>>,
        std::vector<cppgc::Member<const Expression>>, bool>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<WindowSpecDefinition>;
    static Prepared prepare(PlanningOwnerAccess &, Children, SortOrder::Ordering, PlanningBorrow<const WindowFrame>, std::optional<NativeRangeFrameBinding> = {});
public:
    WindowSpecDefinition(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> partition_spec() const { return member_view(fields_.get<0>()); }
    PlanningChildrenView<const SortOrder> order_spec() const { return member_view(fields_.get<1>()); }
    PlanningBorrow<const WindowFrame> frame_specification() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<2>()); }
    std::optional<NativeRangeFrameBinding> native_binding() const { const auto &b = fields_.get<3>(); return b ? std::optional<NativeRangeFrameBinding>(b->get()) : std::nullopt; }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<4>()); }
    void Trace(cppgc::Visitor *v) const override { Unevaluable::Trace(v); fields_.Trace(v); }
    bool resolved() const override;
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("WindowSpecDefinition does not support dataType"); }
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    PlanningBorrow<const WindowSpecDefinition> with_native_binding(NativeRangeFrameBinding) const;
    std::string node_name() const override { return "WindowSpecDefinition"; }
    std::string sql() const override;
    std::string arg_string(int32_t) const override { return sql(); }
    std::string code_arguments() const override { return sql(); }
    JsonFields json_fields() const override { return {{"partitionCount", std::to_string(partition_spec().size())}, {"orderCount", std::to_string(order_spec().size())}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    mutable Fields fields_;
    mutable std::once_flag resolved_once_;
};
class UnresolvedWindowExpression final : public UnevaluableExpression<UnaryExpression> {
public:
private:
    using Fields = PlanningFields<std::string>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnresolvedWindowExpression>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, WindowSpecReference spec) { auto origin = capture_origin(); auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)}); return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(spec.name)))}}; }
public:
    UnresolvedWindowExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
    WindowSpecReference window_spec() const { return WindowSpecReference(fields_.get<0>()); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved window: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved window: nullable"); }
    std::string node_name() const override { return "UnresolvedWindowExpression"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields) + ',' + window_spec().name; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"windowSpec", quote_json(window_spec().name)}}; }
protected:
    bool same_parameters(const Expression &p) const override { return window_spec().name == static_cast<const UnresolvedWindowExpression &>(p).window_spec().name; }
    size_t parameter_hash() const override { return std::hash<std::string>{}(window_spec().name); }
    Ptr copy_with_children(Children c) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<UnresolvedWindowExpression>::make(access, c.at(0), window_spec()); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_WINDOW_EXPRESSION}; }
private:
    const Fields fields_;
};
class WindowExpression final : public UnevaluableExpression<BinaryExpression> {
public:
private:
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<WindowExpression>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr function, PlanningBorrow<const WindowSpecDefinition> spec) { auto origin = capture_origin(); auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(function), std::move(spec)}); return {{std::move(origin), std::move(children)}}; }
public:
    WindowExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)) {}
    Ptr window_function() const { return left(); }
    PlanningBorrow<const WindowSpecDefinition> window_spec() const { auto access = execution::CurrentAccess::get(); return access.cast<const WindowSpecDefinition>(right()); }
    duckdb::LogicalType data_type() const override { return window_function()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return window_function()->type_annotations(); }
    bool nullable() const override { return window_function()->nullable(); }
    static bool has_window_expression(const Expression &);
    static bool expression_to_ignore_nulls(const Expression &, const std::string &source);
    std::string node_name() const override { return "WindowExpression"; }
    std::string sql() const override { return window_function()->sql() + " OVER " + window_spec()->sql(); }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ' ' + right()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::WINDOW_EXPRESSION}; }
};
} // namespace lemo::catalyst
