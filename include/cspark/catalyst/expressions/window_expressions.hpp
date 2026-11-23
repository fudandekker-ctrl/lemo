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
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/catalyst/expressions/expects_input_types.hpp"
namespace cspark::catalyst {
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
    enum class Kind { Rows, Range };
    explicit constexpr FrameType(Kind kind) : kind_(kind) {}
    bool operator==(FrameType other) const { return kind_ == other.kind_; }
    NativeInputType input_type() const { return kind_ == Kind::Rows ? NativeInputType::exact(duckdb::LogicalType::BIGINT) : NativeInputType::numeric_or_interval(); }
    std::string sql() const { return kind_ == Kind::Rows ? "ROWS" : "RANGE"; }
private:
    Kind kind_;
};
inline constexpr FrameType RowFrame{FrameType::Kind::Rows};
inline constexpr FrameType RangeFrame{FrameType::Kind::Range};
class SpecialFrameBoundary : public UnevaluableExpression<LeafExpression> {
public:
    duckdb::LogicalType data_type() const final { return duckdb::LogicalType::SQLNULL; }
    bool nullable() const final { return false; }
    std::string arg_string(size_t) const final { return {}; }
    std::string code_arguments() const final { return {}; }
    JsonFields json_fields() const final { return {}; }
protected:
    bool same_parameters(const Expression &) const final { return true; }
    size_t parameter_hash() const final { return 0; }
};
#define CSPARK_WINDOW_BOUNDARY(Name, Sql) \
class Name final : public SpecialFrameBoundary { \
public: \
    std::string node_name() const override { return #Name; } \
    std::string sql() const override { return Sql; } \
protected: \
    Ptr copy_with_children(Children) const override { return std::make_shared<Name>(); } \
};
CSPARK_WINDOW_BOUNDARY(UnboundedPreceding, "UNBOUNDED PRECEDING")
CSPARK_WINDOW_BOUNDARY(UnboundedFollowing, "UNBOUNDED FOLLOWING")
CSPARK_WINDOW_BOUNDARY(CurrentRow, "CURRENT ROW")
#undef CSPARK_WINDOW_BOUNDARY
class WindowFrame : public Unevaluable {
public:
    duckdb::LogicalType data_type() const final { throw std::logic_error("WindowFrame does not support dataType"); }
    bool nullable() const final { return false; }
};
class UnspecifiedFrame final : public LeafLike<WindowFrame> {
public:
    UnspecifiedFrame() : LeafLike(Children{}) {}
    std::string node_name() const override { return "UnspecifiedFrame"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<UnspecifiedFrame>(); }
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
class SpecifiedWindowFrame final : public BinaryLike<WindowFrame> {
public:
    SpecifiedWindowFrame(FrameType type, Ptr lower, Ptr upper, std::optional<NativeFrameComparison> comparison = {});
    FrameType frame_type() const { return type_; }
    const Ptr &lower() const { return left(); }
    const Ptr &upper() const { return right(); }
    Children value_boundary() const;
    bool is_unbounded() const;
    bool is_value_bound() const { return !value_boundary().empty(); }
    bool is_offset() const { return type_ == RowFrame && lower()->fast_equals(*upper()); }
    bool comparison_matches_input() const;
    const auto &native_comparison() const { return comparison_; }
    std::shared_ptr<const SpecifiedWindowFrame> with_native_comparison(NativeFrameComparison) const;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "SpecifiedWindowFrame"; }
    std::string sql() const override;
    std::string arg_string(size_t) const override { return sql(); }
    std::string code_arguments() const override { return sql(); }
    JsonFields json_fields() const override { return {{"frameType", quote_json(type_.sql())}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    TypeCheckResult check_boundary(const Ptr &, const std::string &) const;
    const FrameType type_;
    const std::optional<NativeFrameComparison> comparison_;
};
struct NativeRangeFrameBinding {
    duckdb::LogicalType order_type, offset_type;
    bool accepted = false;
    bool operator==(const NativeRangeFrameBinding &other) const {
        return accepted == other.accepted && order_type.EqualsIncludingCollation(other.order_type) &&
            offset_type.EqualsIncludingCollation(other.offset_type);
    }
};
class WindowSpecDefinition final : public Unevaluable, public WindowSpec {
public:
    WindowSpecDefinition(Children partitions, SortOrder::Ordering orders, std::shared_ptr<const WindowFrame> frame,
                         std::optional<NativeRangeFrameBinding> binding = {});
    const Children &partition_spec() const { return partitions_; }
    const SortOrder::Ordering &order_spec() const { return orders_; }
    const auto &frame_specification() const { return frame_; }
    const auto &native_binding() const { return binding_; }
    const Children &children() const override { return children_; }
    bool resolved() const override;
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("WindowSpecDefinition does not support dataType"); }
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    std::shared_ptr<const WindowSpecDefinition> with_native_binding(NativeRangeFrameBinding) const;
    std::string node_name() const override { return "WindowSpecDefinition"; }
    std::string sql() const override;
    std::string arg_string(size_t) const override { return sql(); }
    std::string code_arguments() const override { return sql(); }
    JsonFields json_fields() const override { return {{"partitionCount", std::to_string(partitions_.size())}, {"orderCount", std::to_string(orders_.size())}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Children partitions_;
    const SortOrder::Ordering orders_;
    const std::shared_ptr<const WindowFrame> frame_;
    const std::optional<NativeRangeFrameBinding> binding_;
    Children children_;
    mutable std::once_flag resolved_once_;
    mutable bool resolved_ = false;
};
class UnresolvedWindowExpression final : public UnevaluableExpression<UnaryExpression> {
public:
    UnresolvedWindowExpression(Ptr child, WindowSpecReference spec) : UnevaluableExpression(std::move(child)), spec_(std::move(spec)) {}
    const WindowSpecReference &window_spec() const { return spec_; }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved window: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved window: nullable"); }
    std::string node_name() const override { return "UnresolvedWindowExpression"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields) + ',' + spec_.name; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"windowSpec", quote_json(spec_.name)}}; }
protected:
    bool same_parameters(const Expression &p) const override { return spec_.name == static_cast<const UnresolvedWindowExpression &>(p).spec_.name; }
    size_t parameter_hash() const override { return std::hash<std::string>{}(spec_.name); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<UnresolvedWindowExpression>(c.at(0), spec_); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_WINDOW_EXPRESSION}; }
private:
    const WindowSpecReference spec_;
};
class WindowExpression final : public UnevaluableExpression<BinaryExpression> {
public:
    WindowExpression(Ptr function, std::shared_ptr<const WindowSpecDefinition> spec)
        : UnevaluableExpression(std::move(function), std::move(spec)) {}
    const Ptr &window_function() const { return left(); }
    std::shared_ptr<const WindowSpecDefinition> window_spec() const { return std::static_pointer_cast<const WindowSpecDefinition>(right()); }
    duckdb::LogicalType data_type() const override { return window_function()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return window_function()->type_annotations(); }
    bool nullable() const override { return window_function()->nullable(); }
    static bool has_window_expression(const Expression &);
    static bool expression_to_ignore_nulls(const Expression &, const std::string &source);
    std::string node_name() const override { return "WindowExpression"; }
    std::string sql() const override { return window_function()->sql() + " OVER " + window_spec()->sql(); }
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ' ' + right()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::WINDOW_EXPRESSION}; }
};
} // namespace cspark::catalyst
