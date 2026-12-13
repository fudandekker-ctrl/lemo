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
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
namespace lemo::catalyst {
namespace {
TypeCheckResult mismatch(std::string condition, std::map<std::string, std::string> parameters = {}) {
    return {TypeCheckResult::Kind::DataTypeMismatch, std::move(condition), std::move(parameters)};
}
bool special(const Expression::Ptr &e) { return dynamic_cast<const SpecialFrameBoundary *>(e.operator->()) != nullptr; }
std::string sql_expr(const Expression &e) { return AnyTreeNode::quote_json(e.sql()); }
}
SpecifiedWindowFrame::Prepared SpecifiedWindowFrame::prepare(PlanningOwnerAccess &access, FrameType type,
    Ptr lower, Ptr upper, std::optional<NativeFrameComparison> comparison, bool native_rows_allow_empty,
    bool native_range_semantics, WindowFrameExclusion exclusion, NativeFrameDirection lower_direction,
    NativeFrameDirection upper_direction) {
    if (static_cast<unsigned>(exclusion) > static_cast<unsigned>(WindowFrameExclusion::Ties))
        throw std::invalid_argument("invalid window frame exclusion");
    if (native_rows_allow_empty && !(type == RowFrame))
        throw std::invalid_argument("native empty-frame semantics requires ROWS");
    if (native_range_semantics && !(type == RangeFrame))
        throw std::invalid_argument("native RANGE semantics requires RANGE");
    const bool native_bounds = native_range_semantics || native_rows_allow_empty || type == GroupsFrame;
    if ((lower_direction != NativeFrameDirection::Infer && (!native_bounds || special(lower))) ||
        (upper_direction != NativeFrameDirection::Infer && (!native_bounds || special(upper))))
        throw std::invalid_argument("explicit frame direction requires a native value boundary");
    auto origin = capture_origin();
    auto children = BinaryLike<WindowFrame>::prepare_children(access, Children{std::move(lower), std::move(upper)});
    std::optional<StoredComparison> stored;
    if (comparison) stored.emplace(comparison->lower ? access.member(comparison->lower) : cppgc::Member<const Expression>{},
        comparison->upper ? access.member(comparison->upper) : cppgc::Member<const Expression>{}, comparison->greater);
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(qualify_native(type), std::move(stored),
        native_rows_allow_empty, native_range_semantics, static_cast<int32_t>(exclusion), lower_direction, upper_direction))}};
}
Expression::Children SpecifiedWindowFrame::value_boundary() const {
    Children result; for (const auto &e : children()) if (!special(e)) result.push_back(e); return result;
}
bool SpecifiedWindowFrame::is_unbounded() const {
    return dynamic_cast<const UnboundedPreceding *>(lower().operator->()) && dynamic_cast<const UnboundedFollowing *>(upper().operator->());
}
bool SpecifiedWindowFrame::comparison_matches_input() const {
    return native_comparison() && native_comparison()->lower && native_comparison()->upper &&
        lower()->fast_equals(*native_comparison()->lower) && upper()->fast_equals(*native_comparison()->upper);
}
TypeCheckResult SpecifiedWindowFrame::check_boundary(const Ptr &e, const std::string &location) const {
    if (special(e)) return {};
    if (!e->foldable()) return mismatch("SPECIFIED_WINDOW_FRAME_WITHOUT_FOLDABLE", {{"location", location}, {"expression", sql_expr(*e)}});
    if (!frame_type().input_type().accepts_type(e->data_type())) return mismatch("SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE",
        {{"location", location}, {"exprType", e->data_type().ToString()}, {"expectedType", frame_type().input_type().sql()}});
    return {};
}
TypeCheckResult SpecifiedWindowFrame::check_input_data_types() const {
    auto lower_check = check_boundary(lower(), "lower"); if (lower_check.is_failure()) return lower_check;
    auto upper_check = check_boundary(upper(), "upper"); if (upper_check.is_failure()) return upper_check;
    if (dynamic_cast<const UnboundedFollowing *>(lower().operator->()) || dynamic_cast<const UnboundedPreceding *>(upper().operator->()))
        return mismatch("SPECIFIED_WINDOW_FRAME_INVALID_BOUND", {{"upper", sql_expr(*upper())}, {"lower", sql_expr(*lower())}});
    if (special(lower()) || special(upper())) return {};
    // Native RANGE has no same-offset-type or lower<=upper obligation.
    // Its per-bound ORDER arithmetic is authenticated by WindowSpecDefinition.
    if (native_range_semantics() || frame_type() == GroupsFrame ||
        native_frame_direction(true) != NativeFrameDirection::Infer ||
        native_frame_direction(false) != NativeFrameDirection::Infer) return {};
    if (!lower()->data_type().EqualsIncludingCollation(upper()->data_type())) return mismatch("SPECIFIED_WINDOW_FRAME_DIFF_TYPES",
        {{"lower", sql_expr(*lower())}, {"upper", sql_expr(*upper())}, {"lowerType", lower()->data_type().ToString()}, {"upperType", upper()->data_type().ToString()}});
    if (!comparison_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND", {}};
    if (native_comparison()->greater && !native_rows_allow_empty()) return mismatch("SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON", {{"comparison", "less than or equal"}});
    return {};
}
PlanningBorrow<const SpecifiedWindowFrame> SpecifiedWindowFrame::with_native_comparison(NativeFrameComparison binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<SpecifiedWindowFrame>::make(access, frame_type(), lower(), upper(), std::move(binding), native_rows_allow_empty(), native_range_semantics(), exclusion(), native_frame_direction(true), native_frame_direction(false)); });
    result->copy_tags_from(*this); return result;
}
PlanningBorrow<const SpecifiedWindowFrame> SpecifiedWindowFrame::with_native_row_semantics(
    NativeFrameDirection lower_direction, NativeFrameDirection upper_direction) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<SpecifiedWindowFrame>::make(access, frame_type(), lower(), upper(), native_comparison(),
            true, native_range_semantics(), exclusion(), lower_direction, upper_direction);
    });
    result->copy_tags_from(*this);
    return result;
}
PlanningBorrow<const SpecifiedWindowFrame> SpecifiedWindowFrame::with_native_range_semantics(
    NativeFrameDirection lower_direction, NativeFrameDirection upper_direction) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<SpecifiedWindowFrame>::make(access, frame_type(), lower(), upper(), native_comparison(),
            native_rows_allow_empty(), true, exclusion(), lower_direction, upper_direction);
    });
    result->copy_tags_from(*this);
    return result;
}
PlanningBorrow<const SpecifiedWindowFrame> SpecifiedWindowFrame::with_exclusion(WindowFrameExclusion exclusion) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<SpecifiedWindowFrame>::make(access, frame_type(), lower(), upper(), native_comparison(),
            native_rows_allow_empty(), native_range_semantics(), exclusion,
            native_frame_direction(true), native_frame_direction(false));
    });
    result->copy_tags_from(*this);
    return result;
}
Expression::Ptr SpecifiedWindowFrame::copy_with_children(Children c) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<SpecifiedWindowFrame>::make(access, frame_type(), c.at(0), c.at(1), native_comparison(), native_rows_allow_empty(), native_range_semantics(), exclusion(), native_frame_direction(true), native_frame_direction(false)); }
bool SpecifiedWindowFrame::same_parameters(const Expression &p) const {
    const auto &other = static_cast<const SpecifiedWindowFrame &>(p); return exclusion() == other.exclusion() && frame_type() == other.frame_type() && native_rows_allow_empty() == other.native_rows_allow_empty() && native_range_semantics() == other.native_range_semantics() && native_comparison() == other.native_comparison() &&
        native_frame_direction(true) == other.native_frame_direction(true) &&
        native_frame_direction(false) == other.native_frame_direction(false);
}
size_t SpecifiedWindowFrame::parameter_hash() const {
    return (static_cast<size_t>(exclusion()) << 4) ^ std::hash<std::string>{}(frame_type().sql()) ^
        (native_rows_allow_empty() ? 4 : 0) ^ (native_range_semantics() ? 8 : 0) ^
        (native_comparison() ? (native_comparison()->greater ? 2 : 1) : 0) ^
        (static_cast<size_t>(native_frame_direction(true)) << 8) ^
        (static_cast<size_t>(native_frame_direction(false)) << 10);
}
std::string SpecifiedWindowFrame::sql() const {
    const auto boundary = [&](const Ptr &e, bool start) {
        return special(e) ? e->sql() : e->sql() +
            (native_frame_direction(start) == NativeFrameDirection::Preceding ? " PRECEDING" : " FOLLOWING");
    };
    std::string suffix;
    switch (exclusion()) {
    case WindowFrameExclusion::NoOthers: break;
    case WindowFrameExclusion::CurrentRow: suffix = " EXCLUDE CURRENT ROW"; break;
    case WindowFrameExclusion::Group: suffix = " EXCLUDE GROUP"; break;
    case WindowFrameExclusion::Ties: suffix = " EXCLUDE TIES"; break;
    }
    return frame_type().sql() + " BETWEEN " + boundary(lower(), true) + " AND " + boundary(upper(), false) + suffix;
}
WindowSpecDefinition::Prepared WindowSpecDefinition::prepare(PlanningOwnerAccess &access, Children partitions,
    SortOrder::Ordering orders, PlanningBorrow<const WindowFrame> frame, std::optional<NativeRangeFrameBinding> binding) {
    auto origin = capture_origin();
    Children children = partitions;
    if (!frame) throw std::invalid_argument("null window frame");
    for (const auto &e : partitions) if (!e) throw std::invalid_argument("null window partition expression");
    for (const auto &e : orders) { if (!e) throw std::invalid_argument("null window order"); children.push_back(e); }
    children.push_back(frame);
    std::vector<cppgc::Member<const Expression>> stored_partitions, stored_children;
    std::vector<cppgc::Member<const SortOrder>> stored_orders;
    stored_partitions.reserve(partitions.size()); stored_children.reserve(children.size()); stored_orders.reserve(orders.size());
    for (const auto &e : partitions) stored_partitions.push_back(access.member(e));
    for (const auto &e : children) stored_children.push_back(access.member(e));
    for (const auto &e : orders) stored_orders.push_back(access.member(e));
    std::optional<QualifiedNative<NativeRangeFrameBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored_partitions), std::move(stored_orders),
        access.member(frame), std::move(native), std::move(stored_children), false))}};
}
bool WindowSpecDefinition::resolved() const {
    std::call_once(resolved_once_, [&] { fields_.get<5>() = children_resolved() &&
        dynamic_cast<const SpecifiedWindowFrame *>(frame_specification().operator->()) && check_input_data_types().is_success(); });
    return fields_.get<5>();
}
bool WindowSpecDefinition::binding_matches_input() const {
    const auto *frame = dynamic_cast<const SpecifiedWindowFrame *>(frame_specification().operator->());
    if (!frame || order_spec().size() != 1 || !frame->is_value_bound() || !native_binding()) return false;
    const auto values = frame->value_boundary();
    const auto binding = *native_binding();
    if (!order_spec()[0]->child()->resolved() ||
        !order_spec()[0]->data_type().EqualsIncludingCollation(binding.order_type) ||
        (binding.second_offset_type && values.size() != 2)) return false;
    for (size_t i = 0; i < values.size(); ++i) {
        const auto &expected = i == 1 && binding.second_offset_type ? *binding.second_offset_type : binding.offset_type;
        if (!values[i]->resolved() || !values[i]->data_type().EqualsIncludingCollation(expected)) return false;
    }
    return true;
}
TypeCheckResult WindowSpecDefinition::check_input_data_types() const {
    if (dynamic_cast<const UnspecifiedFrame *>(frame_specification().operator->())) throw std::logic_error("Cannot use an UnspecifiedFrame. This should have been converted during analysis.");
    const auto *frame = dynamic_cast<const SpecifiedWindowFrame *>(frame_specification().operator->());
    if (!frame || !(frame->frame_type() == RangeFrame)) return {};
    if (!frame->is_unbounded() && order_spec().empty()) return mismatch("RANGE_FRAME_WITHOUT_ORDER");
    if (frame->is_value_bound() && order_spec().size() > 1) {
        std::string orders; for (const auto &e : order_spec()) { if (!orders.empty()) orders += ','; orders += e->simple_string(); }
        return mismatch("RANGE_FRAME_MULTI_ORDER", {{"orderSpec", orders}});
    }
    if (frame->is_value_bound()) {
        if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_RANGE_FRAME_NOT_BOUND", {}};
        if (!native_binding()->accepted) return mismatch("RANGE_FRAME_INVALID_TYPE", {{"orderSpecType", order_spec()[0]->data_type().ToString()},
            {"valueBoundaryType", frame->value_boundary()[0]->data_type().ToString()}});
    }
    return {};
}
PlanningBorrow<const WindowSpecDefinition> WindowSpecDefinition::with_native_binding(NativeRangeFrameBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<WindowSpecDefinition>::make(access, Children(partition_spec().begin(), partition_spec().end()), SortOrder::Ordering(order_spec().begin(), order_spec().end()), frame_specification(), std::move(binding)); });
    result->copy_tags_from(*this); return result;
}
Expression::Ptr WindowSpecDefinition::copy_with_children(Children c) const {
    auto access = execution::CurrentAccess::get();
    if (c.size() != this->children().size()) throw std::invalid_argument("WindowSpecDefinition child arity");
    Children partitions(c.begin(), c.begin() + partition_spec().size()); SortOrder::Ordering orders;
    for (size_t i = partition_spec().size(); i + 1 < c.size(); ++i) {
        auto order = access.cast<const SortOrder>(c[i]); if (!order) throw std::invalid_argument("window spec requires SortOrder"); orders.push_back(std::move(order));
    }
    auto frame = access.cast<const WindowFrame>(c.back()); if (!frame) throw std::invalid_argument("window spec requires WindowFrame");
    return NodeFactory<WindowSpecDefinition>::make(access, std::move(partitions), std::move(orders), std::move(frame), native_binding());
}
bool WindowSpecDefinition::same_parameters(const Expression &p) const {
    const auto &other = static_cast<const WindowSpecDefinition &>(p);
    return partition_spec().size() == other.partition_spec().size() && order_spec().size() == other.order_spec().size() && native_binding() == other.native_binding();
}
size_t WindowSpecDefinition::parameter_hash() const {
    size_t hash = partition_spec().size() ^ (order_spec().size() << 4);
    if (native_binding()) {
        const auto binding = *native_binding();
        hash ^= size_t(binding.order_type.Hash()) ^ size_t(binding.offset_type.Hash()) ^ size_t(binding.accepted);
        if (binding.second_offset_type) hash ^= size_t(binding.second_offset_type->Hash()) << 1;
    }
    return hash;
}
std::string WindowSpecDefinition::sql() const {
    std::string text = "(";
    const auto append = [&](const auto &expressions, const std::string &prefix) {
        if (expressions.empty()) return;
        if (text.size() > 1) text += ' ';
        text += prefix;
        for (size_t i = 0; i < expressions.size(); ++i) { if (i) text += ", "; text += expressions[i]->sql(); }
    };
    append(partition_spec(), "PARTITION BY "); append(order_spec(), "ORDER BY ");
    if (text.size() > 1) text += ' '; return text + frame_specification()->sql() + ')';
}
bool WindowExpression::has_window_expression(const Expression &e) {
    return e.exists([](const Ptr &p) { return dynamic_cast<const WindowExpression *>(p.operator->()) != nullptr; });
}
bool WindowExpression::expression_to_ignore_nulls(const Expression &e, const std::string &source) {
    if (e.fast_equals(*Literal::true_literal())) return true;
    if (e.fast_equals(*Literal::false_literal())) return false;
    throw WindowDescriptionError("INVALID_PARAMETER_VALUE.BOOLEAN", {{"functionName", quote_resolution_name({source})}, {"parameter", "`ignoreNulls`"}, {"invalidValue", sql_expr(e)}});
}
Expression::Ptr WindowExpression::copy_with_children(Children c) const {
    auto access = execution::CurrentAccess::get();
    auto spec = access.cast<const WindowSpecDefinition>(c.at(1));
    if (!spec) throw std::invalid_argument("WindowExpression requires WindowSpecDefinition");
    return NodeFactory<WindowExpression>::make(access, c.at(0), std::move(spec));
}
} // namespace lemo::catalyst
