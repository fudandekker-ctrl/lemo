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
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
namespace cspark::catalyst {
namespace {
TypeCheckResult mismatch(std::string condition, std::map<std::string, std::string> parameters = {}) {
    return {TypeCheckResult::Kind::DataTypeMismatch, std::move(condition), std::move(parameters)};
}
bool special(const Expression::Ptr &e) { return dynamic_cast<const SpecialFrameBoundary *>(e.get()) != nullptr; }
std::string sql_expr(const Expression &e) { return AnyTreeNode::quote_json(e.sql()); }
}
SpecifiedWindowFrame::SpecifiedWindowFrame(FrameType type, Ptr lower, Ptr upper, std::optional<NativeFrameComparison> comparison)
    : BinaryLike(Children{std::move(lower), std::move(upper)}), type_(type), comparison_(std::move(comparison)) {}
Expression::Children SpecifiedWindowFrame::value_boundary() const {
    Children result; for (const auto &e : children()) if (!special(e)) result.push_back(e); return result;
}
bool SpecifiedWindowFrame::is_unbounded() const {
    return dynamic_cast<const UnboundedPreceding *>(lower().get()) && dynamic_cast<const UnboundedFollowing *>(upper().get());
}
bool SpecifiedWindowFrame::comparison_matches_input() const {
    return comparison_ && comparison_->lower && comparison_->upper &&
        lower()->fast_equals(*comparison_->lower) && upper()->fast_equals(*comparison_->upper);
}
TypeCheckResult SpecifiedWindowFrame::check_boundary(const Ptr &e, const std::string &location) const {
    if (special(e)) return {};
    if (!e->foldable()) return mismatch("SPECIFIED_WINDOW_FRAME_WITHOUT_FOLDABLE", {{"location", location}, {"expression", sql_expr(*e)}});
    if (!type_.input_type().accepts_type(e->data_type())) return mismatch("SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE",
        {{"location", location}, {"exprType", e->data_type().ToString()}, {"expectedType", type_.input_type().sql()}});
    return {};
}
TypeCheckResult SpecifiedWindowFrame::check_input_data_types() const {
    auto lower_check = check_boundary(lower(), "lower"); if (lower_check.is_failure()) return lower_check;
    auto upper_check = check_boundary(upper(), "upper"); if (upper_check.is_failure()) return upper_check;
    if (dynamic_cast<const UnboundedFollowing *>(lower().get()) || dynamic_cast<const UnboundedPreceding *>(upper().get()))
        return mismatch("SPECIFIED_WINDOW_FRAME_INVALID_BOUND", {{"upper", sql_expr(*upper())}, {"lower", sql_expr(*lower())}});
    if (special(lower()) || special(upper())) return {};
    if (!lower()->data_type().EqualsIncludingCollation(upper()->data_type())) return mismatch("SPECIFIED_WINDOW_FRAME_DIFF_TYPES",
        {{"lower", sql_expr(*lower())}, {"upper", sql_expr(*upper())}, {"lowerType", lower()->data_type().ToString()}, {"upperType", upper()->data_type().ToString()}});
    if (!comparison_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND", {}};
    if (comparison_->greater) return mismatch("SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON", {{"comparison", "less than or equal"}});
    return {};
}
std::shared_ptr<const SpecifiedWindowFrame> SpecifiedWindowFrame::with_native_comparison(NativeFrameComparison binding) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return std::make_shared<SpecifiedWindowFrame>(type_, lower(), upper(), std::move(binding)); });
    result->copy_tags_from(*this); return result;
}
Expression::Ptr SpecifiedWindowFrame::copy_with_children(Children c) const { return std::make_shared<SpecifiedWindowFrame>(type_, c.at(0), c.at(1), comparison_); }
bool SpecifiedWindowFrame::same_parameters(const Expression &p) const {
    const auto &other = static_cast<const SpecifiedWindowFrame &>(p); return type_ == other.type_ && comparison_ == other.comparison_;
}
size_t SpecifiedWindowFrame::parameter_hash() const { return std::hash<std::string>{}(type_.sql()) ^ (comparison_ ? (comparison_->greater ? 2 : 1) : 0); }
std::string SpecifiedWindowFrame::sql() const {
    const auto boundary = [](const Ptr &e) { return special(e) ? e->sql() : e->sql() + " FOLLOWING"; };
    return type_.sql() + " BETWEEN " + boundary(lower()) + " AND " + boundary(upper());
}
WindowSpecDefinition::WindowSpecDefinition(Children partitions, SortOrder::Ordering orders, std::shared_ptr<const WindowFrame> frame,
    std::optional<NativeRangeFrameBinding> binding)
    : partitions_(std::move(partitions)), orders_(std::move(orders)), frame_(std::move(frame)), binding_(std::move(binding)), children_(partitions_) {
    if (!frame_) throw std::invalid_argument("null window frame");
    for (const auto &e : partitions_) if (!e) throw std::invalid_argument("null window partition expression");
    for (const auto &e : orders_) { if (!e) throw std::invalid_argument("null window order"); children_.push_back(e); }
    children_.push_back(frame_);
}
bool WindowSpecDefinition::resolved() const {
    std::call_once(resolved_once_, [&] { resolved_ = children_resolved() &&
        dynamic_cast<const SpecifiedWindowFrame *>(frame_.get()) && check_input_data_types().is_success(); });
    return resolved_;
}
bool WindowSpecDefinition::binding_matches_input() const {
    const auto *frame = dynamic_cast<const SpecifiedWindowFrame *>(frame_.get());
    if (!frame || orders_.size() != 1 || !frame->is_value_bound() || !binding_) return false;
    const auto values = frame->value_boundary();
    return orders_[0]->child()->resolved() && values[0]->resolved() &&
        orders_[0]->data_type().EqualsIncludingCollation(binding_->order_type) && values[0]->data_type().EqualsIncludingCollation(binding_->offset_type);
}
TypeCheckResult WindowSpecDefinition::check_input_data_types() const {
    if (dynamic_cast<const UnspecifiedFrame *>(frame_.get())) throw std::logic_error("Cannot use an UnspecifiedFrame. This should have been converted during analysis.");
    const auto *frame = dynamic_cast<const SpecifiedWindowFrame *>(frame_.get());
    if (!frame || !(frame->frame_type() == RangeFrame)) return {};
    if (!frame->is_unbounded() && orders_.empty()) return mismatch("RANGE_FRAME_WITHOUT_ORDER");
    if (frame->is_value_bound() && orders_.size() > 1) {
        std::string orders; for (const auto &e : orders_) { if (!orders.empty()) orders += ','; orders += e->simple_string(); }
        return mismatch("RANGE_FRAME_MULTI_ORDER", {{"orderSpec", orders}});
    }
    if (frame->is_value_bound()) {
        if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_RANGE_FRAME_NOT_BOUND", {}};
        if (!binding_->accepted) return mismatch("RANGE_FRAME_INVALID_TYPE", {{"orderSpecType", orders_[0]->data_type().ToString()},
            {"valueBoundaryType", frame->value_boundary()[0]->data_type().ToString()}});
    }
    return {};
}
std::shared_ptr<const WindowSpecDefinition> WindowSpecDefinition::with_native_binding(NativeRangeFrameBinding binding) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return std::make_shared<WindowSpecDefinition>(partitions_, orders_, frame_, std::move(binding)); });
    result->copy_tags_from(*this); return result;
}
Expression::Ptr WindowSpecDefinition::copy_with_children(Children c) const {
    if (c.size() != children_.size()) throw std::invalid_argument("WindowSpecDefinition child arity");
    Children partitions(c.begin(), c.begin() + partitions_.size()); SortOrder::Ordering orders;
    for (size_t i = partitions_.size(); i + 1 < c.size(); ++i) {
        auto order = std::dynamic_pointer_cast<const SortOrder>(c[i]); if (!order) throw std::invalid_argument("window spec requires SortOrder"); orders.push_back(std::move(order));
    }
    auto frame = std::dynamic_pointer_cast<const WindowFrame>(c.back()); if (!frame) throw std::invalid_argument("window spec requires WindowFrame");
    return std::make_shared<WindowSpecDefinition>(std::move(partitions), std::move(orders), std::move(frame), binding_);
}
bool WindowSpecDefinition::same_parameters(const Expression &p) const {
    const auto &other = static_cast<const WindowSpecDefinition &>(p);
    return partitions_.size() == other.partitions_.size() && orders_.size() == other.orders_.size() && binding_ == other.binding_;
}
size_t WindowSpecDefinition::parameter_hash() const {
    size_t hash = partitions_.size() ^ (orders_.size() << 4);
    if (binding_) hash ^= size_t(binding_->order_type.Hash()) ^ size_t(binding_->offset_type.Hash()) ^ size_t(binding_->accepted);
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
    append(partitions_, "PARTITION BY "); append(orders_, "ORDER BY ");
    if (text.size() > 1) text += ' '; return text + frame_->sql() + ')';
}
bool WindowExpression::has_window_expression(const Expression &e) {
    return e.exists([](const Ptr &p) { return dynamic_cast<const WindowExpression *>(p.get()) != nullptr; });
}
bool WindowExpression::expression_to_ignore_nulls(const Expression &e, const std::string &source) {
    if (e.fast_equals(*Literal::true_literal())) return true;
    if (e.fast_equals(*Literal::false_literal())) return false;
    throw WindowDescriptionError("INVALID_PARAMETER_VALUE.BOOLEAN", {{"functionName", quote_resolution_name({source})}, {"parameter", "`ignoreNulls`"}, {"invalidValue", sql_expr(e)}});
}
Expression::Ptr WindowExpression::copy_with_children(Children c) const {
    auto spec = std::dynamic_pointer_cast<const WindowSpecDefinition>(c.at(1));
    if (!spec) throw std::invalid_argument("WindowExpression requires WindowSpecDefinition");
    return std::make_shared<WindowExpression>(c.at(0), std::move(spec));
}
} // namespace cspark::catalyst
