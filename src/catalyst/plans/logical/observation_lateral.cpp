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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
CollectMetrics::CollectMetrics(std::string name, Metrics metrics, Ptr child, int64_t dataframe_id)
    : UnaryNode(std::move(child)), name_(std::move(name)), metrics_(std::move(metrics)), dataframe_id_(dataframe_id) {
    for (const auto &e : metrics_) if (!e) throw std::invalid_argument("null CollectMetrics expression");
}
bool CollectMetrics::resolved() const {
    std::call_once(resolved_once_, [&] { resolved_ = !name_.empty() && !metrics_.empty() &&
        std::all_of(metrics_.begin(), metrics_.end(), [](const auto &e) { return e->resolved(); }) && children_resolved(); });
    return resolved_;
}
LogicalPlan::Ptr CollectMetrics::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != metrics_.size()) throw std::invalid_argument("CollectMetrics expression arity");
    Metrics metrics;
    for (const auto &e : expressions) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(e);
        if (!named) throw std::invalid_argument("CollectMetrics requires named metrics");
        metrics.push_back(std::move(named));
    }
    return std::make_shared<CollectMetrics>(name_, std::move(metrics), child(), dataframe_id_);
}
LogicalPlan::Ptr CollectMetrics::do_canonicalize() const {
    auto canonical = std::dynamic_pointer_cast<const CollectMetrics>(UnaryNode::do_canonicalize());
    return std::make_shared<CollectMetrics>(canonical->name_, canonical->metrics_, canonical->child(), 0);
}
bool CollectMetrics::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const CollectMetrics &>(p);
    if (name_ != other.name_ || dataframe_id_ != other.dataframe_id_ || metrics_.size() != other.metrics_.size()) return false;
    for (size_t i = 0; i < metrics_.size(); ++i) if (!metrics_[i]->fast_equals(*other.metrics_[i])) return false;
    return true;
}
size_t CollectMetrics::parameter_hash() const {
    size_t hash = std::hash<std::string>{}(name_) ^ std::hash<int64_t>{}(dataframe_id_);
    for (const auto &e : metrics_) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
std::string CollectMetrics::arg_string(size_t fields) const {
    std::string text = name_ + ", [";
    for (size_t i = 0; i < metrics_.size() && i < fields; ++i) {
        if (i) text += ','; text += metrics_[i]->simple_string(fields);
    }
    if (metrics_.size() > fields) text += "...";
    return text + "], " + std::to_string(dataframe_id_);
}
CollectMetrics::JsonFields CollectMetrics::json_fields() const {
    return {{"name", quote_json(name_)}, {"metricCount", std::to_string(metrics_.size())},
            {"dataframeId", std::to_string(dataframe_id_)}};
}
LateralJoin::LateralJoin(Ptr left, std::shared_ptr<const LateralSubquery> right, JoinType::Ptr type,
                         std::optional<ExprPtr> condition)
    : UnaryNode(std::move(left)), right_(std::move(right)), type_(std::move(type)), condition_(std::move(condition)) {
    if (!right_ || !type_ || (condition_ && !*condition_)) throw std::invalid_argument("null LateralJoin field");
    if (!dynamic_cast<const Inner *>(type_.get()) && !dynamic_cast<const Cross *>(type_.get()) &&
        !dynamic_cast<const LeftOuter *>(type_.get())) throw std::invalid_argument("Unsupported lateral join type " + type_->to_string());
}
LogicalPlan::Attributes LateralJoin::all_attributes() const {
    auto attrs = left()->output(); const auto right_attrs = right_->plan()->output();
    attrs.insert(attrs.end(), right_attrs.begin(), right_attrs.end()); return attrs;
}
LogicalPlan::Attributes LateralJoin::output() const {
    auto attrs = left()->output();
    const bool outer = dynamic_cast<const LeftOuter *>(type_.get()) != nullptr;
    for (const auto &a : right_->plan()->output()) attrs.push_back(outer ? a->with_nullability(true) : a);
    return attrs;
}
LogicalPlan::Named LateralJoin::resolve_children(const std::vector<std::string> &parts, const Resolver &resolver) const {
    std::call_once(attrs_once_, [&] { attrs_ = std::make_unique<AttributeSeq>(AttributeSeq::from_normal_output(all_attributes())); });
    if (auto found = attrs_->resolve(parts, resolver)) return found;
    std::call_once(metadata_once_, [&] {
        auto attrs = left()->metadata_output(); const auto right_attrs = right_->plan()->metadata_output();
        attrs.insert(attrs.end(), right_attrs.begin(), right_attrs.end());
        metadata_ = std::make_unique<AttributeSeq>(std::move(attrs));
    });
    return metadata_->resolve(parts, resolver);
}
bool LateralJoin::resolved() const {
    std::call_once(resolved_once_, [&] { resolved_ = children_resolved() &&
        std::all_of(expressions().begin(), expressions().end(), [](const auto &e) { return e->resolved(); }) &&
        duplicate_resolved() && (!condition_ || (*condition_)->data_type() == duckdb::LogicalType::BOOLEAN); });
    return resolved_;
}
AttributeSet LateralJoin::produced_attributes() const {
    const auto attrs = right_->plan()->output(); return AttributeSet::from_expressions(Expressions(attrs.begin(), attrs.end()));
}
LogicalPlan::Expressions LateralJoin::expression_arguments() const {
    Expressions result{right_}; if (condition_) result.push_back(*condition_); return result;
}
LogicalPlan::Ptr LateralJoin::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != (condition_ ? 2 : 1)) throw std::invalid_argument("LateralJoin expression arity");
    auto right = std::dynamic_pointer_cast<const LateralSubquery>(expressions.at(0));
    if (!right) throw std::invalid_argument("LateralJoin requires LateralSubquery");
    return std::make_shared<LateralJoin>(left(), std::move(right), type_, condition_ ? std::optional<ExprPtr>(expressions.at(1)) : std::nullopt);
}
bool LateralJoin::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const LateralJoin &>(p);
    return *type_ == *other.type_ && right_->fast_equals(*other.right_) && bool(condition_) == bool(other.condition_) &&
        (!condition_ || (*condition_)->fast_equals(**other.condition_));
}
size_t LateralJoin::parameter_hash() const {
    return type_->hash_code() ^ right_->hash_code() ^ (condition_ ? (*condition_)->hash_code() : 0);
}
std::string LateralJoin::arg_string(size_t fields) const {
    return right_->simple_string(fields) + ", " + type_->to_string() +
        (condition_ ? ", " + (*condition_)->simple_string(fields) : "");
}
LateralJoin::JsonFields LateralJoin::json_fields() const {
    return {{"joinType", quote_json(type_->to_string())}, {"hasCondition", condition_ ? "true" : "false"}};
}
} // namespace cspark::catalyst
