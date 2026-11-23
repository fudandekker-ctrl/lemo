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
namespace {
template<class T> bool is(const JoinType::Ptr &type) { return dynamic_cast<const T *>(type.get()) != nullptr; }
size_t hint_hash(const JoinHint &hint) {
    size_t hash=0;
    for (const auto &side : {hint.left_hint,hint.right_hint}) {
        const auto value=side ? std::hash<std::string>{}(side->strategy ? side->strategy->display_name() : "empty strategy")+1 : 0;
        hash^=value+0x9e3779b9+(hash<<6)+(hash>>2);
    }
    return hash;
}
}
Join::Join(Ptr left,Ptr right,JoinType::Ptr type,std::optional<Expression::Ptr> condition,JoinHint hint)
    : BinaryNode(std::move(left),std::move(right)),join_type_(std::move(type)),condition_(std::move(condition)),hint_(std::move(hint)) {
    if (!join_type_) throw std::invalid_argument("null Join type");
    if (condition_ && !*condition_) throw std::invalid_argument("null Join condition");
}
LogicalPlan::Attributes Join::compute_output(const JoinType::Ptr &type,Attributes left,Attributes right) {
    if (!type) throw std::invalid_argument("null Join type");
    if (const auto *existence=dynamic_cast<const ExistenceJoin *>(type.get())) { left.push_back(existence->exists());return left; }
    if (LeftExistence::unapply(type)) return left;
    if (is<RightOuter>(type) || is<FullOuter>(type)) for (auto &attribute : left) attribute=attribute->with_nullability(true);
    if (is<LeftOuter>(type) || is<LeftSingle>(type) || is<FullOuter>(type)) for (auto &attribute : right) attribute=attribute->with_nullability(true);
    left.insert(left.end(),right.begin(),right.end());
    return left;
}
LogicalPlan::Attributes Join::metadata_output() const {
    auto result=left()->metadata_output();
    if (LeftExistence::unapply(join_type_)) return result;
    const auto right_metadata=right()->metadata_output();
    result.insert(result.end(),right_metadata.begin(),right_metadata.end());
    return result;
}
std::optional<int64_t> Join::max_rows() const {
    if (is<LeftSemi>(join_type_) || is<LeftAnti>(join_type_)) return left()->max_rows();
    if (!(is<Inner>(join_type_) || is<Cross>(join_type_) || is<FullOuter>(join_type_) ||
        is<LeftOuter>(join_type_) || is<RightOuter>(join_type_) || is<LeftSingle>(join_type_))) return {};
    auto l=left()->max_rows(),r=right()->max_rows();
    if (!l || !r) return {};
    BigInt min=0;
    if (is<LeftOuter>(join_type_) || is<LeftSingle>(join_type_)) min=*l;
    else if (is<RightOuter>(join_type_)) min=*r;
    else if (is<FullOuter>(join_type_)) min=BigInt(*l)+*r;
    BigInt result=BigInt(*l)* *r;
    if (result<min) result=min;
    if (result<std::numeric_limits<int64_t>::min() || result>std::numeric_limits<int64_t>::max()) return {};
    return result.convert_to<int64_t>();
}
bool Join::duplicate_resolved() const { return left()->output_set().intersect(right()->output_set()).empty(); }
bool Join::resolved_except_natural() const {
    std::call_once(resolved_except_natural_once_,[&] {
        resolved_except_natural_=children_resolved() &&
            std::all_of(expressions().begin(),expressions().end(),[](const Expression::Ptr &e) { return e->resolved(); }) &&
            duplicate_resolved() && (!condition_ || (*condition_)->data_type().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN));
    });
    return resolved_except_natural_;
}
bool Join::resolved() const {
    return !(is<NaturalJoin>(join_type_) || is<UsingJoin>(join_type_)) && resolved_except_natural();
}
ExpressionSet Join::compute_valid_constraints(const ConstraintOptions &options) const {
    if (is<InnerLike>(join_type_)) {
        auto result=left()->constraints(options).concat(right()->constraints(options).iterator());
        return condition_ ? result.concat(ExpressionSet(split_conjunctive_predicates(*condition_)).iterator()) : result;
    }
    if (is<LeftSemi>(join_type_) && condition_) {
        return left()->constraints(options).concat(ExpressionSet(split_conjunctive_predicates(*condition_)).iterator());
    }
    if (LeftExistence::unapply(join_type_) || is<LeftOuter>(join_type_) || is<LeftSingle>(join_type_)) return left()->constraints(options);
    if (is<RightOuter>(join_type_)) return right()->constraints(options);
    return {};
}
std::vector<TreePattern> Join::node_patterns() const {
    std::vector<TreePattern> result{TreePattern::JOIN};
    if (is<InnerLike>(join_type_)) result.push_back(TreePattern::INNER_LIKE_JOIN);
    else if (is<LeftOuter>(join_type_) || is<FullOuter>(join_type_) || is<RightOuter>(join_type_) || is<LeftSingle>(join_type_)) result.push_back(TreePattern::OUTER_JOIN);
    else if (LeftSemiOrAnti::unapply(join_type_)) result.push_back(TreePattern::LEFT_SEMI_OR_ANTI_JOIN);
    else if (is<NaturalJoin>(join_type_) || is<UsingJoin>(join_type_)) result.push_back(TreePattern::NATURAL_LIKE_JOIN);
    return result;
}
LogicalPlan::Ptr Join::do_canonicalize() const {
    auto normalized=std::static_pointer_cast<const Join>(QueryPlan<LogicalPlan>::do_canonicalize());
    return std::make_shared<Join>(normalized->left(),normalized->right(),normalized->join_type_,normalized->condition_,JoinHint::NONE);
}
LogicalPlan::Ptr Join::copy_with_children(Children children) const {
    return std::make_shared<Join>(children.at(0),children.at(1),join_type_,condition_,hint_);
}
LogicalPlan::Ptr Join::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=(condition_ ? 1u : 0u)) throw std::invalid_argument("Join condition arity");
    return std::make_shared<Join>(left(),right(),join_type_,condition_ ? std::optional<Expression::Ptr>(expressions.at(0)) : std::nullopt,hint_);
}
bool Join::same_parameters(const LogicalPlan &other) const {
    const auto &join=static_cast<const Join &>(other);
    return *join_type_==*join.join_type_ && hint_==join.hint_ && bool(condition_)==bool(join.condition_) &&
        (!condition_ || (*condition_)->fast_equals(**join.condition_));
}
size_t Join::parameter_hash() const { return join_type_->hash_code() ^ hint_hash(hint_) ^ (condition_ ? (*condition_)->hash_code()+1 : 0); }
std::string Join::arg_string(size_t fields) const {
    auto result=join_type_->to_string();
    if (condition_) result+=", "+(*condition_)->simple_string(fields);
    if (!hint_.is_empty()) result+=", "+hint_.to_string();
    return result;
}
std::string Join::code_arguments() const {
    return left()->as_code()+','+right()->as_code()+','+join_type_->to_string()+','+
        (condition_ ? (*condition_)->as_code() : "None")+','+hint_.to_string();
}
AnyTreeNode::JsonFields Join::json_fields() const {
    return {{"left",left()->to_json()},{"right",right()->to_json()},{"joinType",quote_json(join_type_->to_string())},
        {"condition",condition_ ? (*condition_)->to_json() : "null"},{"hint",quote_json(hint_.to_string())}};
}
} // namespace cspark::catalyst
