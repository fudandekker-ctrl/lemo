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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"

namespace lemo::catalyst {
namespace {
template<class T> bool is(const JoinType::Ptr &type) { auto access=CurrentAccess::get();return bool(access.cast<const T>(type)); }
// JoinType is a sealed metadata family. Keep complete Product fields in code
// and JSON diagnostics; to_string remains the source human-readable display.
std::string join_type_code(const JoinType::Ptr &type) {
    auto access = CurrentAccess::get();
    if (const auto existence = access.cast<const ExistenceJoin>(type))
        return "ExistenceJoin(" + existence->exists()->as_code() + ')';
    if (const auto mark = access.cast<const NullableMarkJoin>(type))
        return "NullableMarkJoin(" + mark->exists()->as_code() + ')';
    if (const auto natural = access.cast<const NaturalJoin>(type))
        return "NaturalJoin(" + join_type_code(natural->type()) + ')';
    if (const auto using_join = access.cast<const UsingJoin>(type)) {
        std::string result = "UsingJoin(" + join_type_code(using_join->type()) + ",Seq(";
        const auto columns = using_join->using_columns();
        for (size_t i = 0; i < columns.size(); ++i) {
            if (i) result += ',';
            result += AnyTreeNode::quote_json(columns[i]);
        }
        return result + "))";
    }
    return type->to_string();
}
std::string join_type_json(const JoinType::Ptr &type) {
    const auto quote = [](const std::string &value) { return AnyTreeNode::quote_json(value); };
    auto access = CurrentAccess::get();
    if (const auto existence = access.cast<const ExistenceJoin>(type))
        return "{\"product-class\":\"ExistenceJoin\",\"exists\":" + existence->exists()->to_json() + '}';
    if (const auto mark = access.cast<const NullableMarkJoin>(type))
        return "{\"product-class\":\"NullableMarkJoin\",\"exists\":" + mark->exists()->to_json() + '}';
    if (const auto natural = access.cast<const NaturalJoin>(type))
        return "{\"product-class\":\"NaturalJoin\",\"tpe\":" + join_type_json(natural->type()) + '}';
    if (const auto using_join = access.cast<const UsingJoin>(type)) {
        std::string result = "{\"product-class\":\"UsingJoin\",\"tpe\":" + join_type_json(using_join->type()) + ",\"usingColumns\":[";
        const auto columns = using_join->using_columns();
        for (size_t i = 0; i < columns.size(); ++i) {
            if (i) result += ',';
            result += quote(columns[i]);
        }
        return result + "]}";
    }
    return "{\"object\":" + quote(type->to_string()) + '}';
}
std::string hint_info_code(const std::optional<HintInfo> &hint) {
    if (!hint) return "None";
    return "Some(HintInfo(" + (hint->strategy ? "Some(" + AnyTreeNode::quote_json(hint->strategy->display_name()) + ')' : "None") + "))";
}
std::string hint_info_json(const std::optional<HintInfo> &hint) {
    if (!hint) return "null";
    return "{\"strategy\":" + (hint->strategy ? AnyTreeNode::quote_json(hint->strategy->display_name()) : "null") + '}';
}
size_t hint_hash(const JoinHint &hint) {
    size_t hash=0;
    for (const auto &side : {hint.left_hint,hint.right_hint}) {
        const auto value=side ? std::hash<std::string>{}(side->strategy ? side->strategy->display_name() : "empty strategy")+1 : 0;
        hash^=value+0x9e3779b9+(hash<<6)+(hash>>2);
    }
    return hash;
}
}
Join::GCArgs Join::prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,JoinType::Ptr type,std::optional<Expression::Ptr> condition,JoinHint hint) {
    Children raw{std::move(left),std::move(right)};
    auto origin=capture_origin();
    auto children=BinaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
    if (!type) throw std::invalid_argument("null Join type");
    if (condition && !*condition) throw std::invalid_argument("null Join condition");
    StoredCondition stored;
    if (condition) stored=access.member(*condition);
    return {std::move(origin),std::move(children),{access.member(type),std::move(stored),qualify_native(std::move(hint)),std::nullopt}};
}
Join::Join(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :BinaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Attributes Join::compute_output(const JoinType::Ptr &type,Attributes left,Attributes right) {
    if (!type) throw std::invalid_argument("null Join type");
    if (const auto existence=CurrentAccess::get().cast<const ExistenceJoin>(type)) { left.push_back(existence->exists());return left; }
    if (const auto mark=CurrentAccess::get().cast<const NullableMarkJoin>(type)) { left.push_back(mark->exists());return left; }
    if (LeftExistence::unapply(type)) return left;
    if (is<RightOuter>(type) || is<FullOuter>(type)) for (auto &attribute : left) attribute=attribute->with_nullability(true);
    if (is<LeftOuter>(type) || is<LeftSingle>(type) || is<FullOuter>(type)) for (auto &attribute : right) attribute=attribute->with_nullability(true);
    left.insert(left.end(),right.begin(),right.end());
    return left;
}
LogicalPlan::Attributes Join::metadata_output() const {
    auto result=left()->metadata_output();
    if (LeftExistence::unapply(join_type()) || is<NullableMarkJoin>(join_type())) return result;
    const auto right_metadata=right()->metadata_output();
    result.insert(result.end(),right_metadata.begin(),right_metadata.end());
    return result;
}
std::optional<int64_t> Join::max_rows() const {
    if (is<LeftSemi>(join_type()) || is<LeftAnti>(join_type())) return left()->max_rows();
    if (!(is<Inner>(join_type()) || is<Cross>(join_type()) || is<FullOuter>(join_type()) ||
        is<LeftOuter>(join_type()) || is<RightOuter>(join_type()) || is<LeftSingle>(join_type()))) return {};
    auto l=left()->max_rows(),r=right()->max_rows();
    if (!l || !r) return {};
    BigInt min=0;
    if (is<LeftOuter>(join_type()) || is<LeftSingle>(join_type())) min=*l;
    else if (is<RightOuter>(join_type())) min=*r;
    else if (is<FullOuter>(join_type())) min=BigInt(*l)+*r;
    BigInt result=BigInt(*l)* *r;
    if (result<min) result=min;
    if (result<std::numeric_limits<int64_t>::min() || result>std::numeric_limits<int64_t>::max()) return {};
    return result.convert_to<int64_t>();
}
bool Join::duplicate_resolved() const { return left()->output_set().intersect(right()->output_set()).empty(); }
bool Join::resolved_except_natural() const {
    auto &cached=fields_.get<3>();
    if (!cached) {
        const auto values=expressions();
        const auto predicate=condition();
        const bool result=children_resolved() &&
            std::all_of(values.begin(),values.end(),[](const Expression::Ptr &e) { return e->resolved(); }) &&
            duplicate_resolved() && (!predicate || (*predicate)->data_type().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN));
        cached=result;
    }
    return *cached;
}
bool Join::resolved() const {
    return !(is<NaturalJoin>(join_type()) || is<UsingJoin>(join_type())) && resolved_except_natural();
}
ExpressionSet Join::compute_valid_constraints(const ConstraintOptions &options) const {
    if (is<InnerLike>(join_type())) {
        auto result=left()->constraints(options).concat(right()->constraints(options).iterator());
        return condition() ? result.concat(ExpressionSet(split_conjunctive_predicates(*condition())).iterator()) : result;
    }
    if (is<LeftSemi>(join_type()) && condition()) {
        return left()->constraints(options).concat(ExpressionSet(split_conjunctive_predicates(*condition())).iterator());
    }
    if (LeftExistence::unapply(join_type()) || is<LeftOuter>(join_type()) || is<LeftSingle>(join_type())) return left()->constraints(options);
    if (is<RightOuter>(join_type())) return right()->constraints(options);
    return {};
}
std::vector<TreePattern> Join::node_patterns() const {
    std::vector<TreePattern> result{TreePattern::JOIN};
    if (is<InnerLike>(join_type())) result.push_back(TreePattern::INNER_LIKE_JOIN);
    else if (is<LeftOuter>(join_type()) || is<FullOuter>(join_type()) || is<RightOuter>(join_type()) || is<LeftSingle>(join_type())) result.push_back(TreePattern::OUTER_JOIN);
    else if (LeftSemiOrAnti::unapply(join_type())) result.push_back(TreePattern::LEFT_SEMI_OR_ANTI_JOIN);
    else if (is<NaturalJoin>(join_type()) || is<UsingJoin>(join_type())) result.push_back(TreePattern::NATURAL_LIKE_JOIN);
    return result;
}
LogicalPlan::Ptr Join::do_canonicalize() const {
    auto access=CurrentAccess::get();
    auto normalized=access.cast<const Join>(QueryPlan<LogicalPlan>::do_canonicalize());
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Join>::make(planning_access,normalized->left(),normalized->right(),normalized->join_type(),normalized->condition(),JoinHint::NONE); }();
}
LogicalPlan::Ptr Join::copy_with_children(Children children) const {
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Join>::make(planning_access,children.at(0),children.at(1),join_type(),condition(),hint()); }();
}
LogicalPlan::Ptr Join::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=(condition() ? 1u : 0u)) throw std::invalid_argument("Join condition arity");
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Join>::make(planning_access,left(),right(),join_type(),condition() ? std::optional<Expression::Ptr>(expressions.at(0)) : std::nullopt,hint()); }();
}
bool Join::same_parameters(const LogicalPlan &other) const {
    const auto &join=static_cast<const Join &>(other);
    return *join_type()==*join.join_type() && hint()==join.hint() && bool(condition())==bool(join.condition()) &&
        (!condition() || (*condition())->fast_equals(**join.condition()));
}
size_t Join::parameter_hash() const { return join_type()->hash_code() ^ hint_hash(hint()) ^ (condition() ? (*condition())->hash_code()+1 : 0); }
std::string Join::arg_string(int32_t fields) const {
    auto result=join_type()->to_string();
    if (condition()) result+=", "+(*condition())->simple_string(fields);
    if (!hint().is_empty()) result+=", "+hint().to_string();
    return result;
}
std::string Join::code_arguments() const {
    return left()->as_code()+','+right()->as_code()+','+join_type_code(join_type())+','+
        (condition() ? "Some("+(*condition())->as_code()+')' : "None")+",JoinHint("+
        hint_info_code(hint().left_hint)+','+hint_info_code(hint().right_hint)+')';
}
AnyTreeNode::JsonFields Join::json_fields() const {
    return {{"left",left()->to_json()},{"right",right()->to_json()},{"joinType",join_type_json(join_type())},
        {"condition",condition() ? (*condition())->to_json() : "null"},
        {"hint","{\"leftHint\":"+hint_info_json(hint().left_hint)+",\"rightHint\":"+hint_info_json(hint().right_hint)+'}'}};
}
} // namespace lemo::catalyst
