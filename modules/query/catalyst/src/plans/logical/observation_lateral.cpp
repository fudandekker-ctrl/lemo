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
CollectMetrics::GCArgs CollectMetrics::prepare(PlanningOwnerAccess &access,std::string name,Metrics metrics,Ptr child,int64_t dataframe_id) {
    Children raw{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
    StoredMetrics stored;stored.reserve(metrics.size());
    for (const auto &e:metrics) { if (!e) throw std::invalid_argument("null CollectMetrics expression");stored.push_back(access.member(e)); }
    return {std::move(origin),std::move(children),{std::move(name),std::move(stored),dataframe_id,std::nullopt}};
}
CollectMetrics::CollectMetrics(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
bool CollectMetrics::resolved() const {
    auto &cached=fields_.get<3>();if (!cached) {
        const auto values=metrics();
        const bool result=!name().empty() && !values.empty() && std::all_of(values.begin(),values.end(),[](const auto &e){return e->resolved();}) && children_resolved();
        cached=result;
    }return *cached;
}
LogicalPlan::Ptr CollectMetrics::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != metrics().size()) throw std::invalid_argument("CollectMetrics expression arity");
    Metrics metrics;
    for (const auto &e : expressions) {
        auto named = CurrentAccess::get().cast<const NamedExpression>(e);
        if (!named) throw std::invalid_argument("CollectMetrics requires named metrics");
        metrics.push_back(std::move(named));
    }
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CollectMetrics>::make(planning_access,name(), std::move(metrics), child(), dataframe_id()); }();
}
LogicalPlan::Ptr CollectMetrics::do_canonicalize() const {
    auto canonical = CurrentAccess::get().cast<const CollectMetrics>(UnaryNode::do_canonicalize());
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CollectMetrics>::make(planning_access,canonical->name(), canonical->metrics(), canonical->child(), 0); }();
}
bool CollectMetrics::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const CollectMetrics &>(p);
    if (name() != other.name() || dataframe_id() != other.dataframe_id() || metrics().size() != other.metrics().size()) return false;
    for (size_t i = 0; i < metrics().size(); ++i) if (!metrics()[i]->fast_equals(*other.metrics()[i])) return false;
    return true;
}
size_t CollectMetrics::parameter_hash() const {
    size_t hash = std::hash<std::string>{}(name()) ^ std::hash<int64_t>{}(dataframe_id());
    for (const auto &e : metrics()) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
std::string CollectMetrics::arg_string(int32_t fields) const {
    std::string text = name() + ", [";
    for (size_t i = 0; i < metrics().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) text += ','; text += metrics()[i]->simple_string(fields);
    }
    if (metrics().size() > lemo::catalyst::diagnostic_field_count(fields)) text += "...";
    return text + "], " + std::to_string(dataframe_id());
}
CollectMetrics::JsonFields CollectMetrics::json_fields() const {
    std::string values = "[";
    for (const auto &metric : metrics()) { if (values.size() > 1) values += ','; values += metric->to_json(); }
    return {{"name", quote_json(name())}, {"metrics", values + ']'},
            {"metricCount", std::to_string(metrics().size())}, {"dataframeId", std::to_string(dataframe_id())}};
}
LateralJoin::GCArgs LateralJoin::prepare(PlanningOwnerAccess &access,Ptr left,PlanningBorrow<const LateralSubquery> right,JoinType::Ptr type,std::optional<ExprPtr> condition) {
    Children raw{std::move(left)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
    if (!right || !type || (condition && !*condition)) throw std::invalid_argument("null LateralJoin field");
    if (!access.cast<const Inner>(type) && !access.cast<const Cross>(type) && !access.cast<const LeftOuter>(type)) throw std::invalid_argument("Unsupported lateral join type "+type->to_string());
    StoredCondition stored;if (condition) stored=access.member(*condition);
    return {std::move(origin),std::move(children),{access.member(right),access.member(type),std::move(stored),std::nullopt,std::nullopt,std::nullopt}};
}
LateralJoin::LateralJoin(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Attributes LateralJoin::all_attributes() const {
    auto attrs = left()->output(); const auto right_attrs = right()->plan()->output();
    attrs.insert(attrs.end(), right_attrs.begin(), right_attrs.end()); return attrs;
}
LogicalPlan::Attributes LateralJoin::output() const {
    auto attrs = left()->output();
    const bool outer = bool(CurrentAccess::get().cast<const LeftOuter>(join_type()));
    for (const auto &a : right()->plan()->output()) attrs.push_back(outer ? a->with_nullability(true) : a);
    return attrs;
}
LogicalPlan::Named LateralJoin::resolve_children(const std::vector<std::string> &parts, const Resolver &resolver) const {
    auto access=CurrentAccess::get();auto &attrs=fields_.get<4>();
    if (!attrs) attrs.emplace(FieldCodec<AttributeSeq>::store(access,AttributeSeq::from_normal_output(all_attributes())));
    if (auto found=FieldRead<AttributeSeqStored>::read(access,*attrs).resolve(parts,resolver)) return found;
    auto &metadata=fields_.get<5>();
    if (!metadata) {
        auto values=left()->metadata_output();const auto right_values=right()->plan()->metadata_output();
        values.insert(values.end(),right_values.begin(),right_values.end());
        metadata.emplace(FieldCodec<AttributeSeq>::store(access,AttributeSeq(std::move(values))));
    }
    return FieldRead<AttributeSeqStored>::read(access,*metadata).resolve(parts,resolver);
}
bool LateralJoin::resolved() const {
    auto &cached=fields_.get<3>();if (!cached) {
        const auto values=expressions();const auto predicate=condition();
        const bool result=children_resolved() && std::all_of(values.begin(),values.end(),[](const auto &e){return e->resolved();}) && duplicate_resolved() && (!predicate || (*predicate)->data_type()==duckdb::LogicalType::BOOLEAN);
        cached=result;
    }return *cached;
}
AttributeSet LateralJoin::produced_attributes() const {
    const auto attrs = right()->plan()->output(); return AttributeSet::from_expressions(Expressions(attrs.begin(), attrs.end()));
}
LogicalPlan::Expressions LateralJoin::expression_arguments() const {
    Expressions result{right()}; if (condition()) result.push_back(*condition()); return result;
}
LogicalPlan::Ptr LateralJoin::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != (condition() ? 2 : 1)) throw std::invalid_argument("LateralJoin expression arity");
    auto right = CurrentAccess::get().cast<const LateralSubquery>(expressions.at(0));
    if (!right) throw std::invalid_argument("LateralJoin requires LateralSubquery");
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LateralJoin>::make(planning_access,left(), std::move(right), join_type(), condition() ? std::optional<ExprPtr>(expressions.at(1)) : std::nullopt); }();
}
bool LateralJoin::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const LateralJoin &>(p);
    return *join_type() == *other.join_type() && right()->fast_equals(*other.right()) && bool(condition()) == bool(other.condition()) &&
        (!condition() || (*condition())->fast_equals(**other.condition()));
}
size_t LateralJoin::parameter_hash() const {
    return join_type()->hash_code() ^ right()->hash_code() ^ (condition() ? (*condition())->hash_code() : 0);
}
std::string LateralJoin::arg_string(int32_t fields) const {
    return right()->simple_string(fields) + ", " + join_type()->to_string() +
        (condition() ? ", " + (*condition())->simple_string(fields) : "");
}
std::string LateralJoin::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' + quote_json(join_type()->to_string()) + ',' + (condition() ? (*condition())->as_code() : "null");
}
LateralJoin::JsonFields LateralJoin::json_fields() const {
    return {{"left", left()->to_json()}, {"right", right()->to_json()}, {"joinType", quote_json(join_type()->to_string())},
        {"condition", condition() ? (*condition())->to_json() : "null"}};
}
} // namespace lemo::catalyst
