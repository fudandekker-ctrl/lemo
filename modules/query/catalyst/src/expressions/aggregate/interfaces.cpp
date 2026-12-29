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
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"

namespace lemo::catalyst {
namespace {
Expression::Children aggregate_children(const PlanningBorrow<const AggregateFunction> &function,const std::optional<Expression::Ptr> &filter) {
    if (!function || (filter && !*filter)) throw std::invalid_argument("null aggregate function/filter");
    Expression::Children result{function};if(filter)result.push_back(*filter);return result;
}
std::string mode_name(AggregateMode mode) {
    switch(mode) {
    case AggregateMode::Partial:return "Partial";
    case AggregateMode::PartialMerge:return "PartialMerge";
    case AggregateMode::Final:return "Final";
    case AggregateMode::Complete:return "Complete";
    }
    throw std::invalid_argument("invalid AggregateMode");
}
}
PlanningBorrow<const Literal> AggregateFunction::checked_default_result() const {
    if (!resolved()) throw std::invalid_argument("empty-input aggregate requires current native binding");
    const auto value = default_result();
    if (value && !value->can_supply_type(*this))
        throw std::logic_error("aggregate default does not match the bound result type");
    return value;
}
PlanningBorrow<const AggregateExpression> AggregateFunction::to_aggregate_expression(bool distinct,std::optional<Ptr> filter) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<AggregateExpression>::make(access, access.cast<const AggregateFunction>(self()), AggregateMode::Complete, distinct, std::move(filter));
}
std::string AggregateFunction::sql(bool distinct) const {
    std::string result=pretty_name()+"("+(distinct?"DISTINCT ":"");
    for(size_t i=0;i<children().size();++i){if(i)result+=", ";result+=children()[i]->sql();}
    return result+')';
}
std::string AggregateFunction::to_agg_string(bool distinct) const { return pretty_name()+(distinct?"(distinct ":"(")+arg_string(std::numeric_limits<int32_t>::max())+')'; }
AggregateExpression::GCArgs AggregateExpression::prepare(PlanningOwnerAccess &access, PlanningBorrow<const AggregateFunction> function,
        AggregateMode mode, bool distinct, std::optional<Ptr> filter, ExprId id) {
    auto origin = capture_origin();
    auto children = aggregate_children(function, filter);
    auto stored_function = access.member(function);
    auto stored_filter = FieldCodec<std::optional<Ptr>>::store(access, filter);
    auto stored_children = FieldCodec<Children>::store(access, children);
    (void)mode_name(mode);
    return {std::move(origin), Fields(std::make_tuple(stored_function, mode, distinct, std::move(stored_filter), id, std::move(stored_children)))};
}
AggregateExpression::AggregateExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}

AttributePtr AggregateExpression::result_attribute() const {
    std::call_once(result_once_,[&] {
        const auto name=aggregate_function()->to_agg_string(false);
        auto access = execution::CurrentAccess::get();
        AttributePtr result;
        if(aggregate_function()->resolved()) result = NodeFactory<AttributeReference>::make(access, name,data_type(),nullable(),Metadata{},result_id(),std::vector<std::string>{},type_annotations());
        else result = UnresolvedAttribute::quoted(name);
        cache_.get<0>() = access.member(result);
    });
    auto access = execution::CurrentAccess::get(); return access.local(cache_.get<0>());
}
AttributeSet AggregateExpression::filter_attributes() const { return filter() ? (*filter())->references() : AttributeSet{}; }
AttributeSet AggregateExpression::references() const {
    std::call_once(references_once_,[&] {
        AttributeSet result;
        if(mode()==AggregateMode::Partial || mode()==AggregateMode::Complete) result=aggregate_function()->references();
        else for(const auto &attribute:aggregate_function()->input_agg_buffer_attributes()) result=result.added(attribute);
        result=result.united(filter_attributes());
        auto access = execution::CurrentAccess::get();
        cache_.get<1>().emplace(FieldCodec<AttributeSet>::store(access, std::move(result)));
    });
    auto access = execution::CurrentAccess::get(); return FieldRead<AttributeSetStored>::read(access, *cache_.get<1>());
}
bool AggregateExpression::contains_aggregate(const Expression &expression) {
    return expression.exists([](const Ptr&e){return dynamic_cast<const AggregateExpression*>(&*e)!=nullptr;});
}
bool AggregateExpression::same_parameters(const Expression &other) const {
    const auto &aggregate=static_cast<const AggregateExpression&>(other);
    return mode()==aggregate.mode() && is_distinct()==aggregate.is_distinct() && result_id()==aggregate.result_id();
}
size_t AggregateExpression::parameter_hash() const { return result_id().hash_code() ^ (static_cast<size_t>(mode())<<1) ^ static_cast<size_t>(is_distinct()); }
Expression::Ptr AggregateExpression::copy_with_children(Children children) const {
    if(children.size()!=this->children().size())throw std::invalid_argument("AggregateExpression arity");
    auto access = execution::CurrentAccess::get();
    auto function=access.cast<const AggregateFunction>(children.at(0));
    if(!function)throw std::invalid_argument("AggregateExpression requires AggregateFunction");
    return NodeFactory<AggregateExpression>::make(access, std::move(function),mode(),is_distinct(),filter()?std::optional<Ptr>(children.at(1)):std::nullopt,result_id());
}
Expression::Ptr AggregateExpression::compute_canonicalized() const {
    Expression::Ptr function=aggregate_function();
    if(mode()==AggregateMode::PartialMerge || mode()==AggregateMode::Final) {
        function=function->transform([](const Ptr&e)->std::optional<Ptr>{
            if(const auto *attribute=dynamic_cast<const AttributeReference*>(&*e))return attribute->with_expr_id(ExprId(0));
            return {};
        });
    }
    auto access = execution::CurrentAccess::get();
    auto canonical=access.cast<const AggregateFunction>(function->canonicalized());
    if(!canonical)throw std::logic_error("aggregate function canonicalized to a different expression family");
    return NodeFactory<AggregateExpression>::make(access, std::move(canonical),mode(),is_distinct(),filter()?std::optional<Ptr>((*filter())->canonicalized()):std::nullopt,ExprId(0));
}
std::string AggregateExpression::sql() const {
    return aggregate_function()->sql(is_distinct())+(filter()?" FILTER (WHERE "+(*filter())->sql()+')':"");
}
std::string AggregateExpression::arg_string(int32_t fields) const {
    const auto prefix=mode()==AggregateMode::Partial?"partial_":mode()==AggregateMode::PartialMerge?"merge_":"";
    return prefix+aggregate_function()->to_agg_string(is_distinct())+(filter()?" FILTER (WHERE "+(*filter())->simple_string(fields)+')':"");
}
std::string AggregateExpression::code_arguments() const { return aggregate_function()->as_code()+','+mode_name(mode())+','+(is_distinct()?"true":"false")+','+(filter()?(*filter())->as_code():"None")+','+std::to_string(result_id().id); }
AnyTreeNode::JsonFields AggregateExpression::json_fields() const {
    return {{"aggregateFunction",aggregate_function()->to_json()},{"mode",quote_json(mode_name(mode()))},{"isDistinct",is_distinct()?"true":"false"},{"filter",filter()?(*filter())->to_json():"null"},{"resultId",std::to_string(result_id().id)}};
}
} // namespace lemo::catalyst
