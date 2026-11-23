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
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"

namespace cspark::catalyst {
namespace {
Expression::Children aggregate_children(const std::shared_ptr<const AggregateFunction> &function,const std::optional<Expression::Ptr> &filter) {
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
std::shared_ptr<const AggregateExpression> AggregateFunction::to_aggregate_expression(bool distinct,std::optional<Ptr> filter) const {
    return std::make_shared<AggregateExpression>(std::static_pointer_cast<const AggregateFunction>(self()),AggregateMode::Complete,distinct,std::move(filter));
}
std::string AggregateFunction::sql(bool distinct) const {
    std::string result=pretty_name()+"("+(distinct?"DISTINCT ":"");
    for(size_t i=0;i<children().size();++i){if(i)result+=", ";result+=children()[i]->sql();}
    return result+')';
}
std::string AggregateFunction::to_agg_string(bool distinct) const { return pretty_name()+(distinct?"(distinct ":"(")+arg_string(std::numeric_limits<size_t>::max())+')'; }
AggregateExpression::AggregateExpression(std::shared_ptr<const AggregateFunction> function,AggregateMode mode,bool distinct,
    std::optional<Ptr> filter,ExprId id)
    : function_(std::move(function)),mode_(mode),distinct_(distinct),filter_(std::move(filter)),result_id_(id),children_(aggregate_children(function_,filter_)) {
    (void)mode_name(mode_);
}
AttributePtr AggregateExpression::result_attribute() const {
    std::call_once(result_once_,[&] {
        const auto name=function_->to_agg_string(false);
        if(function_->resolved()) result_attribute_=std::make_shared<AttributeReference>(name,data_type(),nullable(),Metadata{},result_id_,std::vector<std::string>{},type_annotations());
        else result_attribute_=UnresolvedAttribute::quoted(name);
    });
    return result_attribute_;
}
AttributeSet AggregateExpression::filter_attributes() const { return filter_ ? (*filter_)->references() : AttributeSet{}; }
AttributeSet AggregateExpression::references() const {
    std::call_once(references_once_,[&] {
        AttributeSet result;
        if(mode_==AggregateMode::Partial || mode_==AggregateMode::Complete) result=function_->references();
        else for(const auto &attribute:function_->input_agg_buffer_attributes()) result=result.added(attribute);
        result=result.united(filter_attributes());
        references_=std::move(result);
    });
    return references_;
}
bool AggregateExpression::contains_aggregate(const Expression &expression) {
    return expression.exists([](const Ptr&e){return dynamic_cast<const AggregateExpression*>(e.get())!=nullptr;});
}
bool AggregateExpression::same_parameters(const Expression &other) const {
    const auto &aggregate=static_cast<const AggregateExpression&>(other);
    return mode_==aggregate.mode_ && distinct_==aggregate.distinct_ && result_id_==aggregate.result_id_;
}
size_t AggregateExpression::parameter_hash() const { return result_id_.hash_code() ^ (static_cast<size_t>(mode_)<<1) ^ static_cast<size_t>(distinct_); }
Expression::Ptr AggregateExpression::copy_with_children(Children children) const {
    if(children.size()!=children_.size())throw std::invalid_argument("AggregateExpression arity");
    auto function=std::dynamic_pointer_cast<const AggregateFunction>(children.at(0));
    if(!function)throw std::invalid_argument("AggregateExpression requires AggregateFunction");
    return std::make_shared<AggregateExpression>(std::move(function),mode_,distinct_,filter_?std::optional<Ptr>(children.at(1)):std::nullopt,result_id_);
}
Expression::Ptr AggregateExpression::compute_canonicalized() const {
    Expression::Ptr function=function_;
    if(mode_==AggregateMode::PartialMerge || mode_==AggregateMode::Final) {
        function=function->transform([](const Ptr&e)->std::optional<Ptr>{
            if(const auto *attribute=dynamic_cast<const AttributeReference*>(e.get()))return attribute->with_expr_id(ExprId(0));
            return {};
        });
    }
    auto canonical=std::dynamic_pointer_cast<const AggregateFunction>(function->canonicalized());
    if(!canonical)throw std::logic_error("aggregate function canonicalized to a different expression family");
    return std::make_shared<AggregateExpression>(std::move(canonical),mode_,distinct_,filter_?std::optional<Ptr>((*filter_)->canonicalized()):std::nullopt,ExprId(0));
}
std::string AggregateExpression::sql() const {
    return function_->sql(distinct_)+(filter_?" FILTER (WHERE "+(*filter_)->sql()+')':"");
}
std::string AggregateExpression::arg_string(size_t fields) const {
    const auto prefix=mode_==AggregateMode::Partial?"partial_":mode_==AggregateMode::PartialMerge?"merge_":"";
    return prefix+function_->to_agg_string(distinct_)+(filter_?" FILTER (WHERE "+(*filter_)->simple_string(fields)+')':"");
}
std::string AggregateExpression::code_arguments() const { return function_->as_code()+','+mode_name(mode_)+','+(distinct_?"true":"false")+','+(filter_?(*filter_)->as_code():"None")+','+std::to_string(result_id_.id); }
AnyTreeNode::JsonFields AggregateExpression::json_fields() const {
    return {{"aggregateFunction",function_->to_json()},{"mode",quote_json(mode_name(mode_))},{"isDistinct",distinct_?"true":"false"},{"filter",filter_?(*filter_)->to_json():"null"},{"resultId",std::to_string(result_id_.id)}};
}
} // namespace cspark::catalyst
