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
#include "cspark/catalyst/expressions/window_expressions.hpp"

namespace cspark::catalyst {
Aggregate::Aggregate(Expressions grouping,AggregateList aggregates,Ptr child,std::shared_ptr<const AggregateHint> hint)
    : UnaryNode(std::move(child)),grouping_(std::move(grouping)),aggregates_(std::move(aggregates)),hint_(std::move(hint)) {
    for(const auto &e:grouping_)if(!e)throw std::invalid_argument("null Aggregate grouping expression");
    for(const auto &e:aggregates_)if(!e)throw std::invalid_argument("null Aggregate output expression");
}
LogicalPlan::Attributes Aggregate::output() const {
    Attributes result;for(const auto &e:aggregates_)result.push_back(e->to_attribute());return result;
}
LogicalPlan::Expressions Aggregate::expression_arguments() const {
    auto result=grouping_;result.insert(result.end(),aggregates_.begin(),aggregates_.end());return result;
}
bool Aggregate::resolved() const {
    std::call_once(aggregate_resolved_once_,[&] {
        bool window=false;
        for (const auto &e : aggregates_) {
            if (e->exists([](const Expression::Ptr &node) {
                return dynamic_cast<const WindowExpression *>(node.get()) != nullptr;
            })) { window = true; break; }
        }
        aggregate_resolved_=std::all_of(expressions().begin(),expressions().end(),[](const Expression::Ptr&e){return e->resolved();})&&children_resolved()&&!window;
    });
    return aggregate_resolved_;
}
ExpressionSet Aggregate::compute_valid_constraints(const ConstraintOptions &options) const {
    AggregateList non_aggregate;
    for(const auto &e:aggregates_)if(!AggregateExpression::contains_aggregate(*e))non_aggregate.push_back(e);
    return get_all_valid_constraints(non_aggregate,options,options.null_safe_equality);
}
bool Aggregate::group_only() const {
    if(grouping_.empty())return false;
    return std::all_of(aggregates_.begin(),aggregates_.end(),[&](const Named&e){
        auto alias=std::dynamic_pointer_cast<const Alias>(e);Expression::Ptr expression=alias?alias->child():e;
        return expression->foldable()||std::any_of(grouping_.begin(),grouping_.end(),[&](const Expression::Ptr&g){return expression->semantic_equals(*g);});
    });
}
LogicalPlan::Ptr Aggregate::copy_with_children(Children children) const { return std::make_shared<Aggregate>(grouping_,aggregates_,children.at(0),hint_); }
LogicalPlan::Ptr Aggregate::copy_with_expressions(Expressions expressions) const {
    if(expressions.size()!=grouping_.size()+aggregates_.size())throw std::invalid_argument("Aggregate expression field arity");
    Expressions grouping(expressions.begin(),expressions.begin()+grouping_.size());AggregateList aggregates;
    for(auto it=expressions.begin()+grouping_.size();it!=expressions.end();++it){
        auto named=std::dynamic_pointer_cast<const NamedExpression>(*it);if(!named)throw std::invalid_argument("Aggregate requires NamedExpression outputs");aggregates.push_back(std::move(named));
    }
    return std::make_shared<Aggregate>(std::move(grouping),std::move(aggregates),child(),hint_);
}
bool Aggregate::same_parameters(const LogicalPlan &other) const {
    const auto &aggregate=static_cast<const Aggregate&>(other);
    if(hint_!=aggregate.hint_||grouping_.size()!=aggregate.grouping_.size()||aggregates_.size()!=aggregate.aggregates_.size())return false;
    for(size_t i=0;i<grouping_.size();++i)if(!grouping_[i]->fast_equals(*aggregate.grouping_[i]))return false;
    for(size_t i=0;i<aggregates_.size();++i)if(!aggregates_[i]->fast_equals(*aggregate.aggregates_[i]))return false;
    return true;
}
size_t Aggregate::parameter_hash() const {
    size_t hash=std::hash<const AggregateHint*>{}(hint_.get())^grouping_.size();
    for(const auto&e:expression_arguments())hash^=e->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);return hash;
}
std::string Aggregate::arg_string(size_t fields) const {
    std::string result="[";for(size_t i=0;i<std::min(fields,grouping_.size());++i){if(i)result+=", ";result+=grouping_[i]->simple_string(fields);}result+="], [";
    for(size_t i=0;i<std::min(fields,aggregates_.size());++i){if(i)result+=", ";result+=aggregates_[i]->simple_string(fields);}return result+']';
}
std::string Aggregate::code_arguments() const { return arg_string(std::numeric_limits<size_t>::max())+','+child()->as_code(); }
AnyTreeNode::JsonFields Aggregate::json_fields() const {
    auto encode=[](const auto &items){std::string result="[";for(size_t i=0;i<items.size();++i){if(i)result+=',';result+=items[i]->to_json();}return result+']';};
    return {{"groupingExpressions",encode(grouping_)},{"aggregateExpressions",encode(aggregates_)},{"child",child()->to_json()},{"hint",hint_?quote_json("AggregateHint"):"null"}};
}
} // namespace cspark::catalyst
