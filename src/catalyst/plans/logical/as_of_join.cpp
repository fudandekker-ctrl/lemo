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
#include "cspark/catalyst/plans/logical/as_of_join.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/predicates.hpp"
namespace cspark::catalyst {
AsOfJoin::AsOfJoin(Ptr l,Ptr r,Expression::Ptr asof,std::optional<Expression::Ptr> condition,JoinType::Ptr type,
    Expression::Ptr order,std::optional<Expression::Ptr> assertion)
    : BinaryNode(std::move(l),std::move(r)),as_of_condition_(std::move(asof)),condition_(std::move(condition)),
      join_type_(std::move(type)),order_expression_(std::move(order)),tolerance_assertion_(std::move(assertion)) {
    if (!as_of_condition_ || !order_expression_ || (condition_ && !*condition_) || (tolerance_assertion_ && !*tolerance_assertion_))
        throw std::invalid_argument("null AsOfJoin expression");
    if (!join_type_ || !(dynamic_cast<const Inner *>(join_type_.get()) || dynamic_cast<const LeftOuter *>(join_type_.get())))
        throw std::invalid_argument("Unsupported as-of join type");
}
LogicalPlan::Expressions AsOfJoin::expression_arguments() const {
    Expressions result{as_of_condition_};
    if (condition_) result.push_back(*condition_);
    result.push_back(order_expression_);
    if (tolerance_assertion_) result.push_back(*tolerance_assertion_);
    return result;
}
LogicalPlan::Ptr AsOfJoin::copy_with_expressions(Expressions e) const {
    if (e.size() != 2+size_t(condition_.has_value())+size_t(tolerance_assertion_.has_value()))
        throw std::invalid_argument("AsOfJoin expression arity");
    size_t i=1;std::optional<Expression::Ptr> condition,assertion;
    if (condition_) condition=e[i++];
    const auto order=e[i++];if(tolerance_assertion_)assertion=e[i];
    return std::make_shared<AsOfJoin>(left(),right(),e[0],condition,join_type_,order,assertion);
}
LogicalPlan::Ptr AsOfJoin::copy_with_children(Children c) const {
    return std::make_shared<AsOfJoin>(c.at(0),c.at(1),as_of_condition_,condition_,join_type_,order_expression_,tolerance_assertion_);
}
bool AsOfJoin::resolved() const {
    if (!children_resolved() || !duplicate_resolved()) return false;
    for (const auto &e : expressions()) if (!e->resolved()) return false;
    if (as_of_condition_->data_type()!=duckdb::LogicalType::BOOLEAN || (condition_ && (*condition_)->data_type()!=duckdb::LogicalType::BOOLEAN)) return false;
    if (tolerance_assertion_) {
        if (!(*tolerance_assertion_)->foldable()) return false;
        // Native binding folds this assertion before publishing the analyzed LP.
        // Retain no evaluator/session in a plan and never calculate SQL here.
        const auto literal=std::dynamic_pointer_cast<const Literal>(*tolerance_assertion_);
        if (!literal || literal->data_type()!=duckdb::LogicalType::BOOLEAN || literal->value().IsNull()) return false;
        return literal->value().GetValue<bool>();
    }
    return true;
}
bool AsOfJoin::same_parameters(const LogicalPlan &p) const {
    const auto &o=static_cast<const AsOfJoin &>(p);
    if (!(*join_type_==*o.join_type_) || condition_.has_value()!=o.condition_.has_value() || tolerance_assertion_.has_value()!=o.tolerance_assertion_.has_value()) return false;
    if (!as_of_condition_->fast_equals(*o.as_of_condition_) || !order_expression_->fast_equals(*o.order_expression_)) return false;
    return (!condition_ || (*condition_)->fast_equals(**o.condition_)) && (!tolerance_assertion_ || (*tolerance_assertion_)->fast_equals(**o.tolerance_assertion_));
}
size_t AsOfJoin::parameter_hash() const {
    size_t h=join_type_->hash_code();for(const auto &e:expression_arguments())h^=e->hash_code()+(h<<6)+(h>>2);return h;
}
std::shared_ptr<const AsOfJoin> AsOfJoin::create(Ptr left,Ptr right,Expression::Ptr l,Expression::Ptr r,
    std::optional<Expression::Ptr> condition,JoinType::Ptr type,std::optional<Expression::Ptr> tolerance,
    bool exact,AsOfJoinDirection direction,const AsOfJoinBackend &backend) {
    if (!l || !r || (tolerance && !*tolerance)) throw std::invalid_argument("null AsOfJoin factory argument");
    Expression::Ptr base,order;
    if (direction==Backward) {
        base=exact ? Expression::Ptr(std::make_shared<GreaterThanOrEqual>(l,r)) : Expression::Ptr(std::make_shared<GreaterThan>(l,r));
        order=backend.subtract(l,r);
    } else if (direction==Forward) {
        base=exact ? Expression::Ptr(std::make_shared<LessThanOrEqual>(l,r)) : Expression::Ptr(std::make_shared<LessThan>(l,r));
        order=backend.subtract(r,l);
    } else if (direction==Nearest) {
        base=exact ? Expression::Ptr(std::make_shared<Literal>(duckdb::Value::BOOLEAN(true))) : Expression::Ptr(std::make_shared<Not>(std::make_shared<EqualTo>(l,r)));
        order=std::make_shared<If>(std::make_shared<GreaterThan>(l,r),backend.subtract(l,r),backend.subtract(r,l));
    } else throw std::invalid_argument("invalid AsOfJoin direction");
    auto asof=base;
    if (tolerance) {
        Expression::Ptr low,high;
        if (direction==Backward || direction==Nearest) {
            const auto bound=backend.subtract(l,*tolerance);
            low=exact ? Expression::Ptr(std::make_shared<GreaterThanOrEqual>(r,bound)) : Expression::Ptr(std::make_shared<GreaterThan>(r,bound));
        }
        if (direction==Forward || direction==Nearest) {
            const auto bound=backend.add(l,*tolerance);
            high=exact ? Expression::Ptr(std::make_shared<LessThanOrEqual>(r,bound)) : Expression::Ptr(std::make_shared<LessThan>(r,bound));
        }
        if(direction==Nearest) asof=exact ? Expression::Ptr(std::make_shared<And>(low,high)) : Expression::Ptr(std::make_shared<And>(base,std::make_shared<And>(low,high)));
        else asof=std::make_shared<And>(base,direction==Backward?low:high);
    }
    std::optional<Expression::Ptr> assertion;
    if(tolerance)assertion=std::make_shared<GreaterThanOrEqual>(*tolerance,backend.default_value(*tolerance));
    return std::make_shared<AsOfJoin>(std::move(left),std::move(right),asof,std::move(condition),std::move(type),order,assertion);
}
} // namespace cspark::catalyst
