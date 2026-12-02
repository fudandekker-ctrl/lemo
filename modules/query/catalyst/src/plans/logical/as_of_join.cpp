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
#include "lemo/catalyst/plans/logical/as_of_join.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
namespace lemo::catalyst {
AsOfJoin::GCArgs AsOfJoin::prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Expression::Ptr asof,
        std::optional<Expression::Ptr> condition, JoinType::Ptr type, Expression::Ptr order, std::optional<Expression::Ptr> assertion) {
    Children raw_children{std::move(left), std::move(right)};
    auto origin = capture_origin();
    auto children = BinaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!asof || !order || (condition && !*condition) || (assertion && !*assertion))
        throw std::invalid_argument("null AsOfJoin expression");
    if (!type || !(access.cast<const Inner>(type) || access.cast<const LeftOuter>(type)))
        throw std::invalid_argument("Unsupported as-of join type");
    StoredOptional stored_condition, stored_assertion;
    if (condition) stored_condition.emplace(access.member(*condition));
    if (assertion) stored_assertion.emplace(access.member(*assertion));
    return {std::move(origin), std::move(children), {access.member(asof), std::move(stored_condition), access.member(type),
        access.member(order), std::move(stored_assertion)}};
}
AsOfJoin::AsOfJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : BinaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)), resolved_cache_(std::tuple<std::optional<bool>>{}) {}
Expression::Ptr AsOfJoin::as_of_condition() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
std::optional<Expression::Ptr> AsOfJoin::condition() const { auto access = CurrentAccess::get(); return FieldRead<StoredOptional>::read(access, fields_.get<1>()); }
JoinType::Ptr AsOfJoin::join_type() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
Expression::Ptr AsOfJoin::order_expression() const { auto access = CurrentAccess::get(); return access.local(fields_.get<3>()); }
std::optional<Expression::Ptr> AsOfJoin::tolerance_assertion() const { auto access = CurrentAccess::get(); return FieldRead<StoredOptional>::read(access, fields_.get<4>()); }
LogicalPlan::Expressions AsOfJoin::expression_arguments() const {
    Expressions result{as_of_condition()};
    if (condition()) result.push_back(*condition());
    result.push_back(order_expression());
    if (tolerance_assertion()) result.push_back(*tolerance_assertion());
    return result;
}
LogicalPlan::Ptr AsOfJoin::copy_with_expressions(Expressions e) const {
    auto access = CurrentAccess::get();
    if (e.size() != 2+size_t(condition().has_value())+size_t(tolerance_assertion().has_value()))
        throw std::invalid_argument("AsOfJoin expression arity");
    size_t i=1;std::optional<Expression::Ptr> condition,assertion;
    if (this->condition()) condition=e[i++];
    const auto order=e[i++];if(tolerance_assertion())assertion=e[i];
    return NodeFactory<AsOfJoin>::make(access, left(),right(),e[0],condition,join_type(),order,assertion);
}
LogicalPlan::Ptr AsOfJoin::copy_with_children(Children c) const {
    auto access = CurrentAccess::get();
    return NodeFactory<AsOfJoin>::make(access, c.at(0),c.at(1),as_of_condition(),condition(),join_type(),order_expression(),tolerance_assertion());
}
bool AsOfJoin::resolved() const {
    auto &cached = resolved_cache_.get<0>();
    if (!cached) {
        const auto compute = [&]() -> bool {
            if (!children_resolved()) return false;
            for (const auto &e : expressions()) if (!e->resolved()) return false;
            if (!duplicate_resolved()) return false;
            if (as_of_condition()->data_type()!=duckdb::LogicalType::BOOLEAN || (condition() && (*condition())->data_type()!=duckdb::LogicalType::BOOLEAN)) return false;
            if (tolerance_assertion()) {
                if (!(*tolerance_assertion())->foldable()) return false;
                // Native binding folds this assertion before publishing the analyzed LP.
                // Retain no evaluator/session in a plan and never calculate SQL here.
                auto access = CurrentAccess::get();
                const auto literal=access.cast<const Literal>(*tolerance_assertion());
                if (!literal || literal->data_type()!=duckdb::LogicalType::BOOLEAN || literal->value().IsNull()) return false;
                return literal->value().GetValue<bool>();
            }
            return true;
        };
        cached.emplace(compute());
    }
    return *cached;
}

bool AsOfJoin::same_parameters(const LogicalPlan &p) const {
    const auto &o=static_cast<const AsOfJoin &>(p);
    if (!(*join_type()==*o.join_type()) || condition().has_value()!=o.condition().has_value() || tolerance_assertion().has_value()!=o.tolerance_assertion().has_value()) return false;
    if (!as_of_condition()->fast_equals(*o.as_of_condition()) || !order_expression()->fast_equals(*o.order_expression())) return false;
    return (!condition() || (*condition())->fast_equals(**o.condition())) && (!tolerance_assertion() || (*tolerance_assertion())->fast_equals(**o.tolerance_assertion()));
}
size_t AsOfJoin::parameter_hash() const {
    size_t h=join_type()->hash_code();for(const auto &e:expression_arguments())h^=e->hash_code()+(h<<6)+(h>>2);return h;
}
std::string AsOfJoin::arg_string(int32_t fields) const {
    return as_of_condition()->simple_string(fields) + (condition() ? ", " + (*condition())->simple_string(fields) : "") + ", " + join_type()->to_string();
}
std::string AsOfJoin::code_arguments() const {
    return left()->as_code() + ',' + right()->as_code() + ',' + as_of_condition()->as_code() + ',' +
        (condition() ? (*condition())->as_code() : "null") + ',' + quote_json(join_type()->to_string()) + ',' + order_expression()->as_code() + ',' +
        (tolerance_assertion() ? (*tolerance_assertion())->as_code() : "null");
}
AsOfJoin::JsonFields AsOfJoin::json_fields() const {
    return {{"left", left()->to_json()}, {"right", right()->to_json()}, {"asOfCondition", as_of_condition()->to_json()},
        {"condition", condition() ? (*condition())->to_json() : "null"}, {"joinType", quote_json(join_type()->to_string())},
        {"orderExpression", order_expression()->to_json()}, {"toleranceAssertion", tolerance_assertion() ? (*tolerance_assertion())->to_json() : "null"}};
}
PlanningBorrow<const AsOfJoin> AsOfJoin::create(Ptr left,Ptr right,Expression::Ptr l,Expression::Ptr r,
    std::optional<Expression::Ptr> condition,JoinType::Ptr type,std::optional<Expression::Ptr> tolerance,
    bool exact,AsOfJoinDirection direction,const AsOfJoinBackend &backend) {
    auto access = CurrentAccess::get();
    if (!l || !r || (tolerance && !*tolerance)) throw std::invalid_argument("null AsOfJoin factory argument");
    Expression::Ptr base,order;
    if (direction==Backward) {
        base=exact ? Expression::Ptr(NodeFactory<GreaterThanOrEqual>::make(access, l,r)) : Expression::Ptr(NodeFactory<GreaterThan>::make(access, l,r));
        order=backend.subtract(l,r);
    } else if (direction==Forward) {
        base=exact ? Expression::Ptr(NodeFactory<LessThanOrEqual>::make(access, l,r)) : Expression::Ptr(NodeFactory<LessThan>::make(access, l,r));
        order=backend.subtract(r,l);
    } else if (direction==Nearest) {
        base=exact ? Expression::Ptr(NodeFactory<Literal>::make(access, duckdb::Value::BOOLEAN(true))) : Expression::Ptr(NodeFactory<Not>::make(access, NodeFactory<EqualTo>::make(access, l,r)));
        order=NodeFactory<If>::make(access, NodeFactory<GreaterThan>::make(access, l,r),backend.subtract(l,r),backend.subtract(r,l));
    } else throw std::invalid_argument("invalid AsOfJoin direction");
    auto asof=base;
    if (tolerance) {
        Expression::Ptr low,high;
        if (direction==Backward || direction==Nearest) {
            const auto bound=backend.subtract(l,*tolerance);
            low=exact ? Expression::Ptr(NodeFactory<GreaterThanOrEqual>::make(access, r,bound)) : Expression::Ptr(NodeFactory<GreaterThan>::make(access, r,bound));
        }
        if (direction==Forward || direction==Nearest) {
            const auto bound=backend.add(l,*tolerance);
            high=exact ? Expression::Ptr(NodeFactory<LessThanOrEqual>::make(access, r,bound)) : Expression::Ptr(NodeFactory<LessThan>::make(access, r,bound));
        }
        if(direction==Nearest) asof=exact ? Expression::Ptr(NodeFactory<And>::make(access, low,high)) : Expression::Ptr(NodeFactory<And>::make(access, base,NodeFactory<And>::make(access, low,high)));
        else asof=NodeFactory<And>::make(access, base,direction==Backward?low:high);
    }
    std::optional<Expression::Ptr> assertion;
    if(tolerance)assertion=NodeFactory<GreaterThanOrEqual>::make(access, *tolerance,backend.default_value(*tolerance));
    return NodeFactory<AsOfJoin>::make(access, std::move(left),std::move(right),asof,std::move(condition),std::move(type),order,assertion);
}
} // namespace lemo::catalyst
