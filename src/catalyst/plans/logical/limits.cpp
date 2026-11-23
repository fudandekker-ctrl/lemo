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
#include "cspark/catalyst/expressions/literal.hpp"

namespace cspark::catalyst {
GlobalLimit::GlobalLimit(Expression::Ptr expression,Ptr child)
    : UnaryNode(std::move(child)),limit_expr_(std::move(expression)) {
    if (!limit_expr_) throw std::invalid_argument("null GlobalLimit expression");
}
std::optional<int64_t> GlobalLimit::max_rows() const {
    const auto value=IntegerLiteral::unapply(*limit_expr_);
    return value ? std::optional<int64_t>(*value) : std::nullopt;
}
LogicalPlan::Ptr GlobalLimit::copy_with_children(Children children) const {
    return std::make_shared<GlobalLimit>(limit_expr_,children.at(0));
}
LogicalPlan::Ptr GlobalLimit::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=1) throw std::invalid_argument("GlobalLimit requires one expression");
    return std::make_shared<GlobalLimit>(expressions.at(0),child());
}
LocalLimit::LocalLimit(Expression::Ptr expression,Ptr child,AliasProjectionOptions options)
    : OrderPreservingUnaryNode(std::move(child),options),limit_expr_(std::move(expression)) {
    if (!limit_expr_) throw std::invalid_argument("null LocalLimit expression");
}
std::optional<int64_t> LocalLimit::max_rows_per_partition() const {
    const auto value=IntegerLiteral::unapply(*limit_expr_);
    return value ? std::optional<int64_t>(*value) : std::nullopt;
}
LogicalPlan::Ptr LocalLimit::copy_with_children(Children children) const {
    auto options=alias_projection_options();
    if (children.at(0)!=child()) options.empty_to_null_ordering_compatible=false;
    return std::make_shared<LocalLimit>(limit_expr_,children.at(0),options);
}
LogicalPlan::Ptr LocalLimit::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=1) throw std::invalid_argument("LocalLimit requires one expression");
    return std::make_shared<LocalLimit>(expressions.at(0),child(),alias_projection_options());
}
Offset::Offset(Expression::Ptr expression,Ptr child,AliasProjectionOptions options)
    : OrderPreservingUnaryNode(std::move(child),options),offset_expr_(std::move(expression)) {
    if (!offset_expr_) throw std::invalid_argument("null Offset expression");
}
std::optional<int64_t> Offset::max_rows() const {
    const auto value=IntegerLiteral::unapply(*offset_expr_);
    if (!value) return {};
    const auto bound=child()->max_rows();
    if (!bound) return {};
    // JVM Long subtraction wraps. Keep invalid/pre-analysis negative offsets
    // defined in C++ too; CheckAnalysis owns the SQL nonnegative constraint.
    const auto bits=static_cast<uint64_t>(*bound)-static_cast<uint64_t>(static_cast<int64_t>(*value));
    const auto difference=bits<=static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ? static_cast<int64_t>(bits) :
        -static_cast<int64_t>(std::numeric_limits<uint64_t>::max()-bits)-1;
    return std::max<int64_t>(difference,0);
}
LogicalPlan::Ptr Offset::copy_with_children(Children children) const {
    auto options=alias_projection_options();
    if (children.at(0)!=child()) options.empty_to_null_ordering_compatible=false;
    return std::make_shared<Offset>(offset_expr_,children.at(0),options);
}
LogicalPlan::Ptr Offset::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=1) throw std::invalid_argument("Offset requires one expression");
    return std::make_shared<Offset>(expressions.at(0),child(),alias_projection_options());
}
Tail::Tail(Expression::Ptr expression,Ptr child,AliasProjectionOptions options)
    : OrderPreservingUnaryNode(std::move(child),options),limit_expr_(std::move(expression)) {
    if (!limit_expr_) throw std::invalid_argument("null Tail expression");
}
std::optional<int64_t> Tail::max_rows() const {
    const auto value=IntegerLiteral::unapply(*limit_expr_);
    return value ? std::optional<int64_t>(*value) : std::nullopt;
}
LogicalPlan::Ptr Tail::copy_with_children(Children children) const {
    auto options=alias_projection_options();
    if (children.at(0)!=child()) options.empty_to_null_ordering_compatible=false;
    return std::make_shared<Tail>(limit_expr_,children.at(0),options);
}
LogicalPlan::Ptr Tail::copy_with_expressions(Expressions expressions) const {
    if (expressions.size()!=1) throw std::invalid_argument("Tail requires one expression");
    return std::make_shared<Tail>(expressions.at(0),child(),alias_projection_options());
}
std::shared_ptr<const UnaryNode> Limit::apply(Expression::Ptr expression,LogicalPlan::Ptr child) {
    return std::make_shared<GlobalLimit>(expression,std::make_shared<LocalLimit>(expression,std::move(child)));
}
std::optional<std::pair<Expression::Ptr,LogicalPlan::Ptr>> Limit::unapply(const GlobalLimit &plan) {
    const auto *local=dynamic_cast<const LocalLimit *>(plan.child().get());
    if (!local || !plan.limit_expr()->fast_equals(*local->limit_expr())) return {};
    return std::make_pair(plan.limit_expr(),local->child());
}
std::optional<std::tuple<int32_t,int32_t,LogicalPlan::Ptr>> OffsetAndLimit::unapply(const GlobalLimit &plan) {
    const auto *offset=dynamic_cast<const Offset *>(plan.child().get());
    const auto *local=offset ? dynamic_cast<const LocalLimit *>(offset->child().get()) : nullptr;
    if (!local) return {};
    auto g=IntegerLiteral::unapply(*plan.limit_expr()),o=IntegerLiteral::unapply(*offset->offset_expr()),l=IntegerLiteral::unapply(*local->limit_expr());
    if (!g || !o || !l) return {};
    const auto bits=static_cast<uint32_t>(*g)+static_cast<uint32_t>(*o);
    const auto sum=bits<=static_cast<uint32_t>(std::numeric_limits<int32_t>::max()) ? static_cast<int32_t>(bits) :
        -static_cast<int32_t>(std::numeric_limits<uint32_t>::max()-bits)-1;
    if (sum!=*l) return {};
    return std::make_tuple(*o,*g,local->child());
}
std::optional<std::tuple<int32_t,int32_t,LogicalPlan::Ptr>> LimitAndOffset::unapply(const Offset &plan) {
    const auto *global=dynamic_cast<const GlobalLimit *>(plan.child().get());
    if (!global) return {};
    auto matched=Limit::unapply(*global);
    if (!matched) return {};
    const auto offset=IntegerLiteral::unapply(*plan.offset_expr()),limit=IntegerLiteral::unapply(*matched->first);
    if (!offset || !limit) return {};
    return std::make_tuple(*limit,*offset,matched->second);
}
} // namespace cspark::catalyst
