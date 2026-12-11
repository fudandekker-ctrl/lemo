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
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"

namespace lemo::catalyst {
GlobalLimit::GCArgs GlobalLimit::prepare(PlanningOwnerAccess &access, Expression::Ptr expression, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!expression) throw std::invalid_argument("null GlobalLimit expression");
    return {std::move(origin), std::move(children), {access.member(expression)}};
}
GlobalLimit::GlobalLimit(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::optional<int64_t> GlobalLimit::max_rows() const {
    const auto value=IntegerLiteral::unapply(*limit_expr());
    return value ? std::optional<int64_t>(*value) : std::nullopt;
}
LogicalPlan::Ptr GlobalLimit::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<GlobalLimit>::make(access, limit_expr(),children.at(0));
}
LogicalPlan::Ptr GlobalLimit::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size()!=1) throw std::invalid_argument("GlobalLimit requires one expression");
    return NodeFactory<GlobalLimit>::make(access, expressions.at(0),child());
}
LocalLimit::GCArgs LocalLimit::prepare(PlanningOwnerAccess &access, Expression::Ptr expression, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!expression) throw std::invalid_argument("null LocalLimit expression");
    return {std::move(origin), std::move(children), options, {access.member(expression)}};
}
LocalLimit::LocalLimit(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : OrderPreservingUnaryNode(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
std::optional<int64_t> LocalLimit::max_rows_per_partition() const {
    const auto value=IntegerLiteral::unapply(*limit_expr());
    return value ? std::optional<int64_t>(*value) : std::nullopt;
}
LogicalPlan::Ptr LocalLimit::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    auto options=alias_projection_options();
    if (!access.same_identity(children.at(0),child())) options.empty_to_null_ordering_compatible=false;
    return NodeFactory<LocalLimit>::make(access, limit_expr(),children.at(0),options);
}
LogicalPlan::Ptr LocalLimit::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size()!=1) throw std::invalid_argument("LocalLimit requires one expression");
    return NodeFactory<LocalLimit>::make(access, expressions.at(0),child(),alias_projection_options());
}
Offset::GCArgs Offset::prepare(PlanningOwnerAccess &access, Expression::Ptr expression, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!expression) throw std::invalid_argument("null Offset expression");
    return {std::move(origin), std::move(children), options, {access.member(expression)}};
}
Offset::Offset(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : OrderPreservingUnaryNode(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
std::optional<int64_t> Offset::max_rows() const {
    const auto value=IntegerLiteral::unapply(*offset_expr());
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
    auto access = CurrentAccess::get();
    auto options=alias_projection_options();
    if (!access.same_identity(children.at(0),child())) options.empty_to_null_ordering_compatible=false;
    return NodeFactory<Offset>::make(access, offset_expr(),children.at(0),options);
}
LogicalPlan::Ptr Offset::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size()!=1) throw std::invalid_argument("Offset requires one expression");
    return NodeFactory<Offset>::make(access, expressions.at(0),child(),alias_projection_options());
}
Tail::GCArgs Tail::prepare(PlanningOwnerAccess &access, Expression::Ptr expression, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!expression) throw std::invalid_argument("null Tail expression");
    return {std::move(origin), std::move(children), options, {access.member(expression)}};
}
Tail::Tail(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : OrderPreservingUnaryNode(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
std::optional<int64_t> Tail::max_rows() const {
    const auto value=IntegerLiteral::unapply(*limit_expr());
    return value ? std::optional<int64_t>(*value) : std::nullopt;
}
LogicalPlan::Ptr Tail::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    auto options=alias_projection_options();
    if (!access.same_identity(children.at(0),child())) options.empty_to_null_ordering_compatible=false;
    return NodeFactory<Tail>::make(access, limit_expr(),children.at(0),options);
}
LogicalPlan::Ptr Tail::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size()!=1) throw std::invalid_argument("Tail requires one expression");
    return NodeFactory<Tail>::make(access, expressions.at(0),child(),alias_projection_options());
}
PlanningBorrow<const UnaryNode> Limit::apply(Expression::Ptr expression,LogicalPlan::Ptr child) {
    auto access = CurrentAccess::get();
    return NodeFactory<GlobalLimit>::make(access, expression,NodeFactory<LocalLimit>::make(access, expression,std::move(child)));
}
std::optional<std::pair<Expression::Ptr,LogicalPlan::Ptr>> Limit::unapply(const GlobalLimit &plan) {
    auto access = CurrentAccess::get();
    const auto local=access.cast<const LocalLimit>(plan.child());
    if (!local || !plan.limit_expr()->fast_equals(*local->limit_expr())) return {};
    return std::make_pair(plan.limit_expr(),local->child());
}
std::optional<std::tuple<int32_t,int32_t,LogicalPlan::Ptr>> OffsetAndLimit::unapply(const GlobalLimit &plan) {
    auto access = CurrentAccess::get();
    const auto offset=access.cast<const Offset>(plan.child());
    const auto local=offset ? access.cast<const LocalLimit>(offset->child()) : PlanningBorrow<const LocalLimit>{};
    if (!local) return {};
    auto g=IntegerLiteral::unapply(*plan.limit_expr()),o=IntegerLiteral::unapply(*offset->offset_expr()),l=IntegerLiteral::unapply(*local->limit_expr());
    if (!g || !o) return {};
    if (!l) {
        // LimitPushDown binds this exact control expression. The physical
        // slice remains legal when optional ConstantFolding is disabled.
        const auto add = access.cast<const Add>(local->limit_expr());
        if (!add || !add->binding_matches_input() || add->data_type() != duckdb::LogicalType::INTEGER ||
                !add->left()->fast_equals(*plan.limit_expr()) || !add->right()->fast_equals(*offset->offset_expr()) ||
                *g < 0 || *o < 0 || int64_t(*g) + int64_t(*o) > std::numeric_limits<int32_t>::max()) return {};
        return std::make_tuple(*o,*g,local->child());
    }
    const auto bits=static_cast<uint32_t>(*g)+static_cast<uint32_t>(*o);
    const auto sum=bits<=static_cast<uint32_t>(std::numeric_limits<int32_t>::max()) ? static_cast<int32_t>(bits) :
        -static_cast<int32_t>(std::numeric_limits<uint32_t>::max()-bits)-1;
    if (sum!=*l) return {};
    return std::make_tuple(*o,*g,local->child());
}
std::optional<std::tuple<int32_t,int32_t,LogicalPlan::Ptr>> LimitAndOffset::unapply(const Offset &plan) {
    auto access = CurrentAccess::get();
    const auto global=access.cast<const GlobalLimit>(plan.child());
    if (!global) return {};
    auto matched=Limit::unapply(*global);
    if (!matched) return {};
    const auto offset=IntegerLiteral::unapply(*plan.offset_expr()),limit=IntegerLiteral::unapply(*matched->first);
    if (!offset || !limit) return {};
    return std::make_tuple(*limit,*offset,matched->second);
}
} // namespace lemo::catalyst
