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
#pragma once
#include "lemo/catalyst/expressions/plan_expression.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"

namespace lemo::catalyst {
class LogicalPlan;
struct HintInfo;
template<> struct NativeQualification<std::shared_ptr<const HintInfo>> {
    static std::shared_ptr<const HintInfo> prepare(std::shared_ptr<const HintInfo>);
    static void validate(const std::shared_ptr<const HintInfo> &);
};
// The logical plan family supplies resolved(). Concrete subquery kinds retain
// their own output/type/canonicalization contracts and withNew* constructors.
class SubqueryExpressionMarker {
public:
    virtual ~SubqueryExpressionMarker() = default;
};
template<class PlanType> class SubqueryExpression : public PlanExpression<PlanType>, public SubqueryExpressionMarker {
public:
    using PlanPtr = typename PlanExpression<PlanType>::PlanPtr;
    using Expressions = Expression::Children;
    PlanPtr plan() const override { auto access = execution::CurrentAccess::get(); return access.local(fields_.template get<0>()); }
    ExprId expr_id() const override { return fields_.template get<2>(); }
    Expressions outer_attrs() const { auto access = execution::CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, fields_.template get<1>()); }
    Expressions join_cond() const { auto access = execution::CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, fields_.template get<3>()); }
    PlanningChildrenView<const Expression> children() const override { return this->member_view(fields_.template get<5>()); }
    bool resolved() const override {
        std::call_once(resolved_once_, [&] { resolved_ = this->children_resolved() && plan()->resolved(); });
        return resolved_;
    }
    AttributeSet references() const override { return AttributeSet::from_expressions(outer_attrs()); }
    bool is_correlated() const { return !outer_attrs().empty(); }
    // Spark's companion methods search ordinary expression children. The
    // embedded plan is a separate scope and must not be traversed here.
    static bool has_correlated_subquery(const Expression &expression) {
        return expression.exists([](const Expression::Ptr &e) {
            const auto *subquery = dynamic_cast<const SubqueryExpression *>(e.operator->());
            return subquery && subquery->is_correlated();
        });
    }
    static bool has_in_or_correlated_exists_subquery(const Expression &);
    static bool has_subquery(const Expression &expression) {
        return expression.exists([](const Expression::Ptr &e) {
            return dynamic_cast<const SubqueryExpression *>(e.operator->()) != nullptr;
        });
    }
    virtual execution::PlanningBorrow<const SubqueryExpression> with_new_outer_attrs(Expressions) const = 0;
    const std::shared_ptr<const HintInfo> &hint() const { return fields_.template get<4>().get(); }
    // A closed native value, not a caller-supplied shared control block. Graph
    // rewrites can reuse this certified snapshot without re-sealing raw input.
    QualifiedNative<std::shared_ptr<const HintInfo>> owned_hint() const { return fields_.template get<4>(); }
    virtual execution::PlanningBorrow<const SubqueryExpression> with_new_hint(std::shared_ptr<const HintInfo>) const = 0;
protected:
    using PreparedOrigin = typename PlanExpression<PlanType>::PreparedOrigin;
    using PreparedHint = QualifiedNative<std::shared_ptr<const HintInfo>>;
    using Fields = PlanningFields<cppgc::Member<const PlanType>, std::vector<cppgc::Member<const Expression>>, ExprId,
        std::vector<cppgc::Member<const Expression>>, PreparedHint,
        std::vector<cppgc::Member<const Expression>>>;
    struct PreparedBase { PreparedOrigin origin; Fields fields; };
    static PreparedHint seal_hint(std::shared_ptr<const HintInfo> hint) { return qualify_native(std::move(hint)); }
    static PreparedHint seal_hint(PreparedHint hint) { return hint; }
    template<class Hint> static PreparedBase prepare_base(PlanningOwnerAccess &access, PlanPtr plan, Expressions outer, ExprId id,
            Expressions join, Hint hint) {
        auto origin = PlanExpression<PlanType>::capture_origin();
        auto children = outer;
        children.insert(children.end(), join.begin(), join.end());
        for (const auto &child : children) if (!child) throw std::invalid_argument("null subquery child");
        if (!plan) throw std::invalid_argument("null subquery plan");
        std::vector<cppgc::Member<const Expression>> outer_members, join_members, child_members;
        outer_members.reserve(outer.size()); join_members.reserve(join.size()); child_members.reserve(children.size());
        for (const auto &child : outer) outer_members.push_back(access.member(child));
        for (const auto &child : join) join_members.push_back(access.member(child));
        for (const auto &child : children) child_members.push_back(access.member(child));
        auto plan_member = access.member(plan);
        auto native_hint = seal_hint(std::move(hint));
        return {std::move(origin), Fields(std::make_tuple(plan_member, std::move(outer_members), id,
            std::move(join_members), std::move(native_hint), std::move(child_members)))};
    }
    SubqueryExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : PlanExpression<PlanType>(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
private:
    const Fields fields_;
    mutable std::once_flag resolved_once_;
    mutable bool resolved_ = false;
public:
    void Trace(cppgc::Visitor *v) const override { PlanExpression<PlanType>::Trace(v); fields_.Trace(v); }
};
template<> bool SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(const Expression &);
} // namespace lemo::catalyst
