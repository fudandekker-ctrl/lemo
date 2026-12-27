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
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/plans/alias_projection_fields.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"

namespace lemo::catalyst {
class UnaryNode;
struct AliasProjectionOptions {
    int32_t candidate_limit = 100;
    // Backend proof: converting empty strings into NULL must preserve the
    // applicable ordering domain. DuckDB explicit NULL placement is not a
    // universal proof, so unknown contexts keep the original expression.
    bool empty_to_null_ordering_compatible = false;
};
class AliasProjectionOptionsStored {
    friend struct FieldCodec<AliasProjectionOptions>;
    friend struct FieldRead<AliasProjectionOptionsStored>;
    AliasProjectionOptionsStored(int32_t limit, bool compatible) noexcept
        : fields_(std::tuple<int32_t, bool>(limit, compatible)) {}
public:
    AliasProjectionOptionsStored(const AliasProjectionOptionsStored &) = default;
    AliasProjectionOptionsStored(AliasProjectionOptionsStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
private:
    PlanningFields<int32_t, bool> fields_;
};
template<> struct PlanningFieldTraits<AliasProjectionOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const AliasProjectionOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const AliasProjectionOptionsStored &) { (void)access.frame_stamp(); }
};
template<> struct FieldCodec<AliasProjectionOptions> {
    using Stored = AliasProjectionOptionsStored;
    static Stored store(PlanningOwnerAccess &access, AliasProjectionOptions value) {
        (void)access.frame_stamp();
        return Stored(value.candidate_limit, value.empty_to_null_ordering_compatible);
    }
};
template<> struct FieldRead<AliasProjectionOptionsStored> {
    using Local = AliasProjectionOptions;
    static Local read(PlanningOwnerAccess &access, const AliasProjectionOptionsStored &value) {
        (void)access.frame_stamp();
        return {value.fields_.get<0>(), value.fields_.get<1>()};
    }
};
template<class PlanBase> class AliasAwareOutputExpression : public PlanBase {
protected:
    using Expr = Expression::Ptr;
    using Named = PlanningBorrow<const NamedExpression>;
    using AliasMap = AliasProjectionMap;
    using PreparedOrigin = typename PlanBase::PreparedOrigin;
    AliasAwareOutputExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, AliasProjectionOptions options,
            typename PlanBase::PreparedChildren &&children) noexcept
        : PlanBase(access, std::move(origin), std::move(children)),
          alias_fields_(std::tuple<int32_t, bool, std::optional<StoredAliasProjectionMap>>{
              options.candidate_limit, options.empty_to_null_ordering_compatible, std::nullopt}) {}
public:
    void Trace(cppgc::Visitor *visitor) const override { PlanBase::Trace(visitor); alias_fields_.Trace(visitor); }
protected:
    virtual std::vector<Named> output_expressions() const = 0;
    virtual Expr strip(const Expr &expression) const { return expression; }
    AliasProjectionOptions alias_projection_options() const { return {alias_fields_.template get<0>(), alias_fields_.template get<1>()}; }
    bool has_alias() const { return !stored_aliases().empty(); }
    PlanningSequence<Expr> project_expression(const Expr &expression) const {
        auto access = CurrentAccess::get();
        auto map = FieldRead<StoredAliasProjectionMap>::read(access, stored_aliases());
        std::vector<Expr> output;
        for (const auto &e : output_expressions()) output.push_back(e->to_attribute());
        auto output_set = AttributeSet::from_expressions(output);
        using Captures = std::tuple<AliasMap, AttributeSet>;
        auto callback = PlanningClosure<std::optional<PlanningSequence<Expr>>(const Expr &)>::make(access,
            Captures(std::move(map), std::move(output_set)),
            [](PlanningOwnerAccess &access, const Captures &captures, const Expr &e) -> std::optional<PlanningSequence<Expr>> {
                const auto &map = std::get<0>(captures);
                const auto &output_set = std::get<1>(captures);
                const auto found = map.find(e->canonicalized());
                if (found != map.end()) {
                    std::vector<Expr> alternatives(found->second.begin(), found->second.end());
                    if (!e->children().empty()) alternatives.push_back(e);
                    return PlanningSequence<Expr>::from_values(access, alternatives);
                }
                if (const auto *attribute = dynamic_cast<const Attribute *>(&*e); attribute && !output_set.contains(*attribute))
                    return PlanningSequence<Expr>::empty_sequence(access);
                return {};
            });
        return expression->multi_transform_down(callback);
    }

private:
    const StoredAliasProjectionMap &stored_aliases() const {
        auto access = CurrentAccess::get();
        auto &slot = alias_fields_.template get<2>();
        if (!slot) {
            AliasMap map;
            const auto expressions = output_expressions();
            const auto options = alias_projection_options();
            auto append = [&](std::vector<AttributePtr> &buffer, AttributePtr attribute) {
                if (options.candidate_limit > 0 && buffer.size() < static_cast<size_t>(options.candidate_limit)) buffer.push_back(std::move(attribute));
            };
            for (auto it = expressions.rbegin(); it != expressions.rend(); ++it) {
                if (auto alias = access.template cast<const Alias>(*it))
                    append(map[strip(alias->child())->canonicalized()], alias->to_attribute());
            }
            for (const auto &e : expressions) {
                if (auto attribute = access.template cast<const Attribute>(e)) {
                    const auto found = map.find(attribute->canonicalized());
                    if (found != map.end()) append(found->second, std::move(attribute));
                }
            }
            auto stored = FieldCodec<AliasMap>::store(access, map);
            if (!slot) slot.emplace(std::move(stored));
        }
        return *slot;
    }
    mutable PlanningFields<int32_t, bool, std::optional<StoredAliasProjectionMap>> alias_fields_;

};
template<class PlanBase> class AliasAwareQueryOutputOrdering : public AliasAwareOutputExpression<PlanBase> {
public:
    SortOrder::Ordering output_ordering() const final {
        auto access = CurrentAccess::get();
        SortOrder::Ordering result;
        const auto orders = ordering_expressions();
        if (orders.empty()) return result;
        if (this->has_alias()) {
            for (const auto &order : orders) {
                std::unordered_set<Expression::Ptr,ExpressionHash,StructuralExpressionEquals> seen;
                auto children = order->children();
                std::vector<Expression::Ptr> values(children.begin(), children.end());
                auto self = access.template cast<const AliasAwareQueryOutputOrdering<PlanBase>>(this->self());
                using Self = decltype(self);
                auto projected = PlanningSequence<Expression::Ptr>::from_values(access, values).template flat_map<Expression::Ptr>(
                    access, self, [](PlanningOwnerAccess &, const Self &owner, const Expression::Ptr &e) {
                        return owner->project_expression(e);
                    });
                std::vector<Expression::Ptr> candidates;
                const auto limit = this->alias_projection_options().candidate_limit;
                for (size_t index=0; limit > 0 && candidates.size() < static_cast<size_t>(limit); ++index) {
                    auto next = projected.at(index);
                    if (!next) break;
                    if (seen.insert((*next)->canonicalized()).second) candidates.push_back(*next);
                }
                if (candidates.empty()) break;
                Expression::Children same(candidates.begin()+1,candidates.end());
                result.push_back(NodeFactory<SortOrder>::make(access, candidates.front(),order->direction(),order->null_ordering(),std::move(same),order->native_binding()));
            }
        } else {
            std::vector<Expression::Ptr> output;
            for (const auto &e : this->output_expressions()) output.push_back(e->to_attribute());
            const auto output_set = AttributeSet::from_expressions(output);
            for (const auto &order : orders) {
                Expression::Children valid;
                for (const auto &e : order->children()) if (e->references().subset_of(output_set)) valid.push_back(e);
                if (valid.empty()) break;
                Expression::Children same(valid.begin()+1,valid.end());
                result.push_back(NodeFactory<SortOrder>::make(access, valid.front(),order->direction(),order->null_ordering(),std::move(same),order->native_binding()));
            }
        }
        return result;
    }
protected:
    using PreparedOrigin = typename AliasAwareOutputExpression<PlanBase>::PreparedOrigin;
    AliasAwareQueryOutputOrdering(PlanningOwnerAccess &access, PreparedOrigin &&origin, AliasProjectionOptions options,
            typename PlanBase::PreparedChildren &&children) noexcept
        : AliasAwareOutputExpression<PlanBase>(access, std::move(origin), options, std::move(children)) {}
    virtual SortOrder::Ordering ordering_expressions() const = 0;
    Expression::Ptr strip(const Expression::Ptr &expression) const override {
        if (!this->alias_projection_options().empty_to_null_ordering_compatible) return expression;
        auto current = expression;
        while (const auto *empty = dynamic_cast<const Empty2Null *>(&*current)) current = empty->child();
        return current;
    }
};
} // namespace lemo::catalyst
