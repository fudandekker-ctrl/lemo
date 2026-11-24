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
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/catalyst/expressions/string_expressions.hpp"
#include <unordered_map>

namespace cspark::catalyst {
class UnaryNode;
struct AliasProjectionOptions {
    int32_t candidate_limit = 100;
    // Backend proof: converting empty strings into NULL must preserve the
    // applicable ordering domain. DuckDB explicit NULL placement is not a
    // universal proof, so unknown contexts keep the original expression.
    bool empty_to_null_ordering_compatible = false;
};
template<class PlanBase> class AliasAwareOutputExpression : public PlanBase {
protected:
    using Expr = Expression::Ptr;
    using Named = std::shared_ptr<const NamedExpression>;
    using AliasMap = std::unordered_map<Expr,std::vector<AttributePtr>,ExpressionHash,StructuralExpressionEquals>;
    template<class... Args> explicit AliasAwareOutputExpression(AliasProjectionOptions options,Args &&...args)
        : PlanBase(std::forward<Args>(args)...),options_(options) {}
    using PreparedOrigin = typename PlanBase::PreparedOrigin;
    template<class PreparedBase = PlanBase, std::enable_if_t<std::is_same_v<PreparedBase, UnaryNode>, int> = 0>
    AliasAwareOutputExpression(typename PreparedBase::PreparedOrigin &&origin, AliasProjectionOptions options,
            typename PreparedBase::PreparedChildren &&children) noexcept
        : PlanBase(std::move(origin), std::move(children)), options_(options) {
        static_assert(std::is_nothrow_copy_constructible_v<AliasProjectionOptions>);
    }
    virtual std::vector<Named> output_expressions() const = 0;
    virtual Expr strip(const Expr &expression) const { return expression; }
    const AliasProjectionOptions &alias_projection_options() const { return options_; }
    bool has_alias() const { return !aliases()->empty(); }
    LazySequence<Expr> project_expression(const Expr &expression) const {
        auto map = aliases();
        std::vector<Expr> output;
        for (const auto &e : output_expressions()) output.push_back(e->to_attribute());
        auto output_set = AttributeSet::from_expressions(output);
        // Own immutable map/output snapshots: this lazy result can outlive the
        // plan object, matching the lifetime of Scala's captured references.
        return expression->multi_transform_down([map,output_set](const Expr &e) -> std::optional<LazySequence<Expr>> {
            const auto found = map->find(e->canonicalized());
            if (found != map->end()) {
                std::vector<Expr> alternatives(found->second.begin(),found->second.end());
                if (!e->children().empty()) alternatives.push_back(e);
                return LazySequence<Expr>::from_values(std::move(alternatives));
            }
            if (const auto *attribute = dynamic_cast<const Attribute *>(e.get()); attribute && !output_set.contains(*attribute))
                return LazySequence<Expr>::empty_sequence();
            return {};
        });
    }
private:
    std::shared_ptr<const AliasMap> aliases() const {
        std::call_once(alias_once_,[&] {
            auto map = std::make_shared<AliasMap>();
            const auto expressions = output_expressions();
            auto append = [&](std::vector<AttributePtr> &buffer,AttributePtr attribute) {
                if (options_.candidate_limit > 0 && buffer.size() < static_cast<size_t>(options_.candidate_limit)) buffer.push_back(std::move(attribute));
            };
            for (auto it=expressions.rbegin();it!=expressions.rend();++it) {
                if (auto alias = std::dynamic_pointer_cast<const Alias>(*it))
                    append((*map)[strip(alias->child())->canonicalized()],alias->to_attribute());
            }
            for (const auto &e : expressions) {
                if (auto attribute = std::dynamic_pointer_cast<const Attribute>(e)) {
                    const auto found = map->find(attribute->canonicalized());
                    if (found != map->end()) append(found->second,std::move(attribute));
                }
            }
            aliases_ = std::move(map);
        });
        return aliases_;
    }
    const AliasProjectionOptions options_;
    mutable std::once_flag alias_once_;
    mutable std::shared_ptr<const AliasMap> aliases_;
};
template<class PlanBase> class AliasAwareQueryOutputOrdering : public AliasAwareOutputExpression<PlanBase> {
public:
    SortOrder::Ordering output_ordering() const final {
        SortOrder::Ordering result;
        const auto orders = ordering_expressions();
        if (this->has_alias()) {
            for (const auto &order : orders) {
                std::unordered_set<Expression::Ptr,ExpressionHash,StructuralExpressionEquals> seen;
                auto projected = LazySequence<Expression::Ptr>::from_values(order->children()).template flat_map<Expression::Ptr>(
                    [this](const Expression::Ptr &e) { return this->project_expression(e); });
                std::vector<Expression::Ptr> candidates;
                const auto limit = this->alias_projection_options().candidate_limit;
                for (size_t index=0; limit > 0 && candidates.size() < static_cast<size_t>(limit); ++index) {
                    auto next = projected.at(index);
                    if (!next) break;
                    if (seen.insert((*next)->canonicalized()).second) candidates.push_back(*next);
                }
                if (candidates.empty()) break;
                Expression::Children same(candidates.begin()+1,candidates.end());
                result.push_back(std::make_shared<SortOrder>(candidates.front(),order->direction(),order->null_ordering(),std::move(same),order->native_binding()));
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
                result.push_back(std::make_shared<SortOrder>(valid.front(),order->direction(),order->null_ordering(),std::move(same),order->native_binding()));
            }
        }
        return result;
    }
protected:
    template<class... Args> explicit AliasAwareQueryOutputOrdering(AliasProjectionOptions options,Args &&...args)
        : AliasAwareOutputExpression<PlanBase>(options,std::forward<Args>(args)...) {}
    using PreparedOrigin = typename AliasAwareOutputExpression<PlanBase>::PreparedOrigin;
    template<class PreparedBase = PlanBase, std::enable_if_t<std::is_same_v<PreparedBase, UnaryNode>, int> = 0>
    AliasAwareQueryOutputOrdering(typename PreparedBase::PreparedOrigin &&origin, AliasProjectionOptions options,
            typename PreparedBase::PreparedChildren &&children) noexcept
        : AliasAwareOutputExpression<PlanBase>(std::move(origin), options, std::move(children)) {}
    virtual SortOrder::Ordering ordering_expressions() const = 0;
    Expression::Ptr strip(const Expression::Ptr &expression) const override {
        if (!this->alias_projection_options().empty_to_null_ordering_compatible) return expression;
        auto current = expression;
        while (const auto *empty = dynamic_cast<const Empty2Null *>(current.get())) current = empty->child();
        return current;
    }
};
} // namespace cspark::catalyst
