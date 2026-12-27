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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/plans/alias_aware_output_expression.hpp"
#include <unordered_set>

namespace lemo::execution {
class OrderPreservingUnaryExecNode : public catalyst::AliasAwareQueryOutputOrdering<UnaryExecNode> {
protected:
    struct GCBase {
        PreparedOrigin origin;
        catalyst::AliasProjectionOptions options;
        PreparedChildren children;
    };
    static GCBase prepare_base(PlanningOwnerAccess &access, catalyst::AliasProjectionOptions options, Ptr child) {
        return {capture_origin(), options, prepare_children(access, {std::move(child)})};
    }
    OrderPreservingUnaryExecNode(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : AliasAwareQueryOutputOrdering(access, std::move(base.origin), base.options, std::move(base.children)) {}
    OrderPreservingUnaryExecNode(PlanningOwnerAccess &access, PreparedOrigin &&origin,
            catalyst::AliasProjectionOptions options, PreparedChildren &&children) noexcept
        : AliasAwareQueryOutputOrdering(access, std::move(origin), options, std::move(children)) {}
};
// C++ trait linearization. Default: partitioning only. To compose both source
// traits, use PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>.
// This retains ONE AliasAwareOutputExpression state/cache, without a diamond.
template<class PlanBase = catalyst::AliasAwareOutputExpression<UnaryExecNode>>
class PartitioningPreservingUnaryExecNode : public PlanBase {
public:
    using Ptr = typename PlanBase::Ptr;
    catalyst::PartitioningPtr output_partitioning() const final override {
        auto access = catalyst::CurrentAccess::get();
        const auto input = this->child()->output_partitioning();
        // AQE can change the input property. Reuse only this node's last
        // successful projection of the very same partitioning object.
        if (projected_input_ && access.local(projected_input_) == input)
            return access.local(projected_output_);
        const auto output = project_partitioning(input);
        auto key = access.member(input);
        auto value = access.member(output);
        projected_input_ = key;
        projected_output_ = value;
        return output;
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanBase::Trace(visitor);
        visitor->Trace(projected_input_);
        visitor->Trace(projected_output_);
    }
private:
    mutable cppgc::Member<const catalyst::Partitioning> projected_input_;
    mutable cppgc::Member<const catalyst::Partitioning> projected_output_;

    catalyst::PartitioningPtr project_partitioning(const catalyst::PartitioningPtr &input) const {
        using Expr = catalyst::Expression::Ptr;
        std::vector<catalyst::PartitioningPtr> result;
        if (this->has_alias()) {
            const auto flattened = flatten(input);
            const auto limit = this->alias_projection_options().candidate_limit;
            for (const auto &partitioning : flattened) {
                if (limit <= 0 || result.size() >= static_cast<size_t>(limit)) break;
                if (auto expression = catalyst::CurrentAccess::get().template cast<const catalyst::Expression>(partitioning)) {
                    std::unordered_set<Expr, catalyst::ExpressionHash, catalyst::StructuralExpressionEquals> seen;
                    const auto projected = this->project_expression(expression);
                    size_t count = 0;
                    for (size_t i = 0; count < static_cast<size_t>(limit) && result.size() < static_cast<size_t>(limit); ++i) {
                        auto next = projected.at(i);
                        if (!next) break;
                        if (seen.insert((*next)->canonicalized()).second) {
                            auto candidate = catalyst::CurrentAccess::get().template cast<const catalyst::Partitioning>(*next);
                            if (!candidate) throw std::logic_error("projected Partitioning expression lost its type");
                            result.push_back(std::move(candidate));
                            ++count;
                        }
                    }
                } else result.push_back(partitioning);
            }
        } else {
            std::vector<Expr> output;
            for (const auto &expression : this->output_expressions()) output.push_back(expression->to_attribute());
            const auto output_set = catalyst::AttributeSet::from_expressions(output);
            for (const auto &partitioning : flatten(input)) {
                auto expression = catalyst::CurrentAccess::get().template cast<const catalyst::Expression>(partitioning);
                if (!expression || expression->references().subset_of(output_set)) result.push_back(partitioning);
            }
        }
        auto access = catalyst::CurrentAccess::get();
        if (result.empty()) return catalyst::NodeFactory<catalyst::UnknownPartitioning>::make(access, input->num_partitions());
        if (result.size() == 1) return result[0];
        return catalyst::NodeFactory<catalyst::PartitioningCollection>::make(access, std::move(result));
    }
protected:
    using PreparedOrigin = typename PlanBase::PreparedOrigin;
    using PreparedChildren = typename PlanBase::PreparedChildren;
    struct GCBase {
        PreparedOrigin origin;
        catalyst::AliasProjectionOptions options;
        PreparedChildren children;
    };
    static GCBase prepare_base(PlanningOwnerAccess &access, catalyst::AliasProjectionOptions options, Ptr child) {
        return {PlanBase::capture_origin(), options, PlanBase::prepare_children(access, {std::move(child)})};
    }
    PartitioningPreservingUnaryExecNode(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : PlanBase(access, std::move(base.origin), base.options, std::move(base.children)) {}
private:
    static std::vector<catalyst::PartitioningPtr> flatten(const catalyst::PartitioningPtr &partitioning) {
        if (auto collection = catalyst::CurrentAccess::get().template cast<const catalyst::PartitioningCollection>(partitioning)) {
            std::vector<catalyst::PartitioningPtr> result;
            for (const auto &p : collection->partitionings()) {
                auto children = flatten(p);
                result.insert(result.end(), children.begin(), children.end());
            }
            return result;
        }
        return {partitioning};
    }
};
} // namespace lemo::execution
