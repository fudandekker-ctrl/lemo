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
#include "cspark/execution/joins/base_join_exec.hpp"
#include "cspark/catalyst/optimizer/join_selection_helper.hpp"
#include <mutex>
#include <type_traits>

namespace cspark::execution::joins {
// Source HashJoin planning portion. The template linearizes Scala mixins over
// one BaseJoinExec: a shuffled hash concrete class can use HashJoin<ShuffledJoin>
// and explicitly select ShuffledJoin.output/outputPartitioning, as source does.
// JVM key packing, UnsafeProjection, HashedRelation, generated loops and spill
// are not C++ execution kernels; full native Task lowering remains separate.
template<class PlanBase = BaseJoinExec> class HashJoin : public PlanBase {
    static_assert(std::is_base_of_v<BaseJoinExec, PlanBase>, "HashJoin requires BaseJoinExec");
public:
    using Ptr = typename PlanBase::Ptr;
    using Attributes = typename PlanBase::Attributes;
    using Expressions = typename PlanBase::Expressions;
    virtual catalyst::BuildSide build_side() const = 0;
    std::string simple_string_with_node_id() const override {
        const auto &ids = catalyst::PlanOperatorIds::get();
        const auto found = ids->lookup(this->any_self());
        const auto op_id = !found ? "unknown" : std::to_string(*found);
        return this->node_name() + ' ' + this->join_type()->to_string() + ' ' + build_side().to_string() + " (" + op_id + ')';
    }
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        const auto type = this->join_type();
        Attributes result;
        if (access.cast<const catalyst::InnerLike>(type)) {
            append(result, this->left()->output()); append(result, this->right()->output());
        } else if (access.cast<const catalyst::LeftOuter>(type) || access.cast<const catalyst::LeftSingle>(type)) {
            append(result, this->left()->output()); append(result, this->right()->output(), true);
        } else if (access.cast<const catalyst::RightOuter>(type)) {
            append(result, this->left()->output(), true); append(result, this->right()->output());
        } else if (const auto existence = access.cast<const catalyst::ExistenceJoin>(type)) {
            append(result, this->left()->output()); result.push_back(existence->exists());
        } else if (catalyst::LeftExistence::unapply(type)) append(result, this->left()->output());
        else throw std::invalid_argument("HashJoin should not take " + type->to_string() + " as the JoinType");
        return result;
    }
    catalyst::PartitioningPtr output_partitioning() const override { return property_streamed_plan()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return property_streamed_plan()->output_ordering(); }
    void Trace(cppgc::Visitor *visitor) const override { PlanBase::Trace(visitor); cache_.Trace(visitor); }
protected:
    using GCBase = typename PlanBase::GCBase;
    HashJoin(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : PlanBase(access, std::move(base)), cache_(Cache{nullptr, nullptr, {}, {}, {}, {}, false, false, false}) {}
    Ptr build_plan() const { initialize_plans(); return catalyst::CurrentAccess::get().local(cache_.template get<0>()); }
    Ptr streamed_plan() const { initialize_plans(); return catalyst::CurrentAccess::get().local(cache_.template get<1>()); }
    Expressions build_keys() const { initialize_keys(); return read<StoredExpressions>(cache_.template get<2>()); }
    Expressions streamed_keys() const { initialize_keys(); return read<StoredExpressions>(cache_.template get<3>()); }
    Attributes build_output() const { initialize_output(); return read<StoredAttributes>(cache_.template get<4>()); }
    Attributes streamed_output() const { initialize_output(); return read<StoredAttributes>(cache_.template get<5>()); }
private:
    static void append(Attributes &out, Attributes values, bool nullable = false) {
        for (const auto &attribute : values) out.push_back(nullable ? attribute->with_nullability(true) : attribute);
    }
    Ptr property_streamed_plan() const {
        auto access = catalyst::CurrentAccess::get();
        const auto type = this->join_type();
        if (build_side() == catalyst::BuildLeft) {
            if (access.cast<const catalyst::InnerLike>(type) || access.cast<const catalyst::RightOuter>(type)) return this->right();
            throw std::invalid_argument("HashJoin should not take " + type->to_string() + " as the JoinType with building left side");
        }
        if (access.cast<const catalyst::InnerLike>(type) || access.cast<const catalyst::LeftOuter>(type) ||
            access.cast<const catalyst::LeftSingle>(type) || catalyst::LeftExistence::unapply(type)) return this->left();
        throw std::invalid_argument("HashJoin should not take " + type->to_string() + " as the JoinType with building right side");
    }
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Cache = std::tuple<cppgc::Member<const SparkPlan>, cppgc::Member<const SparkPlan>,
        StoredExpressions, StoredExpressions, StoredAttributes, StoredAttributes, bool, bool, bool>;
    template<class Stored> static auto read(const Stored &stored) {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Stored>::read(access, stored);
    }
    template<class T> static std::vector<cppgc::Member<const T>> store(PlanningOwnerAccess &access,
            const std::vector<PlanningBorrow<const T>> &values) {
        std::vector<cppgc::Member<const T>> result;
        result.reserve(values.size());
        for (auto value : values) result.push_back(access.member(value));
        return result;
    }
    void initialize_plans() const {
        if (cache_.template get<6>()) return;
        auto access = catalyst::CurrentAccess::get();
        auto build = build_side() == catalyst::BuildLeft ? this->left() : this->right();
        auto streamed = build_side() == catalyst::BuildLeft ? this->right() : this->left();
        auto stored_build = access.member(build), stored_streamed = access.member(streamed);
        cache_.template get<0>() = stored_build;
        cache_.template get<1>() = stored_streamed;
        cache_.template get<6>() = true;
    }
    void initialize_keys() const {
        if (cache_.template get<7>()) return;
        auto access = catalyst::CurrentAccess::get();
        const auto left = this->left_keys(), right = this->right_keys();
        if (left.size() != right.size()) throw std::invalid_argument("Join keys from two sides should have same length and types");
        // Preserve source evaluation order: all left types before all right.
        std::vector<duckdb::LogicalType> left_types, right_types;
        for (auto key : left) left_types.push_back(key->data_type());
        for (auto key : right) right_types.push_back(key->data_type());
        for (size_t i = 0; i < left.size(); ++i)
            if (!left_types[i].EqualsIncludingCollation(right_types[i]))
                throw std::invalid_argument("Join keys from two sides should have same length and types");
        auto build = store(access, build_side() == catalyst::BuildLeft ? left : right);
        auto streamed = store(access, build_side() == catalyst::BuildLeft ? right : left);
        cache_.template get<2>().swap(build);
        cache_.template get<3>().swap(streamed);
        cache_.template get<7>() = true;
    }
    void initialize_output() const {
        if (cache_.template get<8>()) return;
        auto access = catalyst::CurrentAccess::get();
        // Outputs remain independent of key validation and plan tuple laziness.
        auto left = this->left()->output(), right = this->right()->output();
        auto build = store(access, build_side() == catalyst::BuildLeft ? left : right);
        auto streamed = store(access, build_side() == catalyst::BuildLeft ? right : left);
        cache_.template get<4>().swap(build);
        cache_.template get<5>().swap(streamed);
        cache_.template get<8>() = true;
    }
    mutable catalyst::PlanningFields<cppgc::Member<const SparkPlan>, cppgc::Member<const SparkPlan>,
        StoredExpressions, StoredExpressions, StoredAttributes, StoredAttributes, bool, bool, bool> cache_;
};
} // namespace cspark::execution::joins
