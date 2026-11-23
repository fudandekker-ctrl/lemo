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
        const auto found = ids.find(this->any_self());
        const auto op_id = found == ids.end() ? "unknown" : std::to_string(found->second);
        return this->node_name() + ' ' + this->join_type()->to_string() + ' ' + build_side().to_string() + " (" + op_id + ')';
    }
    Attributes output() const override {
        const auto &type = this->join_type();
        Attributes result;
        if (dynamic_cast<const catalyst::InnerLike *>(type.get())) {
            append(result, this->left()->output()); append(result, this->right()->output());
        } else if (dynamic_cast<const catalyst::LeftOuter *>(type.get()) || dynamic_cast<const catalyst::LeftSingle *>(type.get())) {
            append(result, this->left()->output()); append(result, this->right()->output(), true);
        } else if (dynamic_cast<const catalyst::RightOuter *>(type.get())) {
            append(result, this->left()->output(), true); append(result, this->right()->output());
        } else if (const auto *existence = dynamic_cast<const catalyst::ExistenceJoin *>(type.get())) {
            append(result, this->left()->output()); result.push_back(existence->exists());
        } else if (catalyst::LeftExistence::unapply(type)) append(result, this->left()->output());
        else throw std::invalid_argument("HashJoin should not take " + type->to_string() + " as the JoinType");
        return result;
    }
    catalyst::PartitioningPtr output_partitioning() const override { return property_streamed_plan()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return property_streamed_plan()->output_ordering(); }
protected:
    template<class... Args> explicit HashJoin(Args &&...args) : PlanBase(std::forward<Args>(args)...) {}
    const Ptr &build_plan() const { initialize_plans(); return build_plan_; }
    const Ptr &streamed_plan() const { initialize_plans(); return streamed_plan_; }
    const Expressions &build_keys() const { initialize_keys(); return build_keys_; }
    const Expressions &streamed_keys() const { initialize_keys(); return streamed_keys_; }
    const Attributes &build_output() const { initialize_output(); return build_output_; }
    const Attributes &streamed_output() const { initialize_output(); return streamed_output_; }
private:
    static void append(Attributes &out, Attributes values, bool nullable = false) {
        for (const auto &attribute : values) out.push_back(nullable ? attribute->with_nullability(true) : attribute);
    }
    Ptr property_streamed_plan() const {
        const auto &type = this->join_type();
        if (build_side() == catalyst::BuildLeft) {
            if (dynamic_cast<const catalyst::InnerLike *>(type.get()) || dynamic_cast<const catalyst::RightOuter *>(type.get())) return this->right();
            throw std::invalid_argument("HashJoin should not take " + type->to_string() + " as the JoinType with building left side");
        }
        if (dynamic_cast<const catalyst::InnerLike *>(type.get()) || dynamic_cast<const catalyst::LeftOuter *>(type.get()) ||
            dynamic_cast<const catalyst::LeftSingle *>(type.get()) || catalyst::LeftExistence::unapply(type)) return this->left();
        throw std::invalid_argument("HashJoin should not take " + type->to_string() + " as the JoinType with building right side");
    }
    void initialize_plans() const {
        std::call_once(plans_once_, [&] {
            if (build_side() == catalyst::BuildLeft) { build_plan_ = this->left(); streamed_plan_ = this->right(); }
            else { build_plan_ = this->right(); streamed_plan_ = this->left(); }
        });
    }
    void initialize_keys() const {
        std::call_once(keys_once_, [&] {
            const auto &left = this->left_keys(); const auto &right = this->right_keys();
            if (left.size() != right.size()) throw std::invalid_argument("Join keys from two sides should have same length and types");
            // Source eagerly maps ALL left types, then ALL right types before
            // structural comparison. Keep this order and exception propagation.
            std::vector<duckdb::LogicalType> left_types, right_types;
            for (const auto &key : left) left_types.push_back(key->data_type());
            for (const auto &key : right) right_types.push_back(key->data_type());
            for (size_t i = 0; i < left.size(); ++i)
                if (!left_types[i].EqualsIncludingCollation(right_types[i]))
                    throw std::invalid_argument("Join keys from two sides should have same length and types");
            if (build_side() == catalyst::BuildLeft) { build_keys_ = left; streamed_keys_ = right; }
            else { build_keys_ = right; streamed_keys_ = left; }
        });
    }
    void initialize_output() const {
        std::call_once(output_once_, [&] {
            // These source tuples have independent lazy lifetimes. Accessing
            // buildOutput must not eagerly validate or bind buildKeys.
            if (build_side() == catalyst::BuildLeft) { build_output_ = this->left()->output(); streamed_output_ = this->right()->output(); }
            else { build_output_ = this->right()->output(); streamed_output_ = this->left()->output(); }
        });
    }
    mutable std::once_flag plans_once_, keys_once_, output_once_;
    mutable Ptr build_plan_, streamed_plan_;
    mutable Expressions build_keys_, streamed_keys_;
    mutable Attributes build_output_, streamed_output_;
};
} // namespace cspark::execution::joins
