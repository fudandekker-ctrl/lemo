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
#include "cspark/catalyst/plans/physical/partitioning.hpp"
namespace cspark::execution::joins {
// HashedRelation.scala planning identity only. Native row/hash state is owned
// by the DuckDB broadcast/Task adapter, not a JVM-compatible C++ hash table.
class HashedRelationBroadcastMode final : public execution::PlanningHeapObject, public catalyst::BroadcastMode {
    using StoredKeys = std::vector<cppgc::Member<const catalyst::Expression>>;
    struct GCArgs { std::tuple<StoredKeys, bool> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<HashedRelationBroadcastMode>;
    static Prepared prepare(PlanningOwnerAccess &access, catalyst::Expression::Children keys, bool null_aware = false) {
        StoredKeys stored;
        stored.reserve(keys.size());
        for (auto key : keys) {
            if (!key) throw std::invalid_argument("null broadcast hash key");
            stored.push_back(access.member(key));
        }
        return {{{std::move(stored), null_aware}}};
    }
public:
    HashedRelationBroadcastMode(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    catalyst::Expression::Children keys() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredKeys>::read(access, fields_.get<0>());
    }
    bool is_null_aware() const { return fields_.get<1>(); }
    Ptr canonicalized() const override {
        auto access = catalyst::CurrentAccess::get();
        catalyst::Expression::Children normalized;
        for (auto key : keys()) normalized.push_back(key->canonicalized());
        return catalyst::NodeFactory<HashedRelationBroadcastMode>::make(access, std::move(normalized), is_null_aware());
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        catalyst::BroadcastMode::Trace(visitor);
        fields_.Trace(visitor);
    }
protected:
    bool same_parameters(const catalyst::BroadcastMode &mode) const override {
        const auto &other = static_cast<const HashedRelationBroadcastMode &>(mode);
        const auto ours = keys(), theirs = other.keys();
        if (is_null_aware() != other.is_null_aware() || ours.size() != theirs.size()) return false;
        for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
private:
    catalyst::PlanningFields<StoredKeys, bool> fields_;
};
} // namespace cspark::execution::joins
