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
class HashedRelationBroadcastMode final : public catalyst::BroadcastMode {
public:
    HashedRelationBroadcastMode(catalyst::Expression::Children keys, bool null_aware = false)
        : keys_(std::move(keys)), null_aware_(null_aware) {
        for (const auto &key : keys_) if (!key) throw std::invalid_argument("null broadcast hash key");
    }
    const catalyst::Expression::Children &keys() const { return keys_; }
    bool is_null_aware() const { return null_aware_; }
    Ptr canonicalized() const override {
        catalyst::Expression::Children keys;
        for (const auto &key : keys_) keys.push_back(key->canonicalized());
        return std::make_shared<HashedRelationBroadcastMode>(std::move(keys), null_aware_);
    }
protected:
    bool same_parameters(const catalyst::BroadcastMode &mode) const override {
        const auto &other = static_cast<const HashedRelationBroadcastMode &>(mode);
        if (null_aware_ != other.null_aware_ || keys_.size() != other.keys_.size()) return false;
        for (size_t i = 0; i < keys_.size(); ++i) if (!keys_[i]->fast_equals(*other.keys_[i])) return false;
        return true;
    }
private:
    const catalyst::Expression::Children keys_;
    const bool null_aware_;
};
} // namespace cspark::execution::joins
