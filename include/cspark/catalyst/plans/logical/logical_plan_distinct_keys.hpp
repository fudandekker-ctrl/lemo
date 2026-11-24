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
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/expressions/default_literal_factory.hpp"

namespace cspark::catalyst {
struct ExpressionSetHash { size_t operator()(const ExpressionSet &key) const { return key.hash_code(); } };
template<> struct PlanningNativePolicy<ExpressionSetHash> : std::true_type {};
template<> struct PlanningNativePolicy<std::equal_to<ExpressionSet>> : std::true_type {};
using DistinctKeys = std::unordered_set<ExpressionSet, ExpressionSetHash>;
struct StoredDistinctKeyHash {
    size_t operator()(const ExpressionSetStored &key) const {
        auto access = CurrentAccess::get();
        return FieldRead<ExpressionSetStored>::read(access, key).hash_code();
    }
};
struct StoredDistinctKeyEquals {
    bool operator()(const ExpressionSetStored &left, const ExpressionSetStored &right) const {
        auto access = CurrentAccess::get();
        return FieldRead<ExpressionSetStored>::read(access, left) == FieldRead<ExpressionSetStored>::read(access, right);
    }
};
template<> struct PlanningNativePolicy<StoredDistinctKeyHash> : std::true_type {};
template<> struct PlanningNativePolicy<StoredDistinctKeyEquals> : std::true_type {};
using StoredDistinctKeys = std::unordered_set<ExpressionSetStored, StoredDistinctKeyHash, StoredDistinctKeyEquals>;

struct DistinctKeyOptions {
    bool propagate_distinct_keys_enabled = true;
    DefaultLiteralFactory default_literal;
};

class DistinctKeyOptionsStored {
    using LocalValues = std::tuple<bool, DefaultLiteralFactory>;
    using Values = typename FieldCodec<LocalValues>::Stored;
    friend struct FieldCodec<DistinctKeyOptions>;
    friend struct FieldRead<DistinctKeyOptionsStored>;
    explicit DistinctKeyOptionsStored(Values &&values) noexcept : fields_(std::tuple<Values>(std::move(values))) {}
public:
    DistinctKeyOptionsStored(DistinctKeyOptionsStored &&) noexcept = default;
    DistinctKeyOptionsStored(const DistinctKeyOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<Values> fields_;
};
template<> struct PlanningFieldTraits<DistinctKeyOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const DistinctKeyOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const DistinctKeyOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<DistinctKeyOptions> {
    using Stored = DistinctKeyOptionsStored;
    static Stored store(PlanningOwnerAccess &access, const DistinctKeyOptions &value) {
        return Stored(FieldCodec<Stored::LocalValues>::store(access,
            Stored::LocalValues(value.propagate_distinct_keys_enabled, value.default_literal)));
    }
};
template<> struct FieldRead<DistinctKeyOptionsStored> {
    using Local = DistinctKeyOptions;
    static Local read(PlanningOwnerAccess &access, const DistinctKeyOptionsStored &value) {
        value.pin_into(access);
        auto values = FieldRead<DistinctKeyOptionsStored::Values>::read(access, value.fields_.get<0>());
        return Local{std::move(std::get<0>(values)), std::move(std::get<1>(values))};
    }
};
template<class PlanType> class DistinctKeyVisitor;
// LogicalPlanDistinctKeys.scala self-type and lazy val. Unlike statsCache,
// this value has no invalidation API and captures the first successful call's
// configuration. Owner-confined publication retains successful value and retry.
template<class PlanType> class LogicalPlanDistinctKeys {
public:
    virtual ~LogicalPlanDistinctKeys() = default;
    virtual DistinctKeys distinct_keys(const DistinctKeyOptions &options) const {
        auto access = CurrentAccess::get();
        auto &slot = fields_.template get<0>();
        if (!slot) {
            const auto &self = static_cast<const PlanType &>(*this);
            auto next = options.propagate_distinct_keys_enabled ? DistinctKeyVisitor<PlanType>::visit(self, options) : DistinctKeys{};
            StoredDistinctKeys stored;
            for (const auto &key : next) stored.insert(FieldCodec<ExpressionSet>::store(access, key));
            if (!slot) slot.emplace(std::move(stored));
        }
        DistinctKeys result;
        for (const auto &key : *slot) result.insert(FieldRead<ExpressionSetStored>::read(access, key));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
protected:
    LogicalPlanDistinctKeys() noexcept : fields_(std::tuple<std::optional<StoredDistinctKeys>>{}) {}
private:
    mutable PlanningFields<std::optional<StoredDistinctKeys>> fields_;

};
} // namespace cspark::catalyst
