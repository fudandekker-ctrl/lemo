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
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include <functional>
#include <stdexcept>

namespace lemo::catalyst {
class UnsupportedLikeSimplificationPath : public std::runtime_error, public PlanningNativeError<UnsupportedLikeSimplificationPath> {
public:
    using std::runtime_error::runtime_error;
};
template<> struct NativeQualification<UnsupportedLikeSimplificationPath> {
    static UnsupportedLikeSimplificationPath prepare(UnsupportedLikeSimplificationPath value) { return value; }
    // This exact error owns only standard native diagnostic strings/maps.
    static void validate(const UnsupportedLikeSimplificationPath &) {}
};

// Query-owned native collaborators. No caller-supplied replacement rules,
// evaluator, type table or row matching implementation lives in Catalyst.
struct LikeSimplificationBindings {
    PlanningClosure<void(const Expression::Ptr &)> validate_source;
    PlanningClosure<PlanningBorrow<const StringPredicate>(const PlanningBorrow<const StringPredicate> &)> bind_string_predicate;
    PlanningClosure<PlanningBorrow<const Length>(const PlanningBorrow<const Length> &)> bind_length;
    PlanningClosure<PlanningBorrow<const BinaryComparison>(const PlanningBorrow<const BinaryComparison> &)> bind_comparison;
    PlanningClosure<PlanningBorrow<const MultiLikeBase>(const PlanningBorrow<const MultiLikeBase> &)> bind_multi;
    // Exact LIKE is a raw string match even when SQL equality transforms keys.
    bool exact_like_is_equality = true;
};
class LikeSimplificationBindingsStored {
    friend struct FieldCodec<LikeSimplificationBindings>;
    friend struct FieldRead<LikeSimplificationBindingsStored>;
    using S0 = typename FieldCodec<decltype(LikeSimplificationBindings::validate_source)>::Stored;
    using S1 = typename FieldCodec<decltype(LikeSimplificationBindings::bind_string_predicate)>::Stored;
    using S2 = typename FieldCodec<decltype(LikeSimplificationBindings::bind_length)>::Stored;
    using S3 = typename FieldCodec<decltype(LikeSimplificationBindings::bind_comparison)>::Stored;
    using S4 = typename FieldCodec<decltype(LikeSimplificationBindings::bind_multi)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, bool>;
    explicit LikeSimplificationBindingsStored(std::tuple<S0, S1, S2, S3, S4, bool> &&values) noexcept : fields_(std::move(values)) {}
public:
    LikeSimplificationBindingsStored(LikeSimplificationBindingsStored &&) noexcept = default;
    LikeSimplificationBindingsStored(const LikeSimplificationBindingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<LikeSimplificationBindingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const LikeSimplificationBindingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const LikeSimplificationBindingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<LikeSimplificationBindings> {
    using Stored = LikeSimplificationBindingsStored;
    static Stored store(PlanningOwnerAccess &access, LikeSimplificationBindings value) {
        return Stored({FieldCodec<decltype(LikeSimplificationBindings::validate_source)>::store(access, std::move(value.validate_source)),
            FieldCodec<decltype(LikeSimplificationBindings::bind_string_predicate)>::store(access, std::move(value.bind_string_predicate)),
            FieldCodec<decltype(LikeSimplificationBindings::bind_length)>::store(access, std::move(value.bind_length)),
            FieldCodec<decltype(LikeSimplificationBindings::bind_comparison)>::store(access, std::move(value.bind_comparison)),
            FieldCodec<decltype(LikeSimplificationBindings::bind_multi)>::store(access, std::move(value.bind_multi)),
            value.exact_like_is_equality});
    }
};
template<> struct FieldRead<LikeSimplificationBindingsStored> {
    using Local = LikeSimplificationBindings;
    static Local read(PlanningOwnerAccess &access, const LikeSimplificationBindingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(LikeSimplificationBindings::validate_source)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(LikeSimplificationBindings::bind_string_predicate)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(LikeSimplificationBindings::bind_length)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(LikeSimplificationBindings::bind_comparison)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(LikeSimplificationBindings::bind_multi)>::Stored>::read(access, value.fields_.get<4>()),
            value.fields_.get<5>()};
    }
};

class LikeSimplification final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<LikeSimplificationBindingsStored> fields; };
    friend struct NodeFactory<LikeSimplification>;
    static GCArgs prepare(PlanningOwnerAccess &access, LikeSimplificationBindings bindings = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.LikeSimplification");

        return {std::move(name), {FieldCodec<LikeSimplificationBindings>::store(access, std::move(bindings))}};
    }
public:
    LikeSimplification(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &) const override;
private:
    LikeSimplificationBindings bindings() const { auto access = CurrentAccess::get(); return FieldRead<LikeSimplificationBindingsStored>::read(access, fields_.get<0>()); }
    PlanningFields<LikeSimplificationBindingsStored> fields_;
};
} // namespace lemo::catalyst
