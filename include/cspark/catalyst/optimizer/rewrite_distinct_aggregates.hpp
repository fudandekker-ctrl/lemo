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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
namespace cspark::catalyst {
struct RewriteDistinctAggregateBindings {
    using Function = PlanningBorrow<const AggregateFunction>;
    PlanningClosure<Function(const Expression::Ptr &)> max;
    PlanningClosure<Function(const Expression::Ptr &, bool ignore_nulls)> first;
    PlanningClosure<PlanningBorrow<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)> equality;
};
class RewriteDistinctAggregateBindingsStored {
    friend struct FieldCodec<RewriteDistinctAggregateBindings>;
    friend struct FieldRead<RewriteDistinctAggregateBindingsStored>;
    using S0 = typename FieldCodec<decltype(RewriteDistinctAggregateBindings::max)>::Stored;
    using S1 = typename FieldCodec<decltype(RewriteDistinctAggregateBindings::first)>::Stored;
    using S2 = typename FieldCodec<decltype(RewriteDistinctAggregateBindings::equality)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit RewriteDistinctAggregateBindingsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    RewriteDistinctAggregateBindingsStored(RewriteDistinctAggregateBindingsStored &&) noexcept = default;
    RewriteDistinctAggregateBindingsStored(const RewriteDistinctAggregateBindingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<RewriteDistinctAggregateBindingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const RewriteDistinctAggregateBindingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const RewriteDistinctAggregateBindingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<RewriteDistinctAggregateBindings> {
    using Stored = RewriteDistinctAggregateBindingsStored;
    static Stored store(PlanningOwnerAccess &access, RewriteDistinctAggregateBindings value) {
        return Stored({FieldCodec<decltype(RewriteDistinctAggregateBindings::max)>::store(access, std::move(value.max)),
            FieldCodec<decltype(RewriteDistinctAggregateBindings::first)>::store(access, std::move(value.first)),
            FieldCodec<decltype(RewriteDistinctAggregateBindings::equality)>::store(access, std::move(value.equality))});
    }
};
template<> struct FieldRead<RewriteDistinctAggregateBindingsStored> {
    using Local = RewriteDistinctAggregateBindings;
    static Local read(PlanningOwnerAccess &access, const RewriteDistinctAggregateBindingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(RewriteDistinctAggregateBindings::max)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(RewriteDistinctAggregateBindings::first)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(RewriteDistinctAggregateBindings::equality)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class RewriteDistinctAggregates final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs;
    friend struct NodeFactory<RewriteDistinctAggregates>;
    static GCArgs prepare(PlanningOwnerAccess &, RewriteDistinctAggregateBindings = {});
public:
    RewriteDistinctAggregates(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *) const override;
    Ptr apply(const Ptr &) const override;
    PlanningBorrow<const Aggregate> rewrite(const PlanningBorrow<const Aggregate> &) const;
private:
    Expression::Ptr equality(const Expression::Ptr &, const Expression::Ptr &) const;
    PlanningBorrow<const AggregateFunction> max(const Expression::Ptr &) const;
    PlanningBorrow<const AggregateFunction> first(const Expression::Ptr &) const;
    struct GCArgs { std::string name; std::tuple<RewriteDistinctAggregateBindingsStored> fields; };
    RewriteDistinctAggregateBindings bindings() const { auto access = CurrentAccess::get(); return FieldRead<RewriteDistinctAggregateBindingsStored>::read(access, fields_.get<0>()); }
    PlanningFields<RewriteDistinctAggregateBindingsStored> fields_;
};
} // namespace cspark::catalyst
