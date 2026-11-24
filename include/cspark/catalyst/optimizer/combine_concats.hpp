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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
namespace cspark::catalyst {
class CombineConcats final:public Rule<LogicalPlan>{
public:
    struct Bindings{
        PlanningClosure<bool(const Concat &,const Concat &)> can_flatten;
        PlanningClosure<bool(const Concat &,const Cast &,const Concat &)> can_distribute_cast;
        PlanningClosure<PlanningBorrow<const Concat>(const Concat &,Expression::Children)> bind_concat;
    };
private:
    using Stored_can_flatten = typename FieldCodec<decltype(Bindings::can_flatten)>::Stored;
    using Stored_can_distribute_cast = typename FieldCodec<decltype(Bindings::can_distribute_cast)>::Stored;
    using Stored_bind_concat = typename FieldCodec<decltype(Bindings::bind_concat)>::Stored;
    struct GCArgs { std::string rule_name; std::tuple<Stored_can_flatten, Stored_can_distribute_cast, Stored_bind_concat> fields; };
    friend struct NodeFactory<CombineConcats>;
    static GCArgs prepare(PlanningOwnerAccess &access, Bindings bindings = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.CombineConcats");
        return {std::move(rule_name), {FieldCodec<decltype(Bindings::can_flatten)>::store(access, bindings.can_flatten), FieldCodec<decltype(Bindings::can_distribute_cast)>::store(access, bindings.can_distribute_cast), FieldCodec<decltype(Bindings::bind_concat)>::store(access, bindings.bind_concat)}};
    }
public:
    CombineConcats(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &)const override;
private:
    Bindings bindings_value() const {
        auto access = CurrentAccess::get();
        return {FieldRead<Stored_can_flatten>::read(access, fields_.get<0>()), FieldRead<Stored_can_distribute_cast>::read(access, fields_.get<1>()), FieldRead<Stored_bind_concat>::read(access, fields_.get<2>())};
    }
    PlanningFields<Stored_can_flatten, Stored_can_distribute_cast, Stored_bind_concat> fields_;
};

class CombineConcatsBindingsStored {
    friend struct FieldCodec<CombineConcats::Bindings>;
    friend struct FieldRead<CombineConcatsBindingsStored>;
    using S0 = typename FieldCodec<decltype(CombineConcats::Bindings::can_flatten)>::Stored;
    using S1 = typename FieldCodec<decltype(CombineConcats::Bindings::can_distribute_cast)>::Stored;
    using S2 = typename FieldCodec<decltype(CombineConcats::Bindings::bind_concat)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit CombineConcatsBindingsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    CombineConcatsBindingsStored(CombineConcatsBindingsStored &&) noexcept = default;
    CombineConcatsBindingsStored(const CombineConcatsBindingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<CombineConcatsBindingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const CombineConcatsBindingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const CombineConcatsBindingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<CombineConcats::Bindings> {
    using Stored = CombineConcatsBindingsStored;
    static Stored store(PlanningOwnerAccess &access, CombineConcats::Bindings value) {
        return Stored({FieldCodec<decltype(CombineConcats::Bindings::can_flatten)>::store(access, std::move(value.can_flatten)),
            FieldCodec<decltype(CombineConcats::Bindings::can_distribute_cast)>::store(access, std::move(value.can_distribute_cast)),
            FieldCodec<decltype(CombineConcats::Bindings::bind_concat)>::store(access, std::move(value.bind_concat))});
    }
};
template<> struct FieldRead<CombineConcatsBindingsStored> {
    using Local = CombineConcats::Bindings;
    static Local read(PlanningOwnerAccess &access, const CombineConcatsBindingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(CombineConcats::Bindings::can_flatten)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(CombineConcats::Bindings::can_distribute_cast)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(CombineConcats::Bindings::bind_concat)>::Stored>::read(access, value.fields_.get<2>())};
    }
};
} // namespace cspark::catalyst
