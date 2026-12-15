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
// Fixed Spark 4.0.1 InferWindowGroupLimit.scala, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>
#include "lemo/catalyst/optimizer/optimize_window_functions.hpp"
namespace lemo::catalyst {
struct InferWindowGroupLimitOptions {
    int32_t threshold = 1000;
    int32_t top_k_sort_fallback_threshold = std::numeric_limits<int32_t>::max() - 15;
    PlanningBorrow<const OptimizeWindowFunctionsBackend> backend;
};
class InferWindowGroupLimitOptionsStored {
    friend struct FieldCodec<InferWindowGroupLimitOptions>;
    friend struct FieldRead<InferWindowGroupLimitOptionsStored>;
    using S0 = typename FieldCodec<decltype(InferWindowGroupLimitOptions::threshold)>::Stored;
    using S1 = typename FieldCodec<decltype(InferWindowGroupLimitOptions::top_k_sort_fallback_threshold)>::Stored;
    using S2 = typename FieldCodec<decltype(InferWindowGroupLimitOptions::backend)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit InferWindowGroupLimitOptionsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    InferWindowGroupLimitOptionsStored(InferWindowGroupLimitOptionsStored &&) noexcept = default;
    InferWindowGroupLimitOptionsStored(const InferWindowGroupLimitOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<InferWindowGroupLimitOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const InferWindowGroupLimitOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const InferWindowGroupLimitOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<InferWindowGroupLimitOptions> {
    using Stored = InferWindowGroupLimitOptionsStored;
    static Stored store(PlanningOwnerAccess &access, InferWindowGroupLimitOptions value) {
        return Stored({FieldCodec<decltype(InferWindowGroupLimitOptions::threshold)>::store(access, std::move(value.threshold)),
            FieldCodec<decltype(InferWindowGroupLimitOptions::top_k_sort_fallback_threshold)>::store(access, std::move(value.top_k_sort_fallback_threshold)),
            FieldCodec<decltype(InferWindowGroupLimitOptions::backend)>::store(access, std::move(value.backend))});
    }
};
template<> struct FieldRead<InferWindowGroupLimitOptionsStored> {
    using Local = InferWindowGroupLimitOptions;
    static int32_t top_k_sort_fallback_threshold(PlanningOwnerAccess &access, const InferWindowGroupLimitOptionsStored &value) {
        return FieldRead<InferWindowGroupLimitOptionsStored::S1>::read(access, value.fields_.get<1>());
    }
    static Local read(PlanningOwnerAccess &access, const InferWindowGroupLimitOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(InferWindowGroupLimitOptions::threshold)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(InferWindowGroupLimitOptions::top_k_sort_fallback_threshold)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(InferWindowGroupLimitOptions::backend)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class InferWindowGroupLimit final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string rule_name; std::tuple<int32_t, int32_t, cppgc::Member<const OptimizeWindowFunctionsBackend>> fields; };
    friend struct NodeFactory<InferWindowGroupLimit>;
    static GCArgs prepare(PlanningOwnerAccess &, InferWindowGroupLimitOptions = {});
public:
    InferWindowGroupLimit(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    std::optional<int32_t> extract_limits(const Expression::Ptr &, const AttributePtr &) const;
    Ptr apply(const Ptr &) const override;
private:
    static bool is_expanding_window(const NamedExpression::Ptr &);
    static bool supports(const Expression::Ptr &);
    InferWindowGroupLimitOptions options_value() const { auto access=CurrentAccess::get(); return {fields_.get<0>(), fields_.get<1>(), access.local(fields_.get<2>())}; }
    PlanningFields<int32_t, int32_t, cppgc::Member<const OptimizeWindowFunctionsBackend>> fields_;
};
} // namespace lemo::catalyst
