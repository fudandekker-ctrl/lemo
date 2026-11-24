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
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
namespace cspark::catalyst {
// SQLConf snapshot and parser boundary, shared by Analyzer's hint rules.
// A missing SQL identifier parser rejects only string partition expressions.
struct ResolveHintsSettings {
    bool disable_hints = false;
    bool adaptive_execution_enabled = true;
    PartitionExpressionOptions partition_expression_options;
    PlanningClosure<bool(const std::string &, const std::string &)> resolver;
    PlanningClosure<std::vector<std::string>(const std::string &)> parse_multipart_identifier;
};
class ResolveHintsSettingsStored {
    friend struct FieldCodec<ResolveHintsSettings>;
    friend struct FieldRead<ResolveHintsSettingsStored>;
    using S0 = typename FieldCodec<decltype(ResolveHintsSettings::disable_hints)>::Stored;
    using S1 = typename FieldCodec<decltype(ResolveHintsSettings::adaptive_execution_enabled)>::Stored;
    using S2 = typename FieldCodec<decltype(ResolveHintsSettings::partition_expression_options)>::Stored;
    using S3 = typename FieldCodec<decltype(ResolveHintsSettings::resolver)>::Stored;
    using S4 = typename FieldCodec<decltype(ResolveHintsSettings::parse_multipart_identifier)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4>;
    explicit ResolveHintsSettingsStored(std::tuple<S0, S1, S2, S3, S4> &&values) noexcept : fields_(std::move(values)) {}
public:
    ResolveHintsSettingsStored(ResolveHintsSettingsStored &&) noexcept = default;
    ResolveHintsSettingsStored(const ResolveHintsSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ResolveHintsSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ResolveHintsSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ResolveHintsSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ResolveHintsSettings> {
    using Stored = ResolveHintsSettingsStored;
    static Stored store(PlanningOwnerAccess &access, ResolveHintsSettings value) {
        return Stored({FieldCodec<decltype(ResolveHintsSettings::disable_hints)>::store(access, std::move(value.disable_hints)),
            FieldCodec<decltype(ResolveHintsSettings::adaptive_execution_enabled)>::store(access, std::move(value.adaptive_execution_enabled)),
            FieldCodec<decltype(ResolveHintsSettings::partition_expression_options)>::store(access, std::move(value.partition_expression_options)),
            FieldCodec<decltype(ResolveHintsSettings::resolver)>::store(access, std::move(value.resolver)),
            FieldCodec<decltype(ResolveHintsSettings::parse_multipart_identifier)>::store(access, std::move(value.parse_multipart_identifier))});
    }
};
template<> struct FieldRead<ResolveHintsSettingsStored> {
    using Local = ResolveHintsSettings;
    static Local read(PlanningOwnerAccess &access, const ResolveHintsSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ResolveHintsSettings::disable_hints)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(ResolveHintsSettings::adaptive_execution_enabled)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(ResolveHintsSettings::partition_expression_options)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(ResolveHintsSettings::resolver)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(ResolveHintsSettings::parse_multipart_identifier)>::Stored>::read(access, value.fields_.get<4>())};
    }
};

class ResolveHints {
public:
    class ResolveJoinStrategyHints final : public Rule<LogicalPlan> {
        struct GCArgs { std::string name; std::tuple<cppgc::Member<const HintErrorHandler>, ResolveHintsSettingsStored> fields; };
        friend struct NodeFactory<ResolveJoinStrategyHints>;
        static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const HintErrorHandler> handler, ResolveHintsSettings settings = {}) {
            if (!handler) throw std::invalid_argument("missing hint error handler");
            return {"org.apache.spark.sql.catalyst.analysis.ResolveHints$ResolveJoinStrategyHints",
                {access.member(handler), FieldCodec<ResolveHintsSettings>::store(access, std::move(settings))}};
        }
    public:
        ResolveJoinStrategyHints(PlanningOwnerAccess &access, GCArgs &&args) noexcept
            : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
        void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
        Ptr apply(const Ptr &) const override;
    private:
        PlanningBorrow<const HintErrorHandler> handler() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
        ResolveHintsSettings settings() const { auto access = CurrentAccess::get(); return FieldRead<ResolveHintsSettingsStored>::read(access, fields_.get<1>()); }
        PlanningFields<cppgc::Member<const HintErrorHandler>, ResolveHintsSettingsStored> fields_;
    };
    class ResolveCoalesceHints final : public Rule<LogicalPlan> {
        struct GCArgs { std::string name; std::tuple<ResolveHintsSettingsStored> fields; };
        friend struct NodeFactory<ResolveCoalesceHints>;
        static GCArgs prepare(PlanningOwnerAccess &access, ResolveHintsSettings settings = {}) {
            return {"org.apache.spark.sql.catalyst.analysis.ResolveHints$ResolveCoalesceHints",
                {FieldCodec<ResolveHintsSettings>::store(access, std::move(settings))}};
        }
    public:
        ResolveCoalesceHints(PlanningOwnerAccess &access, GCArgs &&args) noexcept
            : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
        void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
        Ptr apply(const Ptr &) const override;
    private:
        ResolveHintsSettings settings() const { auto access = CurrentAccess::get(); return FieldRead<ResolveHintsSettingsStored>::read(access, fields_.get<0>()); }
        PlanningFields<ResolveHintsSettingsStored> fields_;
    };
    class RemoveAllHints : public Rule<LogicalPlan> {
    protected:
        struct BaseGCArgs { std::string name; std::tuple<cppgc::Member<const HintErrorHandler>> fields; };
        static BaseGCArgs prepare_base(PlanningOwnerAccess &access, PlanningBorrow<const HintErrorHandler> handler, std::string name) {
            if (!handler) throw std::invalid_argument("missing hint error handler");
            return {std::move(name), {access.member(handler)}};
        }
    public:
        RemoveAllHints(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
            : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    private:
        using GCArgs = BaseGCArgs;
        friend struct NodeFactory<RemoveAllHints>;
        static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const HintErrorHandler> handler) {
            return prepare_base(access, std::move(handler), "org.apache.spark.sql.catalyst.analysis.ResolveHints$RemoveAllHints");
        }
    public:
        Ptr apply(const Ptr &) const override;
        void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    private:
        PlanningBorrow<const HintErrorHandler> handler() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
        PlanningFields<cppgc::Member<const HintErrorHandler>> fields_;
    };
    class DisableHints final : public RemoveAllHints {
        struct GCArgs { BaseGCArgs base; std::tuple<bool> fields; };
        friend struct NodeFactory<DisableHints>;
        static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const HintErrorHandler> handler, bool disabled = false) {
            return {prepare_base(access, std::move(handler), "org.apache.spark.sql.catalyst.analysis.ResolveHints$DisableHints"), {disabled}};
        }
    public:
        DisableHints(PlanningOwnerAccess &access, GCArgs &&args) noexcept
            : RemoveAllHints(access, std::move(args.base)), fields_(std::move(args.fields)) {}
        void Trace(cppgc::Visitor *visitor) const override { RemoveAllHints::Trace(visitor); fields_.Trace(visitor); }
        Ptr apply(const Ptr &) const override;
    private:
        PlanningFields<bool> fields_;
    };
};
} // namespace cspark::catalyst
