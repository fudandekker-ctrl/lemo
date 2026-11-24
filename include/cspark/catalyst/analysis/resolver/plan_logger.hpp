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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"
namespace cspark::catalyst {
struct PlanLoggerSettings {
    PlanChangeLogLevel plan_level = PlanChangeLogLevel::Trace;
    PlanChangeLogLevel expression_level = PlanChangeLogLevel::Trace;
    PlanningClosure<bool(PlanChangeLogLevel)> enabled;
    PlanningClosure<void(PlanChangeLogLevel, const std::string &)> sink;
};
class PlanLoggerSettingsStored {
    friend struct FieldCodec<PlanLoggerSettings>;
    friend struct FieldRead<PlanLoggerSettingsStored>;
    using S0 = typename FieldCodec<decltype(PlanLoggerSettings::plan_level)>::Stored;
    using S1 = typename FieldCodec<decltype(PlanLoggerSettings::expression_level)>::Stored;
    using S2 = typename FieldCodec<decltype(PlanLoggerSettings::enabled)>::Stored;
    using S3 = typename FieldCodec<decltype(PlanLoggerSettings::sink)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3>;
    explicit PlanLoggerSettingsStored(std::tuple<S0, S1, S2, S3> &&values) noexcept : fields_(std::move(values)) {}
public:
    PlanLoggerSettingsStored(PlanLoggerSettingsStored &&) noexcept = default;
    PlanLoggerSettingsStored(const PlanLoggerSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<PlanLoggerSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PlanLoggerSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PlanLoggerSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<PlanLoggerSettings> {
    using Stored = PlanLoggerSettingsStored;
    static Stored store(PlanningOwnerAccess &access, PlanLoggerSettings value) {
        return Stored({FieldCodec<decltype(PlanLoggerSettings::plan_level)>::store(access, std::move(value.plan_level)),
            FieldCodec<decltype(PlanLoggerSettings::expression_level)>::store(access, std::move(value.expression_level)),
            FieldCodec<decltype(PlanLoggerSettings::enabled)>::store(access, std::move(value.enabled)),
            FieldCodec<decltype(PlanLoggerSettings::sink)>::store(access, std::move(value.sink))});
    }
};
template<> struct FieldRead<PlanLoggerSettingsStored> {
    using Local = PlanLoggerSettings;
    static Local read(PlanningOwnerAccess &access, const PlanLoggerSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(PlanLoggerSettings::plan_level)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(PlanLoggerSettings::expression_level)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(PlanLoggerSettings::enabled)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(PlanLoggerSettings::sink)>::Stored>::read(access, value.fields_.get<3>())};
    }
};

class PlanLogger : public execution::PlanningHeapObject {
public:
private:
    struct GCArgs { std::tuple<PlanLoggerSettingsStored> fields; };
    friend struct NodeFactory<PlanLogger>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanLoggerSettings settings = {}) {
        return {{FieldCodec<PlanLoggerSettings>::store(access, std::move(settings))}};
    }
public:
    PlanLogger(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    void log_plan_resolution_event(const LogicalPlan::Ptr &, const std::string &) const;
    void log_plan_resolution(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &) const;
    void log_expression_tree_resolution_event(const Expression::Ptr &, const std::string &) const;
    void log_expression_tree_resolution(const Expression::Ptr &, const Expression::Ptr &) const;
private:
    void log(PlanChangeLogLevel, const std::function<std::string()> &) const;
    PlanLoggerSettings settings() const { auto access = CurrentAccess::get(); return FieldRead<PlanLoggerSettingsStored>::read(access, fields_.get<0>()); }
    PlanningFields<PlanLoggerSettingsStored> fields_;
};
} // namespace cspark::catalyst
