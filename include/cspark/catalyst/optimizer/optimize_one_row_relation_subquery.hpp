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
#include "cspark/catalyst/optimizer/collapse_project.hpp"
namespace cspark::catalyst {
struct OptimizeOneRowRelationSubqueryOptions {
    bool enabled = true;
    bool always_inline = true;
    CollapseProjectOptions collapse_project;
    AliasProjectionOptions projection;
};
class OptimizeOneRowRelationSubqueryOptionsStored {
    friend struct FieldCodec<OptimizeOneRowRelationSubqueryOptions>;
    friend struct FieldRead<OptimizeOneRowRelationSubqueryOptionsStored>;
    using Values = std::tuple<typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::enabled)>::Stored, typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::always_inline)>::Stored, typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::collapse_project)>::Stored, typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::projection)>::Stored>;
    explicit OptimizeOneRowRelationSubqueryOptionsStored(Values &&values) noexcept : fields_(std::move(values)) {}
public:
    OptimizeOneRowRelationSubqueryOptionsStored(const OptimizeOneRowRelationSubqueryOptionsStored &) = default;
    OptimizeOneRowRelationSubqueryOptionsStored(OptimizeOneRowRelationSubqueryOptionsStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::enabled)>::Stored, typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::always_inline)>::Stored, typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::collapse_project)>::Stored, typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::projection)>::Stored> fields_;
};
template<> struct PlanningFieldTraits<OptimizeOneRowRelationSubqueryOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const OptimizeOneRowRelationSubqueryOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const OptimizeOneRowRelationSubqueryOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<OptimizeOneRowRelationSubqueryOptions> {
    using Stored = OptimizeOneRowRelationSubqueryOptionsStored;
    static Stored store(PlanningOwnerAccess &access, OptimizeOneRowRelationSubqueryOptions value) {
        return Stored({FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::enabled)>::store(access, std::move(value.enabled)), FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::always_inline)>::store(access, std::move(value.always_inline)), FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::collapse_project)>::store(access, std::move(value.collapse_project)), FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::projection)>::store(access, std::move(value.projection))});
    }
};
template<> struct FieldRead<OptimizeOneRowRelationSubqueryOptionsStored> {
    using Local = OptimizeOneRowRelationSubqueryOptions;
    static Local read(PlanningOwnerAccess &access, const OptimizeOneRowRelationSubqueryOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::enabled)>::Stored>::read(access, value.fields_.get<0>()), FieldRead<typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::always_inline)>::Stored>::read(access, value.fields_.get<1>()), FieldRead<typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::collapse_project)>::Stored>::read(access, value.fields_.get<2>()), FieldRead<typename FieldCodec<decltype(OptimizeOneRowRelationSubqueryOptions::projection)>::Stored>::read(access, value.fields_.get<3>())};
    }
};
class OptimizeOneRowRelationSubquery final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string name; std::tuple<OptimizeOneRowRelationSubqueryOptionsStored> fields; };
    friend struct NodeFactory<OptimizeOneRowRelationSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, OptimizeOneRowRelationSubqueryOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.OptimizeOneRowRelationSubquery");
        return {std::move(name), {FieldCodec<OptimizeOneRowRelationSubqueryOptions>::store(access, std::move(options))}};
    }
public:
    OptimizeOneRowRelationSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    struct OneRowSubquery {
        static PlanningBorrow<const UnaryNode> unapply(const Ptr &, const OptimizeOneRowRelationSubqueryOptions &);
    };
    Ptr apply(const Ptr &) const override;
private:
    static bool has_correlated_subquery(const Ptr &);
    Ptr rewrite(const Ptr &) const;
    OptimizeOneRowRelationSubqueryOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<OptimizeOneRowRelationSubqueryOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<OptimizeOneRowRelationSubqueryOptionsStored> fields_;
};
} // namespace cspark::catalyst
