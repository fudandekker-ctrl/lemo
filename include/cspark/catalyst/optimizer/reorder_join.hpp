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
#include "cspark/catalyst/optimizer/star_schema_detection.hpp"
namespace cspark::catalyst {
struct ReorderJoinOptions {
    bool star_schema_detection = false;
    StarSchemaDetectionOptions star_schema;
};
class ReorderJoinOptionsStored {
    friend struct FieldCodec<ReorderJoinOptions>;
    friend struct FieldRead<ReorderJoinOptionsStored>;
    using S0 = typename FieldCodec<decltype(ReorderJoinOptions::star_schema_detection)>::Stored;
    using S1 = typename FieldCodec<decltype(ReorderJoinOptions::star_schema)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit ReorderJoinOptionsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    ReorderJoinOptionsStored(ReorderJoinOptionsStored &&) noexcept = default;
    ReorderJoinOptionsStored(const ReorderJoinOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ReorderJoinOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ReorderJoinOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ReorderJoinOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ReorderJoinOptions> {
    using Stored = ReorderJoinOptionsStored;
    static Stored store(PlanningOwnerAccess &access, ReorderJoinOptions value) {
        return Stored({FieldCodec<decltype(ReorderJoinOptions::star_schema_detection)>::store(access, std::move(value.star_schema_detection)),
            FieldCodec<decltype(ReorderJoinOptions::star_schema)>::store(access, std::move(value.star_schema))});
    }
};
template<> struct FieldRead<ReorderJoinOptionsStored> {
    using Local = ReorderJoinOptions;
    static Local read(PlanningOwnerAccess &access, const ReorderJoinOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ReorderJoinOptions::star_schema_detection)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(ReorderJoinOptions::star_schema)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

class ReorderJoin final : public Rule<LogicalPlan>, public PredicateHelper {
public:
    using Input = ExtractFiltersAndInnerJoins::Input;
    static Ptr create_ordered_join(std::vector<Input>, Expression::Children);
private:
    struct GCArgs { std::string name; std::tuple<ReorderJoinOptionsStored> fields; };
    friend struct NodeFactory<ReorderJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access, ReorderJoinOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.ReorderJoin");

        return {std::move(name), {FieldCodec<ReorderJoinOptions>::store(access, std::move(options))}};
    }
public:
    ReorderJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    ReorderJoinOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<ReorderJoinOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<ReorderJoinOptionsStored> fields_;
};
} // namespace cspark::catalyst
