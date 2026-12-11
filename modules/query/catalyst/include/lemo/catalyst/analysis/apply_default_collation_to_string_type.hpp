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
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// Fixed ApplyDefaultCollationToStringType.scala:40-105. The represented native
// read-query domain consumes the real root/context dispatch: no inherited
// collation leaves the original bound tree intact. DDL/View metadata rewriting
// and a defined AnalysisContext collation require native default-string type
// identity/propagation support and fail explicitly until that provider exists.
// This rule neither resets existing collations nor supplies an identity backend.
class ApplyDefaultCollationToStringType final : public Rule<LogicalPlan> {
public:
    // A recognized root can expose the read query that still needs domain
    // checking. An engaged empty pointer represents a metadata-only command.
    using MetadataCommand = PlanningClosure<std::optional<Ptr>(const Ptr &)>;
private:
    using StoredCommand = FieldCodec<MetadataCommand>::Stored;
    struct GCArgs { std::string rule_name; std::tuple<StoredCommand> fields; };
    friend struct NodeFactory<ApplyDefaultCollationToStringType>;
    static GCArgs prepare(PlanningOwnerAccess &access, MetadataCommand command = {}) {
        return {"org.apache.spark.sql.catalyst.analysis.ApplyDefaultCollationToStringType",
            {FieldCodec<MetadataCommand>::store(access, std::move(command))}};
    }
public:
    ApplyDefaultCollationToStringType(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    static void check_native_read_domain(const Ptr &);
    PlanningFields<StoredCommand> fields_;
};
} // namespace lemo::catalyst
