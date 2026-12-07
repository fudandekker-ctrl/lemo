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
#pragma once
#include "lemo/execution/command/command_string_result.hpp"
#include "lemo/cli/native_plan_result.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace lemo {
// DuckDB binds and materializes VARCHAR columns for completed driver commands.
class NativeCommandStringResultRuntime final : public execution::command::CommandStringResultRuntime {
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativePlanningConnection>>;
    friend struct catalyst::NodeFactory<NativeCommandStringResultRuntime>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, NativePlanningConnection connection) {
        return {catalyst::qualify_native(std::move(connection))};
    }
public:
    NativeCommandStringResultRuntime(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CommandStringResultRuntime(access), fields_(std::move(args)) {}
    execution::CollectedPlanResult::Ptr rows(const std::vector<std::string> &lines) const override {
        duckdb::vector<duckdb::Value> values;
        for (const auto &line : lines) values.emplace_back(line);
        duckdb::vector<duckdb::Value> parameters;
        parameters.push_back(duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(values)));
        return collect("SELECT unnest(?::VARCHAR[]) AS command_output", parameters);
    }
    execution::CollectedPlanResult::Ptr row(const std::string &first, const std::string &second) const override {
        duckdb::vector<duckdb::Value> parameters{duckdb::Value(first), duckdb::Value(second)};
        return collect("SELECT ?::VARCHAR, ?::VARCHAR", parameters);
    }
    void Trace(cppgc::Visitor *visitor) const override { CommandStringResultRuntime::Trace(visitor); fields_.Trace(visitor); }
private:
    execution::CollectedPlanResult::Ptr collect(const char *sql, duckdb::vector<duckdb::Value> &parameters) const {
        auto connection = fields_.get<0>().get().get();
        auto statement = connection->Prepare(sql);
        if (statement->HasError()) statement->GetErrorObject().Throw();
        auto result = statement->Execute(parameters);
        if (result->HasError()) result->ThrowError();
        std::vector<duckdb::unique_ptr<duckdb::DataChunk>> chunks;
        std::vector<std::reference_wrapper<duckdb::DataChunk>> views;
        while (auto batch = result->Fetch()) chunks.push_back(std::move(batch));
        for (auto &batch : chunks) views.emplace_back(*batch);
        return collected_native_plan_result(std::make_shared<NativeLocalRelationData>(fields_.get<0>().get(), result->GetTypes(), views));
    }
    catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>> fields_;
};
} // namespace lemo
