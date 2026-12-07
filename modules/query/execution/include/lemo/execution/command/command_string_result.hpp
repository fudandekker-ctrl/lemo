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
#include "lemo/execution/collected_plan_result.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include <string>
namespace lemo::execution::command {
// Completed text results for driver commands.
class CommandStringResultRuntime : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CommandStringResultRuntime>;
    virtual CollectedPlanResult::Ptr rows(const std::vector<std::string> &) const = 0;
    virtual CollectedPlanResult::Ptr row(const std::string &, const std::string &) const {
        throw UnsupportedQueryExecutionPath("two-column command string result is unavailable");
    }
protected:
    explicit CommandStringResultRuntime(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution::command
