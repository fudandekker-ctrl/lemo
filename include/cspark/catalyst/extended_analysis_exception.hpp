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
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
// ExtendedAnalysisException.scala: retain the failure's structured identity and
// the checked plan; diagnostic rendering never replaces the simple message.
class ExtendedAnalysisException : public AnalysisException {
public:
    ExtendedAnalysisException(const AnalysisException &, LogicalPlan::Ptr);
    explicit ExtendedAnalysisException(PlanningFailureHandle);
    bool is_exact_failure_source() const noexcept override;
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &) const override;
    static PlanningFailure::Ptr annotate(execution::PlanningOwnerAccess &, PlanningFailure::Ptr, LogicalPlan::Ptr);
    std::string get_message() const;
    execution::PlanningRoot<const LogicalPlan> plan() const { return failure().plan(); }
};
} // namespace cspark::catalyst
