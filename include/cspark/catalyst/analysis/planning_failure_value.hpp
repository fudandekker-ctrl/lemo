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
#include "cspark/catalyst/analysis/planning_failure_fields.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include <typeinfo>

namespace cspark::catalyst {
inline std::optional<PlanningFailureValue> PlanningFailureValue::from_exception(const std::exception &error) {
    if (typeid(error) == typeid(ExtendedAnalysisException))
        return capture_analysis(PlanningFailureKind::ExtendedAnalysis,
            static_cast<const ExtendedAnalysisException &>(error));
    if (typeid(error) == typeid(AnalysisException))
        return capture_analysis(PlanningFailureKind::Analysis, static_cast<const AnalysisException &>(error));
    if (typeid(error) == typeid(CatalystInternalError)) {
        const auto &internal = static_cast<const CatalystInternalError &>(error);
        return PlanningFailureValue(PlanningFailureKind::Internal, internal.condition,
            internal.sql_state, {}, PlanningFailureOriginValue::capture(internal.origin), internal.what());
    }
    if (typeid(error) == typeid(ExplicitlyUnsupportedResolverFeature))
        return PlanningFailureValue(PlanningFailureKind::UnsupportedResolver, {}, {}, {}, {}, error.what());
    return std::nullopt;
}
inline PlanningFailureValue PlanningFailureValue::capture_analysis(PlanningFailureKind kind,
        const AnalysisException &error) {
    return PlanningFailureValue(kind, error.condition, error.sql_state, error.parameters,
        PlanningFailureOriginValue::capture(error.origin), error.get_simple_message());
}
} // namespace cspark::catalyst
