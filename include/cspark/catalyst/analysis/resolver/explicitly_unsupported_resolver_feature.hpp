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
#include "cspark/catalyst/analysis/planning_failure.hpp"
#include <stdexcept>
#include <string>
namespace cspark::catalyst {
// Only upstream's explicit allowlist/control-flow cases use this type.
// Missing port coverage must not silently become Hybrid fallback eligibility.
class ExplicitlyUnsupportedResolverFeature : public std::runtime_error, public PlanningFailureSource {
public:
    explicit ExplicitlyUnsupportedResolverFeature(const std::string &reason)
        : std::runtime_error("The single-pass analyzer cannot process this query or command because it does not yet support " + reason + ".") {}
    explicit ExplicitlyUnsupportedResolverFeature(PlanningFailureHandle handle)
        : std::runtime_error(handle.simple_message()), failure_(std::move(handle)) {}
    bool is_exact_failure_source() const noexcept override;
    PlanningFailure::Ptr capture_into(execution::PlanningOwnerAccess &) const override;
    const PlanningFailureHandle &failure() const noexcept { return failure_; }
private:
    PlanningFailureHandle failure_;
};
} // namespace cspark::catalyst
