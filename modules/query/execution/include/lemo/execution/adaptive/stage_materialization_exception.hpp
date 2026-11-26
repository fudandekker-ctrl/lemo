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
// Source multiFailuresInStageMaterializationError + suppressed causes.
#pragma once
#include "lemo/catalyst/analysis/planning_failure.hpp"
namespace lemo::execution::adaptive {
class StageMaterializationException final : public std::runtime_error, public catalyst::PlanningFailureSource {
public:
    explicit StageMaterializationException(const std::vector<catalyst::PlanningFailure::Ptr> &);
    explicit StageMaterializationException(catalyst::PlanningFailureHandle failure)
        : std::runtime_error(failure.simple_message()),failure_(std::move(failure)) {}
    bool is_exact_failure_source() const noexcept override { return true; }
    catalyst::PlanningFailure::Ptr capture_into(PlanningOwnerAccess &access) const override { return catalyst::PlanningFailure::import_handle(access,failure_); }
    const catalyst::PlanningFailureHandle &failure() const { return failure_; }
private:
    static void rethrow_record(catalyst::PlanningFailureHandle failure) { throw StageMaterializationException(std::move(failure)); }
    catalyst::PlanningFailureHandle failure_;
};
} // namespace lemo::execution::adaptive
