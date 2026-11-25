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
// Spark 4.0.1 InvalidAQEPlanException.scala; typed owner-record adaptation.
#pragma once
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "lemo/catalyst/trees/tree_node.hpp"
namespace lemo::execution::adaptive {
class InvalidAQEPlanException final : public std::runtime_error, public catalyst::PlanningFailureSource {
public:
    InvalidAQEPlanException(std::string message, catalyst::AnyTreeNode::AnyPtr plan);
    explicit InvalidAQEPlanException(catalyst::PlanningFailureHandle failure)
        : std::runtime_error(failure.simple_message()), failure_(std::move(failure)) {}
    bool is_exact_failure_source() const noexcept override { return true; }
    catalyst::PlanningFailure::Ptr capture_into(PlanningOwnerAccess &access) const override {
        return catalyst::PlanningFailure::import_handle(access,failure_);
    }
    catalyst::AnyTreeNode::AnyPtr plan() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::PlanningFailure::import_handle(access,failure_)->actual();
    }
private:
    static void rethrow_record(catalyst::PlanningFailureHandle failure) { throw InvalidAQEPlanException(std::move(failure)); }
    catalyst::PlanningFailureHandle failure_; // External facade only, never stored in a managed field.
};
} // namespace lemo::execution::adaptive
