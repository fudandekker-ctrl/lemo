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
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
namespace lemo::execution::adaptive {
InvalidAQEPlanException::InvalidAQEPlanException(std::string message, catalyst::AnyTreeNode::AnyPtr plan)
    : std::runtime_error(message) {
    if (!plan) throw std::invalid_argument("InvalidAQEPlanException requires its actual plan");
    auto access = catalyst::CurrentAccess::get();
    catalyst::PlanningFailureValue fields(catalyst::PlanningFailureKind::InvalidAQE,"","",{}, {},std::move(message));
    auto failure = catalyst::PlanningFailure::from_fields(access,std::move(fields),plan,{},
        {catalyst::PlanningFailureKind::InvalidAQE,&rethrow_record});
    failure_ = catalyst::PlanningFailure::export_handle(access,failure);
}
} // namespace lemo::execution::adaptive
