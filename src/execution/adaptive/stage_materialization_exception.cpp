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
#include "lemo/execution/adaptive/stage_materialization_exception.hpp"
namespace lemo::execution::adaptive {
StageMaterializationException::StageMaterializationException(const std::vector<catalyst::PlanningFailure::Ptr> &errors)
    : std::runtime_error("Multiple failures in stage materialization.") {
    if (errors.size()<2) throw std::invalid_argument("aggregate AQE materialization error requires multiple failures");
    for (auto error:errors) if(!error) throw std::invalid_argument("aggregate AQE error must retain every actual failure");
    auto access=execution::CurrentAccess::get();
    std::vector<catalyst::PlanningFailure::Ptr> suppressed(errors.begin()+1,errors.end());
    catalyst::PlanningFailureValue value(catalyst::PlanningFailureKind::StageMaterialization,
        "_LEGACY_ERROR_TEMP_2235","",{}, {},what());
    auto record=catalyst::PlanningFailure::from_fields(access,std::move(value),{},errors[0],
        {catalyst::PlanningFailureKind::StageMaterialization,&rethrow_record},std::move(suppressed));
    failure_=catalyst::PlanningFailure::export_handle(access,record);
}
} // namespace lemo::execution::adaptive
