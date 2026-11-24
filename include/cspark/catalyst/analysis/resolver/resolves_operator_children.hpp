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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class ResolvesOperatorChildren {
protected:
    template<class Operator,class F> PlanningBorrow<const Operator> with_resolved_children(
        const PlanningBorrow<const Operator> &unresolved,F &&resolve) const {
        if (!unresolved) throw std::invalid_argument("null unresolved operator");
        LogicalPlan::Children children;
        for (const auto &child:unresolved->children()) children.push_back(resolve(child));
        auto result=CurrentAccess::get().template cast<const Operator>(unresolved->with_new_children(std::move(children)));
        if (!result) throw std::logic_error("withNewChildren changed operator type");
        return result;
    }
};
} // namespace cspark::catalyst
