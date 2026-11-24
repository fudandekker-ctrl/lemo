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
#include "cspark/catalyst/analysis/resolver/resolver_extension.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
class ProhibitedResolver final : public execution::PlanningHeapObject,public LogicalPlanResolver {
    struct GCArgs{};friend struct NodeFactory<ProhibitedResolver>;
    static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    ProhibitedResolver(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);LogicalPlanResolver::Trace(v);}
    LogicalPlan::Ptr resolve(const LogicalPlan::Ptr &) const override {
        throw CatalystInternalError("Resolver cannot be used here", Origin{});
    }
};
} // namespace cspark::catalyst
