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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"

namespace cspark::catalyst {
class EliminateResolvedHint final:public Rule<LogicalPlan> {
public:
    explicit EliminateResolvedHint(HintErrorHandler &handler,bool pull_hints_into_subqueries=true)
        :Rule("org.apache.spark.sql.catalyst.optimizer.EliminateResolvedHint"),handler_(handler),pull_subqueries_(pull_hints_into_subqueries){}
    Ptr apply(const Ptr&)const override;
    Ptr pull_hints_into_subqueries(const Ptr&)const;
    std::pair<Ptr,std::vector<HintInfo>>extract_hints_from_plan(const Ptr&)const;
private:
    std::optional<HintInfo>merge_hints(const std::vector<HintInfo>&)const;
    HintErrorHandler &handler_;
    const bool pull_subqueries_;
};
} // namespace cspark::catalyst
