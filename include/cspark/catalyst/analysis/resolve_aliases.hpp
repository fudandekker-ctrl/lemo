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
#include "cspark/catalyst/analysis/collation_rules_runner.hpp"

namespace cspark::catalyst {
class ResolveAliases final : public Rule<LogicalPlan> {
public:
    explicit ResolveAliases(std::shared_ptr<const CollationRulesRunner> collation,
        bool run_collation_before_alias_assignment = true)
        : Rule("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveAliases"),
          collation_(std::move(collation)), run_collation_(run_collation_before_alias_assignment) {
        if (run_collation_ && !collation_) throw std::invalid_argument("ResolveAliases requires native collation rules when enabled");
    }
    Ptr apply(const Ptr &) const override;
private:
    std::optional<Ptr> apply_locally(const Ptr &) const;
    const std::shared_ptr<const CollationRulesRunner> collation_;
    const bool run_collation_;
};
} // namespace cspark::catalyst
