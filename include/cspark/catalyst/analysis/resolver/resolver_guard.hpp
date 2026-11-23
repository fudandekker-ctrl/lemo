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
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/internal/legacy_behavior_policy.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
// Typed values of the corresponding SQLConf entries; the query owner supplies
// the configuration snapshot rather than introducing a second global SQLConf.
enum class HiveCaseSensitiveInferenceMode { INFER_AND_SAVE, INFER_ONLY, NEVER_INFER };
struct ResolverGuardSettings {
    bool case_sensitive_analysis = false;
    HiveCaseSensitiveInferenceMode case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::NEVER_INFER;
    bool legacy_inline_cte_in_commands = false;
    LegacyBehaviorPolicy legacy_cte_precedence_policy = LegacyBehaviorPolicy::CORRECTED;
};
// Source one-shot shape guard. Acceptance is not native binding or validation.
class ResolverGuard {
public:
    explicit ResolverGuard(std::shared_ptr<CatalogManager>, ResolverGuardSettings settings = {});
    virtual ~ResolverGuard() = default;
    virtual bool apply(const LogicalPlan::Ptr &) const;
private:
    bool check_conf_values() const;
    bool check_variables() const;
    bool check_operator(const LogicalPlan &) const;
    bool check_expression(const Expression &) const;
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const ResolverGuardSettings settings_;
};
} // namespace cspark::catalyst
