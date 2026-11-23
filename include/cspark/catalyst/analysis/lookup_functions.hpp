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
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
// Analyzer.LookupFunctions: existence precheck, never binding or calculation.
class LookupFunctions final : public Rule<LogicalPlan>, public LookupCatalog {
public:
    LookupFunctions(std::shared_ptr<CatalogManager>, std::shared_ptr<RelationResolution>,
        std::shared_ptr<FunctionResolution>, bool case_sensitive_analysis = false, LookupCatalogSettings = {});
    Ptr apply(const Ptr &) const override;
    std::vector<std::string> normalize_func_name(const std::vector<std::string> &) const;
protected:
    CatalogManager &catalog_manager() const override { return *catalog_manager_; }
private:
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const std::shared_ptr<RelationResolution> relation_resolution_;
    const std::shared_ptr<FunctionResolution> function_resolution_;
    const bool case_sensitive_analysis_;
};
} // namespace cspark::catalyst
