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
#include "cspark/catalyst/catalog/lookup_catalog.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/time_travel_spec.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
namespace cspark::catalyst {
class TemporaryViewRelation;
struct RelationResolutionSettings {
    std::string timestamp_key = "timestampAsOf";
    std::string version_key = "versionAsOf";
    std::string session_time_zone = "UTC";
};
class RelationResolution : public LookupCatalog {
private:
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const AttributeSeq::Resolver name_comparator_;
    const RelationResolutionSettings settings_;
public:
    RelationResolution(std::shared_ptr<CatalogManager>, AttributeSeq::Resolver,
                       LookupCatalogSettings = {}, RelationResolutionSettings = {});
    virtual std::vector<std::string> expand_identifier(const std::vector<std::string> &) const;
    virtual std::optional<LogicalPlan::Ptr> resolve_relation(
        const std::shared_ptr<const UnresolvedRelation> &, std::optional<TimeTravelSpec> = {});
    virtual std::optional<std::shared_ptr<const TemporaryViewRelation>> lookup_temp_view(
        const std::vector<std::string> &) const;
    const std::shared_ptr<SessionCatalog> v1_session_catalog;
protected:
    CatalogManager &catalog_manager() const override { return *catalog_manager_; }
private:
    bool is_referred_temp_view_name(const std::vector<std::string> &) const;
};
} // namespace cspark::catalyst
