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
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/analysis/resolver/relation_id.hpp"
#include <unordered_map>
namespace cspark::catalyst {
class RelationMetadataProvider : public LookupCatalog {
public:
    using RelationsWithResolvedMetadata = std::unordered_map<RelationId, LogicalPlan::Ptr, RelationIdHash>;
    virtual void resolve(const LogicalPlan::Ptr &) = 0;
    std::optional<LogicalPlan::Ptr> get_relation_with_resolved_metadata(
        const std::shared_ptr<const UnresolvedRelation> &) const;
    RelationId relation_id_from_unresolved_relation(const std::shared_ptr<const UnresolvedRelation> &) const;
protected:
    RelationMetadataProvider(std::shared_ptr<CatalogManager>, RelationResolution &, LookupCatalogSettings = {});
    CatalogManager &catalog_manager() const override { return *catalog_manager_; }
    const std::shared_ptr<CatalogManager> catalog_manager_;
    RelationResolution &relation_resolution_;
    RelationsWithResolvedMetadata relations_with_resolved_metadata_;
};
} // namespace cspark::catalyst
