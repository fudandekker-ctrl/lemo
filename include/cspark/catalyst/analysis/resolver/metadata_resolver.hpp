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
#include "cspark/catalyst/analysis/resolver/relation_metadata_provider.hpp"
#include "cspark/catalyst/analysis/resolver/delegates_resolution_to_extensions.hpp"
#include "cspark/catalyst/analysis/resolver/prohibited_resolver.hpp"
namespace cspark::catalyst {
class MetadataResolver final : public RelationMetadataProvider, public DelegatesResolutionToExtensions {
public:
    MetadataResolver(std::shared_ptr<CatalogManager>, RelationResolution &,
        std::vector<std::shared_ptr<const ResolverExtension>> extensions = {}, LookupCatalogSettings = {});
    void resolve(const LogicalPlan::Ptr &) override;
protected:
    const std::vector<std::shared_ptr<const ResolverExtension>> &extensions() const override { return extensions_; }
private:
    const std::vector<std::shared_ptr<const ResolverExtension>> extensions_;
    ProhibitedResolver prohibited_resolver_;
};
} // namespace cspark::catalyst
