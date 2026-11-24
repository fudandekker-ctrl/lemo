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
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_registry.hpp"
namespace cspark::catalyst {
class LateralColumnAliasProhibitedRegistry final : public LateralColumnAliasRegistry {
    struct GCArgs{};friend struct NodeFactory<LateralColumnAliasProhibitedRegistry>;
    static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    LateralColumnAliasProhibitedRegistry(PlanningOwnerAccess &access,GCArgs &&)noexcept:LateralColumnAliasRegistry(access){}
    AliasPtr with_new_lca_scope(const std::function<AliasPtr()> &body) const override { return body(); }
    std::optional<AttributePtr> get_attribute(const std::string &) const override { throw_lca_resolution_not_enabled(); }
    Levels get_alias_dependency_levels() const override { throw_lca_resolution_not_enabled(); }
    void mark_attribute_laterally_referenced(AttributePtr) const override { throw_lca_resolution_not_enabled(); }
    bool is_attribute_laterally_referenced(const AttributePtr &) const override { throw_lca_resolution_not_enabled(); }
};
} // namespace cspark::catalyst
