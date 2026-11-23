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
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include <unordered_map>
namespace cspark::catalyst {
class AnalyzerBridgeState {
public:
    struct RelationHash {
        size_t operator()(const std::shared_ptr<const UnresolvedRelation> &p) const { return p?p->hash_code():0; }
    };
    struct RelationEquals {
        bool operator()(const std::shared_ptr<const UnresolvedRelation> &a,const std::shared_ptr<const UnresolvedRelation> &b) const {
            return a==b || (a && b && a->fast_equals(*b));
        }
    };
    using RelationsWithResolvedMetadata = std::unordered_map<std::shared_ptr<const UnresolvedRelation>,LogicalPlan::Ptr,RelationHash,RelationEquals>;
    explicit AnalyzerBridgeState(RelationsWithResolvedMetadata relations = {}) : relations_with_resolved_metadata(std::move(relations)) {}
    RelationsWithResolvedMetadata relations_with_resolved_metadata;
};
} // namespace cspark::catalyst
