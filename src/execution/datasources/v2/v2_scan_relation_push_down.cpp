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
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/catalog/supports_read.hpp"
namespace cspark::execution::datasources::v2 {
namespace c = catalyst;
V2ScanRelationPushDown::Ptr V2ScanRelationPushDown::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null V2ScanRelationPushDown input");
    return plan->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        const auto relation = c::CurrentAccess::get().cast<const c::DataSourceV2Relation>(node);
        if (!relation) return {};
        const auto readable = c::CurrentAccess::get().cast<const c::SupportsRead>(relation->table());
        if (!readable || !relation->table()->capabilities().count(c::TableCapability::BATCH_READ))
            throw c::UnsupportedScanPath("DataSourceV2Relation requires SupportsRead and BATCH_READ");
        // No memoization by Table or LP pointer: every occurrence receives its
        // own mutable builder, even if a source relation object is shared.
        auto builder = readable->new_scan_builder(relation->options());
        if (!builder) throw std::invalid_argument("SupportsRead.new_scan_builder returned null");
        auto scan = builder->build();
        if (!scan) throw std::invalid_argument("ScanBuilder.build returned null");
        auto access = c::CurrentAccess::get();
        auto result = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, relation, std::move(scan), relation->output());
        result->copy_tags_from(*relation);
        return result;
    });
}
} // namespace cspark::execution::datasources::v2
