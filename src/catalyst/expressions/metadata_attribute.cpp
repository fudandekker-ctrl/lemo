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
#include "cspark/catalyst/expressions/metadata_attribute.hpp"

namespace cspark::catalyst {
execution::PlanningBorrow<const AttributeReference> MetadataAttribute::create(std::string name, duckdb::LogicalType type, bool nullable) {
    auto annotations = metadata(name);
    auto access = execution::CurrentAccess::get();
    return NodeFactory<AttributeReference>::make(access, std::move(name), std::move(type), nullable, std::move(annotations));
}
execution::PlanningBorrow<const AttributeReference> MetadataAttribute::unapply(const execution::PlanningBorrow<const AttributeReference> &attribute) {
    return attribute && is_valid(attribute->metadata()) ? attribute : execution::PlanningBorrow<const AttributeReference>{};
}
Metadata MetadataAttribute::metadata(const std::string &name, const Metadata &source) {
    return MetadataBuilder().with_metadata(source).put(metadata_col_attr_key, name).build();
}
namespace {
bool preserved(const Attribute &attribute, const char *key, bool default_value) {
    const auto metadata = attribute.metadata();
    return metadata.contains(key) ? metadata.get<bool>(key) : default_value;
}
}
bool MetadataAttribute::is_preserved_on_delete(const Attribute &attribute) { return preserved(attribute, "__preserve_on_delete", true); }
bool MetadataAttribute::is_preserved_on_update(const Attribute &attribute) { return preserved(attribute, "__preserve_on_update", true); }
bool MetadataAttribute::is_preserved_on_reinsert(const Attribute &attribute) { return preserved(attribute, "__preserve_on_reinsert", false); }
std::optional<std::pair<execution::PlanningBorrow<const AttributeReference>, std::string>>
MetadataAttributeWithLogicalName::unapply(const execution::PlanningBorrow<const AttributeReference> &attribute) {
    if (auto matched = MetadataAttribute::unapply(attribute)) return std::make_pair(matched, matched->metadata().get<std::string>(metadata_col_attr_key));
    return {};
}
bool MetadataColumnHelper::qualified_access_only() const {
    const auto metadata = attribute_->metadata();
    return is_metadata_col() && metadata.contains(qualified_access_only_key) && metadata.get<bool>(qualified_access_only_key);
}
AttributePtr MetadataColumnHelper::mark_as_qualified_access_only() const {
    return attribute_->with_metadata(MetadataBuilder().with_metadata(attribute_->metadata())
        .put(metadata_col_attr_key, attribute_->name()).put(qualified_access_only_key, true).build());
}
AttributePtr MetadataColumnHelper::mark_as_allow_any_access() const {
    if (!qualified_access_only()) return attribute_;
    return attribute_->with_metadata(MetadataBuilder().with_metadata(attribute_->metadata()).remove(qualified_access_only_key).build());
}
} // namespace cspark::catalyst
