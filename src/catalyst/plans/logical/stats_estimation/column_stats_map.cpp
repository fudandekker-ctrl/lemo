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
#include "cspark/catalyst/plans/logical/stats_estimation/column_stats_map.hpp"
namespace cspark::catalyst {
bool ColumnStatsMap::contains(const Attribute &attribute) const {
    return updated_.count(attribute.expr_id()) || original_.contains(attribute);
}
std::optional<ColumnStat> ColumnStatsMap::get(const Attribute &attribute) const {
    const auto found = updated_.find(attribute.expr_id());
    if (found != updated_.end()) return found->second.second;
    return original_.get(attribute);
}
ColumnStat ColumnStatsMap::at(const Attribute &attribute) const { return get(attribute).value(); }
bool ColumnStatsMap::has_count_stats(const Attribute &attribute) const {
    const auto stat = get(attribute); return stat && stat->has_count_stats();
}
bool ColumnStatsMap::has_distinct_count(const Attribute &attribute) const {
    const auto stat = get(attribute); return stat && stat->distinct_count.has_value();
}
bool ColumnStatsMap::has_min_max_stats(const Attribute &attribute) const {
    const auto stat = get(attribute); return stat && stat->has_min_max_stats();
}
void ColumnStatsMap::update(AttributePtr attribute, ColumnStat stat) {
    if (!attribute) throw std::invalid_argument("ColumnStatsMap requires an Attribute");
    const auto id = attribute->expr_id();
    updated_.insert_or_assign(id, std::make_pair(std::move(attribute), std::move(stat)));
}
AttributeMap<ColumnStat> ColumnStatsMap::output_column_stats(const BigInt &before, const BigInt &after) const {
    AttributeMap<ColumnStat>::Entries entries;
    for (const auto &entry : original_.iterator()) {
        const auto found = updated_.find(entry.first->expr_id());
        const auto *updated = found == updated_.end() ? nullptr : &found->second.second;
        entries.emplace_back(entry.first, entry.second.update_count_stats(before, after, updated));
    }
    return AttributeMap<ColumnStat>(std::move(entries));
}
} // namespace cspark::catalyst
