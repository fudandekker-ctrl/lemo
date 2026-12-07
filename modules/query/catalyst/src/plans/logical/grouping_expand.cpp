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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <cstring>
#include <limits>
#include <unordered_map>
#include <unordered_set>
namespace lemo::catalyst {
namespace {
using IdSet = std::unordered_set<ExprId, ExprIdHash>;
struct IdSetHash {
    size_t operator()(const IdSet &ids) const { size_t hash = ids.size(); for (const auto &id : ids) hash += id.hash_code(); return hash; }
};
Expression::Ptr bitmask_literal(uint64_t mask, const duckdb::LogicalType &type) {
    auto access=CurrentAccess::get();
    if (type.id() == duckdb::LogicalTypeId::INTEGER) {
        uint32_t bits = static_cast<uint32_t>(mask); int32_t value; std::memcpy(&value, &bits, sizeof(value));
        return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(value));
    }
    int64_t value; std::memcpy(&value, &mask, sizeof(value));
    return NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(value));
}
}
PlanningBorrow<const Expand> Expand::from_grouping_sets(const std::vector<Attributes> &grouping_sets_attrs,
        const std::vector<PlanningBorrow<const Alias>> &group_by_aliases, const Attributes &group_by_attrs,
        const AttributePtr &gid, const Ptr &child) {
    auto access=CurrentAccess::get();
    if (!gid || !child) throw std::invalid_argument("null grouping Expand input");
    const auto type = gid->data_type();
    if (type.id() != duckdb::LogicalTypeId::INTEGER && type.id() != duckdb::LogicalTypeId::BIGINT)
        throw std::invalid_argument("grouping id must have native INTEGER or BIGINT type");
    std::unordered_map<Expression::Ptr, int64_t, ExpressionHash, StructuralExpressionEquals> attribute_indexes;
    for (size_t i = 0; i < group_by_attrs.size(); ++i) {
        if (!group_by_attrs[i]) throw std::invalid_argument("null grouping attribute");
        attribute_indexes.insert_or_assign(group_by_attrs[i], static_cast<int64_t>(i));
    }
    const size_t width = type.id() == duckdb::LogicalTypeId::INTEGER ? 32 : 64;
    std::unordered_set<IdSet, IdSetHash> seen;
    bool duplicates = false;
    for (const auto &set : grouping_sets_attrs) {
        IdSet ids;
        for (const auto &attribute : set) {
            if (!attribute) throw std::invalid_argument("null selected grouping attribute");
            ids.insert(attribute->expr_id());
        }
        if (!seen.insert(std::move(ids)).second) duplicates = true;
    }
    const auto input = child->output(); Projections projections;
    for (size_t i = 0; i < grouping_sets_attrs.size(); ++i) {
        const auto &set = grouping_sets_attrs[i]; Expressions projection(input.begin(), input.end());
        for (const auto &attribute : group_by_attrs) {
            if (std::any_of(set.begin(), set.end(), [&](const auto &selected) { return selected->fast_equals(*attribute); })) projection.push_back(attribute);
            else projection.push_back(NodeFactory<Literal>::make(access, duckdb::Value(attribute->data_type()),
                attribute->type_annotations()));
        }
        const auto count = attribute_indexes.size();
        if (count > width) throw std::logic_error("grouping attribute count exceeds grouping id width");
        uint64_t mask = count == 64 ? std::numeric_limits<uint64_t>::max() : (uint64_t(1) << count) - 1;
        for (const auto &attribute : set) {
            const int64_t index = attribute_indexes.at(attribute);
            // JVM Long shifts mask the distance by 63; use unsigned C++ shifts to avoid UB.
            const auto shift = static_cast<uint64_t>(static_cast<int64_t>(count) - 1 - index) & 63;
            mask &= ~(uint64_t(1) << shift);
        }
        projection.push_back(bitmask_literal(mask, type));
        if (duplicates) {
            if (i > static_cast<size_t>(std::numeric_limits<int32_t>::max())) throw std::length_error("grouping set position exceeds Spark Int range");
            projection.push_back(NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(static_cast<int32_t>(i))));
        }
        projections.push_back(std::move(projection));
    }
    Attributes output = input;
    for (const auto &attribute : group_by_attrs) {
        auto fresh = access.cast<const Attribute>(attribute->new_instance());
        if (!fresh) throw std::logic_error("grouping attribute new_instance must return Attribute");
        output.push_back(fresh);
    }
    output.push_back(gid);
    if (duplicates) output.push_back(NodeFactory<AttributeReference>::make(access, "_gen_grouping_pos", duckdb::LogicalType::INTEGER, false));
    Project::ProjectList projected(input.begin(), input.end());
    projected.insert(projected.end(), group_by_aliases.begin(), group_by_aliases.end());
    return NodeFactory<Expand>::make(access, projections, output, NodeFactory<Project>::make(access, projected, child));
}
} // namespace lemo::catalyst
