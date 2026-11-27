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
// Apache Spark 4.0.1 connector/catalog/index/SupportsIndex.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include <unordered_map>

namespace lemo::catalyst::index {
// Only the source return type is required by this interface; its descriptor
// definition is not used by DropIndexExec and remains a separate translation.
class TableIndex;
using IndexColumn = PlanningBorrow<const connector::NamedReference>;
struct IndexColumnHash {
    size_t operator()(const IndexColumn &column) const { return column ? column->hash_code() : 0; }
};
struct IndexColumnEqual {
    bool operator()(const IndexColumn &left, const IndexColumn &right) const {
        if (!left || !right) return bool(left) == bool(right);
        return left->equals(*right);
    }
};
class SupportsIndex : public cppgc::GarbageCollectedMixin {
public:
    using Columns = std::vector<IndexColumn>;
    using Properties = std::map<std::string, std::string>;
    // Borrowed inputs are valid for the owning callback. Implementations that
    // retain references must copy them into traced managed fields.
    using ColumnsProperties = std::unordered_map<IndexColumn, Properties, IndexColumnHash, IndexColumnEqual>;
    using Indexes = std::vector<PlanningBorrow<const TableIndex>>;
    inline static constexpr const char *PROP_TYPE = "type";
    void Trace(cppgc::Visitor *) const override {}
    virtual void create_index(const std::string &index_name, const Columns &, const ColumnsProperties &, const Properties &) const = 0;
    virtual void drop_index(const std::string &index_name) const = 0;
    virtual bool index_exists(const std::string &index_name) const = 0;
    virtual Indexes list_indexes() const = 0;
};
} // namespace lemo::catalyst::index
