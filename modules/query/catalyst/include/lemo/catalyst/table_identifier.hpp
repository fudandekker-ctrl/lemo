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
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>
namespace lemo::catalyst {
struct TableIdentifier {
    std::string table;
    std::optional<std::string> database, catalog;
    explicit TableIdentifier(std::string name, std::optional<std::string> db = {}, std::optional<std::string> cat = {})
        : table(std::move(name)), database(std::move(db)), catalog(std::move(cat)) {
        if (catalog && !database) throw std::invalid_argument("table catalog requires database");
    }
    const std::string &identifier() const { return table; }
    std::vector<std::string> name_parts() const {
        std::vector<std::string> result;
        if (catalog) result.push_back(*catalog);
        if (database) result.push_back(*database);
        result.push_back(table);
        return result;
    }
    std::string quoted_string() const {
        std::string result;
        for (const auto &part : name_parts()) {
            if (!result.empty()) result += '.';
            result += '`';
            for (char c : part) { result += c; if (c == '`') result += c; }
            result += '`';
        }
        return result;
    }
    std::string unquoted_string() const {
        if (catalog && database) return *catalog + '.' + *database + '.' + table;
        if (database) return *database + '.' + table;
        return table;
    }
    std::string to_string() const { return quoted_string(); }
    bool operator==(const TableIdentifier &o) const { return std::tie(table,database,catalog) == std::tie(o.table,o.database,o.catalog); }
};
} // namespace lemo::catalyst
