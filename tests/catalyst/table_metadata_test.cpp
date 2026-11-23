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
#include "cspark/catalyst/catalog/table.hpp"
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class SchemaTable : public Table {
public:
    std::string name() const override { return "catalog.ns.table"; }
    PlanSchema schema() const override { return fields; }
    std::set<TableCapability> capabilities() const override { return {TableCapability::BATCH_READ}; }
    PlanSchema fields;
};
class ColumnTable final : public SchemaTable {
public:
    std::vector<Column::Ptr> columns() const override { return {column}; }
    Column::Ptr column;
};
}
int main() {
    try {
        using namespace cspark::catalyst;
        auto basic = Column::create("MiXeD", AnnotatedType(duckdb::LogicalType::INTEGER));
        check(basic->name() == "MiXeD" && basic->nullable(), "basic defaults and spelling");
        check(!basic->comment() && !basic->metadata_in_json() && !basic->default_value() &&
              !basic->generation_expression() && !basic->identity_column_spec(), "absent fields");
        const auto native_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
        const auto facts = TypeAnnotations::collection(native_type, false);
        auto ordinary = Column::create("nested", AnnotatedType(native_type, facts), false,
                                       std::string(""), std::string("not parsed JSON"));
        check(ordinary->data_type() == AnnotatedType(native_type, facts) && !ordinary->nullable(),
              "native type and nested annotations preserved");
        check(ordinary->comment() == std::optional<std::string>("") &&
              ordinary->metadata_in_json() == std::optional<std::string>("not parsed JSON"),
              "opaque metadata and empty vs absent preserved");
        auto generated = Column::create("g", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                         std::nullopt, std::string("x + 1"), std::nullopt);
        check(generated->generation_expression() == std::optional<std::string>("x + 1") &&
              !generated->default_value() && !generated->identity_column_spec(), "generation slot");
        auto defaults = Column::create("d", AnnotatedType(duckdb::LogicalType::INTEGER), false,
            std::nullopt, std::shared_ptr<const ColumnDefaultValue>{}, std::nullopt);
        auto identity = Column::create("i", AnnotatedType(duckdb::LogicalType::BIGINT), false,
            std::nullopt, std::shared_ptr<const IdentityColumnSpec>{}, std::nullopt);
        check(!defaults->generation_expression() && !identity->default_value(), "overload separation");
        SchemaTable table;
        check(table.columns().empty() && table.partitioning().empty() && table.properties().empty(),
              "source empty defaults");
        check(table.capabilities() == std::set<TableCapability>{TableCapability::BATCH_READ},
              "capability declaration is explicit");
        table.fields.fields.push_back({"x", duckdb::LogicalType::INTEGER, false, {}, {}});
        bool rejected = false;
        try { table.columns(); } catch (const UnsupportedAnalysisPath &) { rejected = true; }
        check(rejected, "unported schema conversion must reject rather than discard metadata");
        ColumnTable direct;
        direct.column = ordinary;
        check(direct.columns().at(0) == ordinary, "source columns override is independent of schema conversion");
        auto snapshot = ordinary->metadata_in_json();
        *snapshot = "changed";
        check(ordinary->metadata_in_json() == std::optional<std::string>("not parsed JSON"), "owned metadata");
        std::cout << "table metadata contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
