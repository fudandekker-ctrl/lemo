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
#include "cspark/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "cspark/catalyst/catalog/catalog_v2_util.hpp"
#include "cspark/catalyst/catalog/supports_metadata_columns.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
class Data : public virtual Table {
public:
    std::string name() const override { return "native table"; }
    PlanSchema schema() const override { throw std::runtime_error("must use columns override"); }
    std::vector<Column::Ptr> columns() const override { return fields; }
    std::set<TableCapability> capabilities() const override { return caps; }
    std::vector<Column::Ptr> fields;
    std::set<TableCapability> caps{TableCapability::BATCH_READ};
};
class Hidden final : public Data, public SupportsMetadataColumns {
public:
    std::vector<std::shared_ptr<const MetadataColumn>> metadata_columns() const override { return {}; }
};
class Functions final : public FunctionCatalog {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "cat.dot"; }
    std::vector<std::shared_ptr<const Identifier>> list_functions(const std::vector<std::string> &) const override { return {}; }
    std::shared_ptr<const UnboundFunction> load_function(const Identifier &) const override { throw std::logic_error("not called"); }
};
}
int main() {
    try {
        using namespace cspark::catalyst;
        auto table = std::make_shared<Data>();
        const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
        const auto annotation = TypeAnnotations::collection(type, false);
        table->fields.push_back(Column::create("MiXeD", AnnotatedType(type, annotation), false,
                                               std::string("comment"), std::nullopt));
        auto catalog = std::make_shared<Functions>();
        const auto id = Identifier::of({"Ns", "a.b"}, "tick`name");
        const auto relation = DataSourceV2Relation::create(table, catalog, id,
            CaseInsensitiveStringMap({{"PaTh", "native://opaque"}}));
        check(relation->resolved() && relation->children().empty() && !relation->is_streaming(), "resolved batch leaf");
        const auto attribute = relation->output().at(0);
        check(attribute->name() == "MiXeD" && !attribute->nullable() && attribute->data_type() == type &&
              same_type_annotations(attribute->type_annotations(), annotation), "column native type annotations preserved");
        check(attribute->metadata().get<std::string>("comment") == "comment", "column comment metadata conversion");
        check(relation->name() == "`cat.dot`.Ns.`a.b`.`tick``name`", "source quoteIfNeeded qualified name");
        check(relation->fun_catalog() == catalog && relation->table() == table && relation->identifier() == id,
              "table and catalog ownership");
        check(relation->options().get("path") == std::optional<std::string>("native://opaque"), "options retained");
        check(!relation->skip_schema_resolution(), "normal write schema validation");
        table->caps.insert(TableCapability::ACCEPT_ANY_SCHEMA);
        check(relation->skip_schema_resolution(), "explicit capability controls schema resolution");
        const auto clone = std::dynamic_pointer_cast<const DataSourceV2Relation>(relation->clone());
        check(clone && relation->fast_equals(*clone) && relation->hash_code() == clone->hash_code(), "clone value equality and hash");
        const auto fresh = std::dynamic_pointer_cast<const DataSourceV2Relation>(relation->new_instance());
        check(fresh && !(fresh->output().at(0)->expr_id() == attribute->expr_id()) && fresh->table() == table &&
              fresh->catalog() == catalog && fresh->identifier() == id && fresh->options().entries() == relation->options().entries(),
              "newInstance refreshes attribute identity only");
        check(fresh->output().at(0)->metadata() == attribute->metadata() &&
              same_type_annotations(fresh->output().at(0)->type_annotations(), annotation), "fresh attributes retain annotations");
        auto renamed = std::dynamic_pointer_cast<const DataSourceV2Relation>(relation->map_expressions([](const Expression::Ptr &e) {
            return std::dynamic_pointer_cast<const Attribute>(e)->with_name("renamed");
        }));
        check(renamed->output().at(0)->name() == "renamed" && renamed->table() == table, "expression traversal keeps payload");
        rejects<std::invalid_argument>([&] { relation->map_expressions([](const Expression::Ptr &) -> Expression::Ptr {
            return std::make_shared<Literal>(duckdb::Value::INTEGER(1));
        }); }, "output rewrite must remain AttributeReference");
        check(relation->metadata_output().empty() && relation->with_metadata_columns() == relation, "no metadata capability default identity");
        auto unqualified = DataSourceV2Relation::create(table);
        check(unqualified->name() == "native table" && !unqualified->fun_catalog(), "no catalog falls back to table name");
        auto hidden = DataSourceV2Relation::create(std::make_shared<Hidden>());
        rejects<UnsupportedAnalysisPath>([&] { hidden->metadata_output(); }, "unported metadata column conversion must reject");
        StatisticsOptions testing; testing.testing = true;
        rejects<CatalystInternalError>([&] { relation->compute_stats(testing); }, "source prepushdown test statistics guard");
        rejects<UnsupportedAnalysisPath>([&] { relation->compute_stats({}); }, "unported native scan statistics cannot masquerade as fallback");
        rejects<std::invalid_argument>([&] { DataSourceV2Relation::create({}); }, "null table rejected");
        rejects<std::invalid_argument>([&] { CatalogV2Util::v2_columns_to_struct_type({nullptr}); }, "null column rejected");
        auto unsupported = std::make_shared<Data>();
        unsupported->fields.push_back(Column::create("json", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                                     std::nullopt, std::string("{}")));
        rejects<UnsupportedAnalysisPath>([&] { DataSourceV2Relation::create(unsupported); }, "metadata JSON not silently dropped");
        const auto generated = Column::create("g", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                              std::nullopt, std::string("x + 1"), std::nullopt);
        check(CatalogV2Util::v2_columns_to_struct_type({generated}).fields.at(0).metadata.empty(),
              "source asSchema does not encode generation expression");
        bool original_option = false;
        for (const auto &field : relation->json_fields())
            if (field.first == "options") original_option = field.second.find("PaTh") != std::string::npos;
        check(original_option, "diagnostics preserve original options");
        std::cout << "DataSourceV2Relation contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
