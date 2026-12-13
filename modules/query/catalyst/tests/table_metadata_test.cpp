#include "gtest_runner.hpp"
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
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
class SchemaTable : public Table {
protected:
    struct BaseGCArgs {std::tuple<QualifiedNative<PlanSchema>> fields;};
    static BaseGCArgs prepare_base(PlanningOwnerAccess &,PlanSchema fields={}) {return {{qualify_native(std::move(fields))}};}
    SchemaTable(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept : Table(access),fields_(std::move(args.fields)) {}
private:
    struct GCArgs {BaseGCArgs base;};friend struct NodeFactory<SchemaTable>;
    static GCArgs prepare(PlanningOwnerAccess &access) {return {prepare_base(access)};}
public:
    SchemaTable(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SchemaTable(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *v) const override {Table::Trace(v);fields_.Trace(v);}
    std::string name() const override {return "catalog.ns.table";}
    PlanSchema schema() const override {return fields_.get<0>().get();}
    void set_schema(PlanSchema fields) const {fields_.get<0>()=qualify_native(std::move(fields));}
    std::set<TableCapability> capabilities() const override {return {TableCapability::BATCH_READ};}
private:mutable PlanningFields<QualifiedNative<PlanSchema>> fields_;
};
class ColumnTable final : public SchemaTable {
    struct GCArgs {BaseGCArgs base;std::tuple<cppgc::Member<const Column>> fields;};friend struct NodeFactory<ColumnTable>;
    static GCArgs prepare(PlanningOwnerAccess &access,Column::Ptr column) {return {prepare_base(access),{access.member(column)}};}
public:
    ColumnTable(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SchemaTable(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {SchemaTable::Trace(v);fields_.Trace(v);}
    std::vector<Column::Ptr> columns() const override {auto access=CurrentAccess::get();return {access.local(fields_.get<0>())};}
private:PlanningFields<cppgc::Member<const Column>> fields_;
};
}

static int run_contract(int scenario) {
    try {lemo::execution::PlanningHeapHost heap;heap.invoke([scenario](PlanningOwnerAccess &access){
        using namespace lemo::catalyst;
        const auto native_type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
        const auto facts = TypeAnnotations::collection(native_type, false);
        auto ordinary = Column::create(access,"nested", AnnotatedType(native_type, facts), false,
                                       std::string(""), std::string("not parsed JSON"));
        if (scenario == 0) {
        auto basic = Column::create(access,"MiXeD", AnnotatedType(duckdb::LogicalType::INTEGER));
        check(basic->name() == "MiXeD" && basic->nullable(), "basic defaults and spelling");
        check(!basic->comment() && !basic->metadata_in_json() && !basic->default_value() &&
              !basic->generation_expression() && !basic->identity_column_spec(), "absent fields");
        check(ordinary->data_type() == AnnotatedType(native_type, facts) && !ordinary->nullable(),
              "native type and nested annotations preserved");
        check(ordinary->comment() == std::optional<std::string>("") &&
              ordinary->metadata_in_json() == std::optional<std::string>("not parsed JSON"),
              "opaque metadata and empty vs absent preserved");
        auto generated = Column::create(access,"g", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                         std::nullopt, std::string("x + 1"), std::nullopt);
        check(generated->generation_expression() == std::optional<std::string>("x + 1") &&
              !generated->default_value() && !generated->identity_column_spec(), "generation slot");
        auto defaults = Column::create(access,"d", AnnotatedType(duckdb::LogicalType::INTEGER), false,
            std::nullopt, ColumnDefaultValue::Ptr{}, std::nullopt);
        auto identity = Column::create(access,"i", AnnotatedType(duckdb::LogicalType::BIGINT), false,
            std::nullopt, std::shared_ptr<const IdentityColumnSpec>{}, std::nullopt);
        check(!defaults->generation_expression() && !identity->default_value(), "overload separation");
        auto snapshot = ordinary->metadata_in_json();
        snapshot.value() = "changed";
        check(ordinary->metadata_in_json() == std::optional<std::string>("not parsed JSON"), "owned metadata");
        } else if (scenario == 1) {
        auto table=make<SchemaTable>();
        check(table->columns().empty() && table->partitioning().empty() && table->properties().empty(),
              "source empty defaults");
        check(table->capabilities() == std::set<TableCapability>{TableCapability::BATCH_READ},
              "capability declaration is explicit");
        auto fields=table->schema();fields.fields.push_back({"x",duckdb::LogicalType::INTEGER,false,{},{}});table->set_schema(std::move(fields));
        bool rejected = false;
        try { table->columns(); } catch (const UnsupportedAnalysisPath &) { rejected = true; }
        check(rejected, "unported schema conversion must reject rather than discard metadata");
        auto direct=make<ColumnTable>(ordinary);
        check(direct->columns().at(0) == ordinary, "source columns override is independent of schema conversion");
        } else {
            throw std::invalid_argument("unknown table metadata scenario");
        }
        });heap.close();return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystTableMetadata, SchemaAndMetadataRoundTrip) {
    const int status = run_contract(0);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystTableMetadata, TableDefaultsAndSchemaConversionRefusal) {
    const int status = run_contract(1);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
