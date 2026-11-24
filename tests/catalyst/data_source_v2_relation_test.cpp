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
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <type_traits>
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
bool same_identifier(const std::shared_ptr<const Identifier> &left,const std::shared_ptr<const Identifier> &right){
    return left && right && left->name()==right->name() && left->name_space()==right->name_space();
}
class Data : public Table {
    friend class Hidden;
    using Columns=std::vector<cppgc::Member<const Column>>;
    struct GCArgs{std::tuple<Columns,std::vector<TableCapability>,unsigned> fields;};
    friend struct NodeFactory<Data>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Columns{},std::vector<TableCapability>{TableCapability::BATCH_READ},0}};}
public:
    Data(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Table(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Table::Trace(v);fields_.Trace(v);}
    std::string name() const override { return "native table"; }
    PlanSchema schema() const override { throw std::runtime_error("must use columns override"); }
    std::vector<Column::Ptr> columns() const override {
        ++fields_.get<2>();auto access=CurrentAccess::get();return FieldRead<Columns>::read(access,fields_.get<0>());
    }
    std::set<TableCapability> capabilities() const override {const auto &caps=fields_.get<1>();return {caps.begin(),caps.end()};}
    unsigned column_reads()const{return fields_.get<2>();}
    void add_column(Column::Ptr column)const{auto access=CurrentAccess::get();fields_.get<0>().push_back(access.member(column));}
    void add_capability(TableCapability capability)const{fields_.get<1>().push_back(capability);}
private:mutable PlanningFields<Columns,std::vector<TableCapability>,unsigned> fields_;
};
class Hidden final : public Data, public SupportsMetadataColumns {
    struct GCArgs{Data::GCArgs base;};friend struct NodeFactory<Hidden>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {Data::prepare(access)};}
public:
    Hidden(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Data(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{Data::Trace(v);SupportsMetadataColumns::Trace(v);}
    std::vector<std::shared_ptr<const MetadataColumn>> metadata_columns() const override { return {}; }
};
class Functions final : public CatalogPlugin, public FunctionCatalog {
    struct GCArgs{std::tuple<> fields;};friend struct NodeFactory<Functions>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Functions(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);FunctionCatalog::Trace(v);fields_.Trace(v);}
    void initialize(std::string, CaseInsensitiveStringMap)const override {}
    std::string name() const override { return "cat.dot"; }
    std::vector<std::shared_ptr<const Identifier>> list_functions(const std::vector<std::string> &) const override { return {}; }
    PlanningBorrow<const UnboundFunction> load_function(const Identifier &) const override { throw std::logic_error("not called"); }
private:PlanningFields<> fields_;
};
// CaseInsensitiveStringMap contains a const original map, so its apparent
// move may copy/allocate. Only the owned native payload pointer moves during
// the private relation consuming constructor; public construction stays fallible.
static_assert(!std::is_nothrow_move_constructible_v<CaseInsensitiveStringMap>);
static_assert(std::is_nothrow_move_constructible_v<std::unique_ptr<const CaseInsensitiveStringMap>>);
void prepared_source_contracts() {
    auto access=CurrentAccess::get();
    auto table = make<Data>();
    table->add_column(Column::create(access,"schema_field", AnnotatedType(duckdb::LogicalType::BIGINT), false));
    auto attribute = make<AttributeReference>("public_field", duckdb::LogicalType::BIGINT, false,
        Metadata{}, ExprId(401), std::vector<std::string>{"caller"});
    auto catalog = make<Functions>();
    auto identifier = Identifier::of({"Ns"}, "owned");
    const std::string path(2048, 'p');
    Origin origin; origin.line = 61; origin.object_name = std::u16string(2048, u'R');
    PlanningBorrow<const DataSourceV2Relation> relation;
    {
        const CaseInsensitiveStringMap native_options({{"PaTh", path}, {"EnAbLeD", "TRUE"}});
        relation = CurrentOrigin::with_origin(origin, [&] {
            return make<DataSourceV2Relation>(table, LogicalPlan::Attributes{attribute},
                catalog, identifier, native_options);
        });
        check(&relation->options() != &native_options && relation->options().as_case_sensitive_map() == native_options.as_case_sensitive_map(),
            "public relation constructor owns the prepared native options independently of its caller");
    }
    check(table->column_reads() == 0 && relation->table() == table && relation->catalog() == catalog &&
        same_identifier(relation->identifier(),identifier) && relation->output().at(0) == attribute,
        "raw relation construction preserves actual host and AttributeReference identities without rereading schema");
    check(relation->origin().line == 61 && relation->origin().object_name == origin.object_name &&
        relation->options().get("PATH") == path && relation->options().get_boolean("enabled", false),
        "prepared source preserves copied Origin and case-insensitive option values after caller payload destruction");
    const TreeNodeTag<std::string> tag{"prepared-source"};
    relation->set_tag_value(tag, std::string("retained"));
    auto clone = cast<const DataSourceV2Relation>(relation->clone());
    check(clone && clone != relation && clone->table() == table && clone->catalog() == catalog &&
        same_identifier(clone->identifier(),identifier) && clone->output().at(0) == attribute &&
        clone->origin().object_name == origin.object_name && clone->get_tag_value(tag) == "retained" &&
        clone->options().as_case_sensitive_map() == relation->options().as_case_sensitive_map() &&
        &clone->options() != &relation->options() && clone->fast_equals(*relation) && clone->hash_code() == relation->hash_code(),
        "source clone keeps legacy output/host identity, Origin/tags and value-based options rather than native payload-pointer identity");
    auto different_case = make<DataSourceV2Relation>(table, LogicalPlan::Attributes{attribute}, catalog, identifier,
        CaseInsensitiveStringMap({{"path", path}, {"enabled", "TRUE"}}));
    check(different_case->fast_equals(*relation) && different_case->hash_code() == relation->hash_code() &&
        different_case->options().as_case_sensitive_map() != relation->options().as_case_sensitive_map(),
        "option equality/hash remain case-insensitive while diagnostics retain original key spelling");
    auto fresh = cast<const DataSourceV2Relation>(relation->new_instance());
    check(fresh && fresh->table() == table && fresh->catalog() == catalog && same_identifier(fresh->identifier(),identifier) &&
        fresh->output().at(0)->expr_id() != attribute->expr_id() && fresh->output().at(0)->qualifier() == attribute->qualifier() &&
        fresh->options().as_case_sensitive_map() == relation->options().as_case_sensitive_map(),
        "prepared newInstance refreshes only source Attribute identity and keeps options/qualification");
    auto canonical = relation->canonicalized();
    check(canonical != relation && canonical == relation->canonicalized() && canonical->is_canonicalized_plan() &&
        !relation->is_canonicalized_plan(), "prepared source retains stable independent canonical publication");
    auto created = DataSourceV2Relation::create(access,table, catalog, identifier, CaseInsensitiveStringMap({{"MiXeD", "option"}}));
    check(table->column_reads() == 1 && created->output().size() == 1 && created->output().at(0)->name() == "schema_field" &&
        created->output().at(0)->data_type() == duckdb::LogicalType::BIGINT && !created->output().at(0)->nullable() &&
        created->table() == table && created->options().as_case_sensitive_map().count("MiXeD") == 1,
        "real create consumer still uses actual Table columns and original option keys");
    const auto reject_output = [&](PlanningBorrow<const Table> input, LogicalPlan::Attributes output, const char *expected) {
        bool rejected = false;
        try { make<DataSourceV2Relation>(std::move(input), std::move(output), catalog, identifier, CaseInsensitiveStringMap{}); }
        catch (const std::invalid_argument &error) { rejected = std::string(error.what()) == expected; }
        check(rejected, "prepared source must retain exact null-table/output validation boundary");
    };
    reject_output({}, {AttributePtr{}}, "null DataSourceV2Relation Table");
    reject_output(table, {AttributePtr{}}, "DataSourceV2Relation output requires AttributeReference");
    reject_output(table, {UnresolvedAttribute::quoted("not_bound")}, "DataSourceV2Relation output requires AttributeReference");
    check(relation->metadata_output().empty() && relation->with_metadata_columns() == relation,
        "prepared source does not add a metadata producer or change default identity");
}
}
int main() {
    try {
        cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &access){
        prepared_source_contracts();
        auto table = make<Data>();
        const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
        const auto annotation = TypeAnnotations::collection(type, false);
        table->add_column(Column::create(access,"MiXeD", AnnotatedType(type, annotation), false,
                                               std::string("comment"), std::nullopt));
        auto catalog = make<Functions>();
        const auto id = Identifier::of({"Ns", "a.b"}, "tick`name");
        const auto relation = DataSourceV2Relation::create(access,table, catalog, id,
            CaseInsensitiveStringMap({{"PaTh", "native://opaque"}}));
        check(relation->resolved() && relation->children().empty() && !relation->is_streaming(), "resolved batch leaf");
        const auto attribute = relation->output().at(0);
        check(attribute->name() == "MiXeD" && !attribute->nullable() && attribute->data_type() == type &&
              same_type_annotations(attribute->type_annotations(), annotation), "column native type annotations preserved");
        check(attribute->metadata().get<std::string>("comment") == "comment", "column comment metadata conversion");
        check(relation->name() == "`cat.dot`.Ns.`a.b`.`tick``name`", "source quoteIfNeeded qualified name");
        check(relation->fun_catalog() == catalog && relation->table() == table && same_identifier(relation->identifier(),id),
              "table and catalog ownership");
        check(relation->options().get("path") == std::optional<std::string>("native://opaque"), "options retained");
        check(!relation->skip_schema_resolution(), "normal write schema validation");
        table->add_capability(TableCapability::ACCEPT_ANY_SCHEMA);
        check(relation->skip_schema_resolution(), "explicit capability controls schema resolution");
        const auto clone = cast<const DataSourceV2Relation>(relation->clone());
        check(clone && relation->fast_equals(*clone) && relation->hash_code() == clone->hash_code(), "clone value equality and hash");
        const auto fresh = cast<const DataSourceV2Relation>(relation->new_instance());
        check(fresh && !(fresh->output().at(0)->expr_id() == attribute->expr_id()) && fresh->table() == table &&
              fresh->catalog() == catalog && same_identifier(fresh->identifier(),id) && fresh->options().entries() == relation->options().entries(),
              "newInstance refreshes attribute identity only");
        check(fresh->output().at(0)->metadata() == attribute->metadata() &&
              same_type_annotations(fresh->output().at(0)->type_annotations(), annotation), "fresh attributes retain annotations");
        auto renamed = cast<const DataSourceV2Relation>(relation->map_expressions([](const Expression::Ptr &e) {
            return cast<const Attribute>(e)->with_name("renamed");
        }));
        check(renamed->output().at(0)->name() == "renamed" && renamed->table() == table, "expression traversal keeps payload");
        rejects<std::invalid_argument>([&] { relation->map_expressions([](const Expression::Ptr &) -> Expression::Ptr {
            return make<Literal>(duckdb::Value::INTEGER(1));
        }); }, "output rewrite must remain AttributeReference");
        check(relation->metadata_output().empty() && relation->with_metadata_columns() == relation, "no metadata capability default identity");
        auto unqualified = DataSourceV2Relation::create(access,table);
        check(unqualified->name() == "native table" && !unqualified->fun_catalog(), "no catalog falls back to table name");
        auto hidden = DataSourceV2Relation::create(access,make<Hidden>());
        rejects<UnsupportedAnalysisPath>([&] { hidden->metadata_output(); }, "unported metadata column conversion must reject");
        StatisticsOptions testing; testing.testing = true;
        rejects<CatalystInternalError>([&] { relation->compute_stats(testing); }, "source prepushdown test statistics guard");
        rejects<UnsupportedAnalysisPath>([&] { relation->compute_stats({}); }, "unported native scan statistics cannot masquerade as fallback");
        rejects<std::invalid_argument>([&] { DataSourceV2Relation::create(access,{}); }, "null table rejected");
        rejects<std::invalid_argument>([&] { CatalogV2Util::v2_columns_to_struct_type({Column::Ptr{}}); }, "null column rejected");
        auto unsupported = make<Data>();
        unsupported->add_column(Column::create(access,"json", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                                     std::nullopt, std::string("{}")));
        rejects<UnsupportedAnalysisPath>([&] { DataSourceV2Relation::create(access,unsupported); }, "metadata JSON not silently dropped");
        const auto generated = Column::create(access,"g", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                              std::nullopt, std::string("x + 1"), std::nullopt);
        check(CatalogV2Util::v2_columns_to_struct_type({generated}).fields.at(0).metadata.empty(),
              "source asSchema does not encode generation expression");
        bool original_option = false;
        for (const auto &field : relation->json_fields())
            if (field.first == "options") original_option = field.second.find("PaTh") != std::string::npos;
        check(original_option, "diagnostics preserve original options");
        });std::cout << "DataSourceV2Relation contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
