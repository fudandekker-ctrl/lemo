#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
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
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/supports_metadata_columns.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <type_traits>
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <cmath>
#include "lemo/catalyst/analysis/add_metadata_columns.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace {
using namespace lemo::catalyst;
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
    using Fields=PlanningFields<QualifiedNative<PlanSchema>,bool,unsigned,std::vector<std::optional<std::string>>,bool>;
    struct GCArgs{Data::GCArgs base;Fields fields;};friend struct NodeFactory<Hidden>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanSchema schema={},bool rename=false,
            std::vector<std::optional<std::string>> json={},bool null_column=false){
        return {Data::prepare(access),Fields(std::make_tuple(qualify_native(std::move(schema)),rename,unsigned(0),std::move(json),null_column))};
    }
public:
    Hidden(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Data(access,std::move(args.base)),metadata_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Data::Trace(v);SupportsMetadataColumns::Trace(v);metadata_.Trace(v);}
    std::vector<std::shared_ptr<const MetadataColumn>> metadata_columns() const override {
        ++metadata_.get<2>();if(metadata_.get<4>())return {std::shared_ptr<const MetadataColumn>{}};
        std::vector<std::shared_ptr<const MetadataColumn>> result;const auto &json=metadata_.get<3>();
        for(const auto &field:metadata_.get<0>().get().fields) {
            const auto comment=field.metadata.contains("comment")?std::optional<std::string>(field.metadata.get<std::string>("comment")):std::nullopt;
            result.push_back(std::make_shared<const MetadataColumn>(field.name,AnnotatedType(field.data_type,field.type_annotations),
                field.nullable,comment,result.size()<json.size()?json[result.size()]:std::nullopt));
        }
        return result;
    }
    bool can_rename_conflicting_metadata_columns()const override{return metadata_.get<1>();}
    unsigned metadata_reads()const{return metadata_.get<2>();}
private:mutable Fields metadata_;
};
class MissingDefaultLiteral final : public ColumnDefaultValue {
    struct GCArgs {ColumnDefaultValue::GCArgs base;};friend struct NodeFactory<MissingDefaultLiteral>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const connector::Literal> value) {
        return {ColumnDefaultValue::prepare(access,"provider SQL",std::move(value))};
    }
public:
    MissingDefaultLiteral(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ColumnDefaultValue(access,std::move(args.base)){}
    PlanningBorrow<const connector::Literal> get_value()const override{return {};}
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
void column_metadata_contracts() {
    auto access=CurrentAccess::get();
    const auto list=duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    const auto annotations=TypeAnnotations::collection(list,false);
    const auto json=R"({"comment":"json comment","nested":{"key":"value"},"array":[1,2],"null":null})";
    const auto with_comment=Column::create(access,"quoted.name",AnnotatedType(list,annotations),false,std::string("column comment"),std::string(json));
    const auto json_only=Column::create(access,"json_only",AnnotatedType(duckdb::LogicalType::BIGINT),true,std::nullopt,std::string(json));
    const auto schema=CatalogV2Util::v2_columns_to_struct_type({with_comment,json_only});
    check(schema.fields.size()==2 && schema.fields.at(0).name=="quoted.name" && schema.fields.at(0).data_type==list &&
        !schema.fields.at(0).nullable && same_type_annotations(schema.fields.at(0).type_annotations,annotations) &&
        schema.fields.at(0).metadata.get<std::string>("comment")=="column comment" &&
        schema.fields.at(1).metadata.get<std::string>("comment")=="json comment" && schema.fields.at(1).nullable,
        "ordinary Column JSON preserves ordered schema facts and explicit comment precedence");
    check(schema.fields.at(0).metadata.get<Metadata>("nested").get<std::string>("key")=="value" &&
        schema.fields.at(0).metadata.get<std::vector<int64_t>>("array")==std::vector<int64_t>({1,2}) &&
        std::holds_alternative<std::monostate>(schema.fields.at(0).metadata.entries().at("null").value),
        "ordinary Column JSON retains nested annotations, arrays and NULL");
    const auto table=make<Data>();table->add_column(with_comment);table->add_column(json_only);
    const auto relation=DataSourceV2Relation::create(access,table);
    const auto instance=cast<const DataSourceV2Relation>(relation->new_instance());
    check(relation->output().at(0)->metadata()==schema.fields.at(0).metadata &&
        instance->output().at(0)->metadata()==relation->output().at(0)->metadata() &&
        instance->output().at(0)->expr_id()!=relation->output().at(0)->expr_id(),
        "real V2 relation factory and newInstance preserve ordinary metadata while refreshing identities");
    struct Default {duckdb::Value value;const char *sql;};
    for(const auto &item:std::vector<Default>{{duckdb::Value::INTEGER(42),"42"},{duckdb::Value("O'Reilly"),"'O''Reilly'"},
            {duckdb::Value(duckdb::LogicalType::INTEGER),"NULL::INTEGER"},
            {duckdb::Value(duckdb::LogicalType::DATE),"NULL::DATE"},{duckdb::Value::DOUBLE(0.125),"0.125"}}) {
        const auto literal=make<connector::LiteralValue>(item.value,AnnotatedType(item.value.type()));
        const auto defaults=make<ColumnDefaultValue>("must_not_be_evaluated()",literal);
        const auto column=Column::create(access,"d",AnnotatedType(item.value.type()),false,std::string("explicit"),defaults,
            std::string(R"({"CURRENT_DEFAULT":"old current","EXISTS_DEFAULT":"old existence","comment":"old","custom":true})"));
        const auto converted=CatalogV2Util::v2_columns_to_struct_type({column}).fields.at(0);
        check(converted.metadata.get<std::string>("CURRENT_DEFAULT")=="must_not_be_evaluated()" &&
            converted.metadata.get<std::string>("EXISTS_DEFAULT")==item.sql && converted.metadata.get<bool>("custom") &&
            converted.metadata.get<std::string>("comment")=="explicit" && converted.data_type==item.value.type() && !converted.nullable,
            "provided defaults overwrite JSON keys without evaluating SQL or changing field type/nullability");
        const auto source=make<Data>();source->add_column(column);
        check(DataSourceV2Relation::create(access,source)->output().at(0)->metadata()==converted.metadata,
            "frozen default metadata reaches actual LP source attributes");
    }
    const auto missing=make<MissingDefaultLiteral>(make<connector::LiteralValue>(duckdb::Value::INTEGER(1),AnnotatedType(duckdb::LogicalType::INTEGER)));
    const auto malformed_default=Column::create(access,"bad default",AnnotatedType(duckdb::LogicalType::INTEGER),true,std::nullopt,missing,std::nullopt);
    rejects<std::invalid_argument>([&]{CatalogV2Util::v2_columns_to_struct_type({malformed_default});},"missing provider default literal must reject before dereference");
    const auto defaults_only_json=Column::create(access,"untouched",AnnotatedType(duckdb::LogicalType::BIGINT),true,std::nullopt,
        std::string(R"({"CURRENT_DEFAULT":"provided current","EXISTS_DEFAULT":"provided existence"})"));
    const auto untouched=CatalogV2Util::v2_columns_to_struct_type({defaults_only_json}).fields.at(0).metadata;
    check(untouched.get<std::string>("CURRENT_DEFAULT")=="provided current" && untouched.get<std::string>("EXISTS_DEFAULT")=="provided existence",
        "absent ColumnDefaultValue does not erase existing JSON defaults");
    const auto empty=Column::create(access,"empty",AnnotatedType(duckdb::LogicalType::INTEGER),true,std::nullopt,std::string("{}"));
    check(CatalogV2Util::v2_columns_to_struct_type({empty}).fields.at(0).metadata.empty(),"empty ordinary metadata is a supported empty map");
    for(const auto &bad:std::vector<std::string>{"not JSON","[]",R"({"array":[1,"x"]})"}) {
        const auto column=Column::create(access,"bad",AnnotatedType(duckdb::LogicalType::INTEGER),true,std::nullopt,bad);
        rejects<std::invalid_argument>([&]{CatalogV2Util::v2_columns_to_struct_type({with_comment,column});},"invalid ordinary metadata cannot publish a partial schema");
    }
}
void metadata_source_contracts() {
    using SQLConf=lemo::sql::internal::SQLConf;
    auto conf=SQLConf::create_native_safe();
    SQLConf::with_existing_conf(conf,[&] {
        auto access=CurrentAccess::get();
        const auto list=duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
        const auto annotations=TypeAnnotations::collection(list,false);
        PlanSchema schema;schema.fields={{"INDEX",list,false,MetadataBuilder().put("comment",std::string("doc")).build(),annotations},
            {"partition",duckdb::LogicalType::BIGINT,true}};
        const std::string json=R"({"__metadata_col":"spoof","comment":"old","__preserve_on_delete":false,"__preserve_on_update":false,"__preserve_on_reinsert":true,"n":18446744073709551617,"negative":-18446744073709551617,"empty":[],"longs":[1,9223372036854775808],"doubles":[-0.0,1.25],"bools":[true,false],"strings":["a","b"],"nested":{"key":"value"},"objects":[{"x":1}],"null":null,"nul":"a\u0000b","same":1,"same":2})";
        for(bool sensitive:{false,true})for(bool rename:{false,true}) {
            conf->set_conf_string("spark.sql.caseSensitive",sensitive?"true":"false");
            const auto table=make<Hidden>(schema,rename,std::vector<std::optional<std::string>>{json});
            table->add_column(Column::create(access,"index",AnnotatedType(duckdb::LogicalType::BIGINT)));
            table->add_column(Column::create(access,"_INDEX",AnnotatedType(duckdb::LogicalType::BIGINT)));
            const auto relation=DataSourceV2Relation::create(access,table);
            const auto metadata=relation->metadata_output();
            check(metadata.size()==size_t(sensitive || rename?2:1),"metadata conflict policy uses the active resolver");
            check(relation->metadata_output().at(0)->expr_id()==metadata.at(0)->expr_id() && table->metadata_reads()==1,
                "metadata output is a lazy stable ExprId sequence");
            const auto expanded=cast<const DataSourceV2Relation>(relation->with_metadata_columns());
            check(expanded && expanded->output().size()==2+metadata.size() && expanded->with_metadata_columns()==expanded,
                "adding metadata appends once and preserves already-exposed identity");
            for(size_t i=0;i<metadata.size();++i)check(expanded->metadata_output().at(i)->expr_id()==metadata.at(i)->expr_id(),
                "exposed metadata comes from actual output instead of regenerated attributes");
            const auto instance=cast<const DataSourceV2Relation>(expanded->new_instance());
            check(instance && instance->metadata_output().at(0)->expr_id()!=metadata.at(0)->expr_id() &&
                instance->metadata_output().at(0)->expr_id()==instance->output().at(2)->expr_id(),
                "new source occurrence retains metadata but allocates independent output identities");
            auto project=make<Project>(Project::ProjectList{metadata.back()},relation);
            check(!project->missing_input().empty(),"hidden field initially lies outside normal source output");
            const auto propagated=cast<const Project>(make<AddMetadataColumns>()->apply(project));
            check(propagated && propagated->missing_input().empty() && propagated->output().at(0)->expr_id()==metadata.back()->expr_id(),
                "real AddMetadataColumns admits the required field without changing its public ExprId");
            if(!sensitive && !rename)continue;
            const auto column=metadata.at(0);const auto facts=column->metadata();
            check(column->name()==(sensitive?"INDEX":"__INDEX") && facts.get<std::string>(metadata_col_attr_key)=="INDEX" &&
                facts.get<std::string>("comment")=="doc" && !column->nullable() && same_type_annotations(column->type_annotations(),annotations),
                "logical metadata name, comment, nullability and nested type facts survive conflict renaming");
            check(!MetadataAttribute::is_preserved_on_delete(*column) && !MetadataAttribute::is_preserved_on_update(*column) &&
                MetadataAttribute::is_preserved_on_reinsert(*column),"source JSON preserve flags survive read-side conversion");
            check(facts.get<int64_t>("n")==1 && facts.get<int64_t>("negative")==-1 && facts.get<int64_t>("same")==2 &&
                facts.get<std::vector<int64_t>>("empty").empty() && facts.get<std::vector<int64_t>>("longs").at(1)==INT64_MIN &&
                std::signbit(facts.get<std::vector<double>>("doubles").at(0)) && facts.get<std::vector<double>>("doubles").at(1)==1.25 &&
                facts.get<std::vector<bool>>("bools").at(0) && facts.get<std::vector<std::string>>("strings").at(1)=="b" &&
                facts.get<Metadata>("nested").get<std::string>("key")=="value" &&
                facts.get<std::vector<Metadata>>("objects").at(0).get<int64_t>("x")==1 &&
                std::holds_alternative<std::monostate>(facts.entries().at("null").value) && facts.get<std::string>("nul").size()==3,
                "metadata JSON retains source integer wrapping, homogeneous arrays, nested objects, NULL, duplicate keys and embedded NUL");
        }
        PlanSchema one;one.fields={{"m",duckdb::LogicalType::BIGINT}};
        for(const auto &json:std::vector<std::string>{"[]","{",R"({"x":[1,1.0]})",R"({"x":[null]})",R"({"x":[[]]})"}) {
            const auto table=make<Hidden>(one,false,std::vector<std::optional<std::string>>{json});
            const auto relation=DataSourceV2Relation::create(access,table);
            for(unsigned i=0;i<2;++i)rejects<std::invalid_argument>([&]{relation->metadata_output();},"bad JSON must not publish a partial metadata cache");
            check(table->metadata_reads()==2,"failed lazy metadata initialization remains retryable");
        }
        const auto null_flag=DataSourceV2Relation::create(access,make<Hidden>(one,false,
            std::vector<std::optional<std::string>>{R"({"__preserve_on_delete":null,"__preserve_on_update":null,"__preserve_on_reinsert":null})"}));
        const auto flags=null_flag->metadata_output().at(0);
        check(!MetadataAttribute::is_preserved_on_delete(*flags) && !MetadataAttribute::is_preserved_on_update(*flags) &&
            !MetadataAttribute::is_preserved_on_reinsert(*flags),"stored NULL flags follow source Boolean unboxing instead of absent-key defaults");
        const auto null=DataSourceV2Relation::create(access,make<Hidden>(one,false,std::vector<std::optional<std::string>>{},true));
        rejects<std::invalid_argument>([&]{null->metadata_output();},"null metadata descriptor must reject before dereference");
    });
}
void metadata_gc_contracts(lemo::execution::PlanningHeapHost &host) {
    std::optional<ExprId> identity;
    auto root=host.export_root([&](PlanningOwnerAccess &access) {
        PlanSchema schema;schema.fields={{"hidden",duckdb::LogicalType::BIGINT,false}};
        const auto relation=DataSourceV2Relation::create(access,make<Hidden>(schema));
        identity=relation->metadata_output().at(0)->expr_id();return relation;
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access) {
        const auto relation=access.borrow(root);const auto metadata=relation->metadata_output();
        check(metadata.size()==1 && metadata.at(0)->expr_id()==identity.value() && metadata.at(0)->name()=="hidden" &&
            !metadata.at(0)->nullable() && cast<const Hidden>(relation->table())->metadata_reads()==1,
            "GC retains the actual lazy metadata attribute and provider through the relation Root");
    });
}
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
void full_product_descriptions() {
    auto access = CurrentAccess::get();
    const auto source = make<Data>();
    LogicalPlan::Attributes output;
    for (int i = 0; i < 27; ++i) output.push_back(make<AttributeReference>("v2_output_" + std::to_string(i), duckdb::LogicalType::INTEGER));
    const auto catalog = make<Functions>();
    const auto id = Identifier::of({"a.b", ""}, "table.name");
    const auto node = make<DataSourceV2Relation>(source, output, catalog, id, CaseInsensitiveStringMap({{"MiXeD", "value"}}));
    check(node->as_code().find("v2_output_26") != std::string::npos && node->to_json().find("v2_output_26") != std::string::npos &&
        node->to_json().find("namespace") != std::string::npos && node->to_json().find("MiXeD") != std::string::npos &&
        node->clone()->as_code() == node->as_code() && node->simple_string(1).find("RelationV2[") == 0 && source->column_reads() == 0, "five complete native Product fields preserve output, identifier segments and original option keys without provider reads");
    const auto raw_char = make<Data>();
    raw_char->add_column(Column::create(access, "unqualified_char", AnnotatedType(duckdb::LogicalType(duckdb::LogicalTypeId::CHAR)), true));
    rejects<UnsupportedAnalysisPath>([&] { DataSourceV2Relation::create(access, raw_char); }, "unqualified source CHAR must refuse rather than inventing raw length metadata");
}

void relation_identity_contracts() {
    auto access=CurrentAccess::get();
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
    check(hidden->metadata_output().empty() && hidden->with_metadata_columns()==hidden,"empty metadata provider preserves relation identity");
    StatisticsOptions testing; testing.testing = true;
    rejects<CatalystInternalError>([&] { relation->compute_stats(testing); }, "source prepushdown test statistics guard");
    rejects<UnsupportedAnalysisPath>([&] { relation->compute_stats({}); }, "unported native scan statistics cannot masquerade as fallback");
    rejects<std::invalid_argument>([&] { DataSourceV2Relation::create(access,{}); }, "null table rejected");
    rejects<std::invalid_argument>([&] { CatalogV2Util::v2_columns_to_struct_type({Column::Ptr{}}); }, "null column rejected");
    auto unsupported = make<Data>();
    unsupported->add_column(Column::create(access,"json", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                                 std::nullopt, std::string("not JSON")));
    rejects<std::invalid_argument>([&] { DataSourceV2Relation::create(access,unsupported); }, "invalid metadata JSON must reject");
    const auto generated = Column::create(access,"g", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                                          std::nullopt, std::string("x + 1"), std::nullopt);
    check(CatalogV2Util::v2_columns_to_struct_type({generated}).fields.at(0).metadata.empty(),
          "source asSchema does not encode generation expression");
    bool original_option = false;
    for (const auto &field : relation->json_fields())
        if (field.first == "options") original_option = field.second.find("PaTh") != std::string::npos;
    check(original_option, "diagnostics preserve original options");
}

static void run_contract(int scenario) {
    const auto conf=lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost host;
    if(scenario==5) metadata_gc_contracts(host);
    else host.invoke([&](PlanningOwnerAccess &) {
        switch(scenario) {
        case 0: prepared_source_contracts();break;
        case 1: column_metadata_contracts();break;
        case 2: metadata_source_contracts();break;
        case 3: full_product_descriptions();break;
        case 4: relation_identity_contracts();break;
        default: throw std::invalid_argument("unknown V2 relation metadata scenario");
        }
    });
    host.close();
}

TEST(CatalystDataSourceV2Relation, PreparedSourcesWithMetadataAndSnapshots) {
    EXPECT_NO_THROW(run_contract(0));
}

TEST(CatalystDataSourceV2Relation, ColumnMetadataAndProvidedDefaults) {
    EXPECT_NO_THROW(run_contract(1));
}

TEST(CatalystDataSourceV2Relation, MetadataConflictAndJsonContracts) {
    EXPECT_NO_THROW(run_contract(2));
}

TEST(CatalystDataSourceV2Relation, FullProductDescriptions) {
    EXPECT_NO_THROW(run_contract(3));
}

TEST(CatalystDataSourceV2Relation, RelationIdentityAndStatisticsRefusals) {
    EXPECT_NO_THROW(run_contract(4));
}

TEST(CatalystDataSourceV2Relation, MetadataIdentitySurvivesCollection) {
    EXPECT_NO_THROW(run_contract(5));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
