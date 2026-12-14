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
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Closure,class... Args> auto make_closure(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return Closure::make(access,std::forward<Args>(args)...);}

using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
class Data final:public Table {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Data>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Data(PlanningOwnerAccess &access,GCArgs &&)noexcept:Table(access){}
    std::string name()const override{return "cat.Ns.MiXeD";}PlanSchema schema()const override{return {};}
    std::set<TableCapability> capabilities()const override{return {TableCapability::BATCH_READ};}
};
class Plugin:public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
protected:explicit Plugin(PlanningOwnerAccess &access)noexcept:CatalogPlugin(access){}
public:Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:Plugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}std::string name()const override{return "cat";}
};
class Catalog:public Plugin,public TableCatalog {
public:
    using TableCatalog::load_table;using TableCatalog::create_table;
    enum class Mode{Found,Null,Missing,Namespace,Database,Analysis,Unsupported,Failure};
protected:
    using BaseGCArgs=std::tuple<int,Mode,std::vector<std::string>,cppgc::Member<const Table>>;
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access){auto data=make_node<Data>();return {0,Mode::Found,std::vector<std::string>{},access.member(data)};}
    Catalog(PlanningOwnerAccess &access,BaseGCArgs &&base)noexcept:Plugin(access),fields_(std::move(base)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Catalog>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Catalog(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Catalog(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{Plugin::Trace(v);TableCatalog::Trace(v);fields_.Trace(v);}
    int loads()const{return fields_.get<0>();}void mode(Mode value)const{fields_.get<1>()=value;}
    const std::vector<std::string> &received()const{return fields_.get<2>();}
    TablePtr data()const{auto access=CurrentAccess::get();return access.local(fields_.get<3>());}
    std::vector<std::shared_ptr<const Identifier>> list_tables(const std::vector<std::string> &ns)const override{return {Identifier::of(ns,"MiXeD")};}
    TablePtr load_table(const Identifier &id)const override{
        ++fields_.get<0>();fields_.get<2>()=id.name_space();fields_.get<2>().push_back(id.name());
        switch(fields_.get<1>()){
        case Mode::Found:return data();case Mode::Null:return {};case Mode::Missing:throw NoSuchTableException(id);
        case Mode::Namespace:throw NoSuchNamespaceException(id.name_space());
        case Mode::Database:throw NoSuchDatabaseException("SCHEMA_NOT_FOUND","42704",{},Origin{},"missing");
        case Mode::Analysis:throw AnalysisException("TABLE_OR_VIEW_NOT_FOUND","42P01",{},Origin{},"ordinary error");
        case Mode::Unsupported:throw UnsupportedAnalysisPath("table binding");case Mode::Failure:throw std::runtime_error("backend failure");
        }throw std::logic_error("invalid mode");
    }
    TablePtr alter_table(const Identifier &,const std::vector<TableChange::Ptr> &) const override{throw UnsupportedAnalysisPath("fixture alter");}
    bool drop_table(const Identifier &)const override{throw UnsupportedAnalysisPath("fixture drop");}
    void rename_table(const Identifier &,const Identifier &)const override{throw UnsupportedAnalysisPath("fixture rename");}
private:mutable PlanningFields<int,Mode,std::vector<std::string>,cppgc::Member<const Table>> fields_;
};
class Dispatch final:public Catalog {
    struct GCArgs{BaseGCArgs base;std::tuple<std::vector<TableWritePrivilege>,std::string,int64_t,int,int,int> fields;};friend struct lemo::catalyst::NodeFactory<Dispatch>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{std::vector<TableWritePrivilege>{},std::string{},0,0,0,0}};}
public:
    Dispatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Catalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Catalog::Trace(v);fields_.Trace(v);}
    using Catalog::load_table;
    std::set<TableWritePrivilege> privileges()const{return {fields_.get<0>().begin(),fields_.get<0>().end()};}const std::string &version()const{return fields_.get<1>();}
    int64_t timestamp()const{return fields_.get<2>();}int writes()const{return fields_.get<3>();}int versions()const{return fields_.get<4>();}int timestamps()const{return fields_.get<5>();}
    TablePtr load_table(const Identifier &id,const std::set<TableWritePrivilege> &p)const override{fields_.get<0>().assign(p.begin(),p.end());++fields_.get<3>();return Catalog::load_table(id);}
    TablePtr load_table(const Identifier &id,const std::string &v)const override{fields_.get<1>()=v;++fields_.get<4>();return Catalog::load_table(id);}
    TablePtr load_table(const Identifier &id,int64_t ts)const override{fields_.get<2>()=ts;++fields_.get<5>();return Catalog::load_table(id);}
private:mutable PlanningFields<std::vector<TableWritePrivilege>,std::string,int64_t,int,int,int> fields_;
};
class SchemaCreate final:public Catalog {
    struct GCArgs{BaseGCArgs base;std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<SchemaCreate>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{0}};}
public:
    SchemaCreate(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Catalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Catalog::Trace(v);fields_.Trace(v);}
    using Catalog::create_table;int creates()const{return fields_.get<0>();}
    TablePtr create_table(const Identifier &, const PlanSchema &schema, const Partitions &, const Properties &properties) const override {
        check(properties.at("owner") == "Mixed", "schema delegation preserves properties");
        if (creates() == 0) {
            check(schema.fields.empty(), "empty columns delegate an empty schema");
        } else {
            check(schema.fields == std::vector<StructField>{{"a", duckdb::LogicalType::INTEGER, true, {}, {}}},
                "nonempty columns retain field name, type and nullability");
        }
        ++fields_.get<0>();
        return data();
    }
private:mutable PlanningFields<int> fields_;
};
template<class... Args>Column::Ptr make_column(Args &&...args){auto access=CurrentAccess::get();return Column::create(access,std::forward<Args>(args)...);}

}

static int run_contract(int scenario) {
    try {
        using namespace lemo::catalyst;
        lemo::execution::PlanningHeapHost host;host.invoke([scenario](PlanningOwnerAccess &){
        const auto id = Identifier::of({"Ns", "a.b"}, "MiXeD");
        auto catalog = make_node<Catalog>();
        auto dispatch = make_node<Dispatch>();
        PlanningBorrow<const TableCatalog> base = catalog;
        if (scenario == 0) {
        check(as_table_catalog(catalog) == base && base->capabilities().empty() && base->use_nullable_query_schema(), "source defaults");
        check(base->table_exists(*id) && catalog->received() == std::vector<std::string>({"Ns", "a.b", "MiXeD"}), "identifier preserved");
        check(base->load_table(*id, std::set<TableWritePrivilege>{TableWritePrivilege::DELETE}) == catalog->data(), "privileges default delegation");
        const auto before = catalog->loads();
        base->invalidate_table(*id);
        check(catalog->loads() == before, "invalidate does no lookup");
        rejects<NoSuchTableException>([&] { base->load_table(*id, std::string("v1")); }, "default version typed missing");
        rejects<NoSuchTableException>([&] { base->load_table(*id, int64_t(-1)); }, "default timestamp typed missing");
        check(catalog->loads() == before, "default historical load does not fall back to latest");
        const NoSuchTableException missing(*id);
        check(missing.condition == "TABLE_OR_VIEW_NOT_FOUND" && missing.sql_state == "42P01" &&
              missing.parameters.at("relationName") == "`Ns`.`a.b`.`MiXeD`", "typed missing error identity");
        for (auto mode : {Catalog::Mode::Null, Catalog::Mode::Missing}) {
            catalog->mode(mode);
            check(!base->table_exists(*id) && !CatalogV2Util::load_table(catalog, *id), "missing null filtering");
        }
        for (auto mode : {Catalog::Mode::Namespace, Catalog::Mode::Database}) {
            catalog->mode(mode);
            rejects<NoSuchDatabaseException>([&] { base->table_exists(*id); }, "exists must propagate namespace/database errors");
            check(!CatalogV2Util::load_table(catalog, *id), "utility catches database and derived namespace missing");
        }
        catalog->mode(Catalog::Mode::Analysis);
        rejects<AnalysisException>([&] { CatalogV2Util::load_table(catalog, *id); }, "same condition ordinary error must propagate");
        catalog->mode(Catalog::Mode::Unsupported);
        rejects<UnsupportedAnalysisPath>([&] { CatalogV2Util::load_table(catalog, *id); }, "unsupported must propagate");
        catalog->mode(Catalog::Mode::Failure);
        rejects<std::runtime_error>([&] { CatalogV2Util::load_table(catalog, *id); }, "backend failure must propagate");
        catalog->mode(Catalog::Mode::Found);
        } else if (scenario == 1) {
        check(CatalogV2Util::get_table(dispatch, *id) == dispatch->data() && dispatch->writes() == 0, "ordinary read dispatch");
        CatalogV2Util::get_table(dispatch, *id, {}, std::string(" INSERT, UPDATE,INSERT,DELETE,"));
        check(dispatch->privileges() == std::set<TableWritePrivilege>({TableWritePrivilege::INSERT,
            TableWritePrivilege::UPDATE, TableWritePrivilege::DELETE}), "trim deduplicate Java trailing split");
        CatalogV2Util::get_table(dispatch, *id, {}, std::string(",,"));
        check(dispatch->privileges().empty(), "all trailing empty split tokens removed");
        const auto writes = dispatch->writes();
        for (const auto &bad : {"", "insert", "INSERT,,DELETE", "INSERT, "})
            rejects<std::invalid_argument>([&] { CatalogV2Util::load_table(dispatch, *id, {}, std::string(bad)); }, "invalid privilege must reject");
        check(dispatch->writes() == writes, "bad privilege never reaches plugin");
        CatalogV2Util::get_table(dispatch, *id, TimeTravelSpec{AsOfVersion{"v.2"}});
        CatalogV2Util::get_table(dispatch, *id, TimeTravelSpec{AsOfTimestamp{-1234567}});
        check(dispatch->version() == "v.2" && dispatch->timestamp() == -1234567 && dispatch->versions() == 1 && dispatch->timestamps() == 1,
              "historical identity and microseconds preserved");
        const auto loads = dispatch->loads();
        rejects<std::invalid_argument>([&] { CatalogV2Util::load_table(dispatch, *id, TimeTravelSpec{AsOfVersion{"v"}}, std::string("")); }, "time travel plus even empty write option rejects");
        check(dispatch->loads() == loads, "historical writes rejected before plugin");
        check(!CatalogV2Util::load_table(catalog, *id, TimeTravelSpec{AsOfVersion{"absent"}}), "default historical missing utility result");
        auto plugin = make_node<Plugin>();
        rejects<AnalysisException>([&] { CatalogV2Util::load_table(plugin, *id); }, "missing table capability propagates");
        rejects<std::invalid_argument>([&] { as_table_catalog({}); }, "null plugin rejects");
        } else if (scenario == 2) {
        rejects<std::logic_error>([&] { base->create_table(*id, PlanSchema{}, {}, {}); }, "legacy create must be overridden");
        rejects<UnsupportedAnalysisPath>([&] { base->purge_table(*id); }, "unported structured purge error explicit");
        auto create=make_node<SchemaCreate>();
        check(create->create_table(*id, std::vector<Column::Ptr>{}, {}, {{"owner", "Mixed"}}) == create->data() && create->creates() == 1,
              "empty columns delegate legacy override");
        const auto column = make_column("a", AnnotatedType(duckdb::LogicalType::INTEGER), true, std::nullopt, std::string("{}"));
        check(create->create_table(*id, std::vector<Column::Ptr>{column}, {}, {{"owner", "Mixed"}}) ==
            create->data() && create->creates() == 2, "nonempty columns delegate the converted schema");
        rejects<std::invalid_argument>([&] { create->create_table(*id, std::vector<Column::Ptr>{Column::Ptr{}}, {}, {}); },
            "null column rejected before delegation");
        check(create->creates() == 2, "failed conversion must not mutate catalog");
        } else {
            throw std::invalid_argument("unknown table catalog scenario");
        }
        });
        host.close();
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystTableCatalog, CatalogCommandResolutionAndWrites) {
    const int status = run_contract(0);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystTableCatalog, ReadWriteAndHistoricalDispatch) {
    const int status = run_contract(1);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystTableCatalog, SchemaCreateAndUnsupportedOperations) {
    const int status = run_contract(2);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
