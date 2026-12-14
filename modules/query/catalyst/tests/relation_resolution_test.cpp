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
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/catalog/table_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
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
class Session final:public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<size_t,std::vector<std::string>,bool,bool> fields;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{0,std::vector<std::string>{},false,false}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return "default";}void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
    std::optional<PlanningBorrow<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(const std::vector<std::string> &parts)const override{
        ++fields_.get<0>();fields_.get<1>()=parts;if(fields_.get<2>())throw std::domain_error("temp catalog failure");
        if(fields_.get<3>())return std::optional<PlanningBorrow<const TemporaryViewRelation>>(std::in_place);return {};
    }
    size_t temp_reads()const{return fields_.get<0>();}void fail_temp(bool value)const{fields_.get<2>()=value;}void present_temp(bool value)const{fields_.get<3>()=value;}
private:mutable PlanningFields<size_t,std::vector<std::string>,bool,bool> fields_;
};
template<class... Args>Column::Ptr make_column(Args &&...args){auto access=CurrentAccess::get();return Column::create(access,std::forward<Args>(args)...);}
class Data final:public Table {
    using StoredColumns=std::vector<cppgc::Member<const Column>>;
    struct GCArgs{std::tuple<StoredColumns> fields;};friend struct lemo::catalyst::NodeFactory<Data>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {{FieldCodec<std::vector<Column::Ptr>>::store(access,std::vector<Column::Ptr>{make_column("id",AnnotatedType(duckdb::LogicalType::INTEGER),false)})}};}
public:
    Data(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Table(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Table::Trace(v);fields_.Trace(v);}
    std::string name()const override{return "native data";}PlanSchema schema()const override{throw std::logic_error("use columns");}
    std::vector<Column::Ptr> columns()const override{auto access=CurrentAccess::get();return FieldRead<StoredColumns>::read(access,fields_.get<0>());}
    void columns(std::vector<Column::Ptr> value)const{auto access=CurrentAccess::get();fields_.get<0>()=FieldCodec<std::vector<Column::Ptr>>::store(access,std::move(value));}
    std::set<TableCapability> capabilities()const override{return {TableCapability::BATCH_READ};}
private:mutable PlanningFields<StoredColumns> fields_;
};
class Tables final:public CatalogPlugin,public TableCatalog {
    using Fields=PlanningFields<std::string,cppgc::Member<const Data>,int,int,std::vector<std::string>,std::vector<std::string>,std::vector<int64_t>,std::vector<TableWritePrivilege>,bool,bool>;
    struct GCArgs{std::tuple<std::string,cppgc::Member<const Data>,int,int,std::vector<std::string>,std::vector<std::string>,std::vector<int64_t>,std::vector<TableWritePrivilege>,bool,bool> fields;};friend struct lemo::catalyst::NodeFactory<Tables>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto data=make_node<Data>();return {{std::string{},access.member(data),0,0,std::vector<std::string>{},std::vector<std::string>{},std::vector<int64_t>{},std::vector<TableWritePrivilege>{},false,false}};}
public:
    Tables(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);TableCatalog::Trace(v);fields_.Trace(v);}
    void initialize(std::string name,CaseInsensitiveStringMap)const override{fields_.get<0>()=std::move(name);}std::string name()const override{return fields_.get<0>();}
    std::vector<std::shared_ptr<const Identifier>> list_tables(const std::vector<std::string> &)const override{return {};}
    TablePtr load_table(const Identifier &id)const override{++fields_.get<2>();fields_.get<4>()=id.name_space();fields_.get<4>().push_back(id.name());if(fields_.get<9>())throw std::domain_error("table load failure");if(fields_.get<8>())throw NoSuchTableException(id);return data();}
    TablePtr load_table(const Identifier &id,const std::set<TableWritePrivilege> &p)const override{++fields_.get<3>();fields_.get<7>().assign(p.begin(),p.end());return load_table(id);}
    TablePtr load_table(const Identifier &id,const std::string &v)const override{fields_.get<5>().push_back(v);return load_table(id);}
    TablePtr load_table(const Identifier &id,int64_t t)const override{fields_.get<6>().push_back(t);return load_table(id);}
    TablePtr alter_table(const Identifier &,const std::vector<TableChange::Ptr> &) const override{throw std::logic_error("unused");}
    bool drop_table(const Identifier &)const override{throw std::logic_error("unused");}void rename_table(const Identifier &,const Identifier &)const override{throw std::logic_error("unused");}
    PlanningBorrow<const Data> data()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    int loads()const{return fields_.get<2>();}int writes()const{return fields_.get<3>();}
    const std::vector<std::string> &names()const{return fields_.get<4>();}const std::vector<std::string> &versions()const{return fields_.get<5>();}
    const std::vector<int64_t> &timestamps()const{return fields_.get<6>();}std::set<TableWritePrivilege> privileges()const{return {fields_.get<7>().begin(),fields_.get<7>().end()};}
    void missing(bool value)const{fields_.get<8>()=value;}void fail(bool value)const{fields_.get<9>()=value;}
private:mutable Fields fields_;
};
RelationResolution::NameComparator exact_names(){return make_closure<RelationResolution::NameComparator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
struct Fixture {
    PlanningBorrow<const Session> session = make_node<Session>();
    PlanningBorrow<const Tables> tables = make_node<Tables>();
    PlanningBorrow<const CatalogManager> manager;
    Fixture() {
        auto settings = make_node<CatalogManagerSettings>();
        settings->register_catalog("prod",CatalogRegistration{make_closure<CatalogFactory>(std::tuple{tables},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Tables>> &captures)->PlanningBorrow<const CatalogPlugin>{return std::get<0>(captures);}),CaseInsensitiveStringMap{}});
        auto builtin = make_node<Tables>(); builtin->initialize("spark_catalog", CaseInsensitiveStringMap{});
        manager = make_node<CatalogManager>(builtin, session, settings);
    }
    PlanningBorrow<const RelationResolution> resolution(RelationResolutionSettings settings = {}) {
        return make_node<RelationResolution>(manager,exact_names(),LookupCatalogSettings{},std::move(settings));
    }
};
auto unresolved(std::string name = "MiXeD", CaseInsensitiveStringMap options = CaseInsensitiveStringMap{}, bool stream = false) {
    return make_node<UnresolvedRelation>(std::vector<std::string>{"prod", "Ns", std::move(name)}, std::move(options), stream);
}
auto leaf(const LogicalPlan::Ptr &p) {
    const auto alias = CurrentAccess::get().cast<const SubqueryAlias>(p);
    check(bool(alias), "loaded relation must be source SubqueryAlias");
    const auto result = CurrentAccess::get().cast<const DataSourceV2Relation>(alias->child());
    check(bool(result), "real DataSourceV2Relation child");
    return result;
}
}

static int run_contract() {
    try {
        using namespace lemo::catalyst;
        lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){
        AnalysisContext::with_new_analysis_context([&] {
            Fixture f; auto resolution = f.resolution();
            auto input = unresolved("MiXeD", CaseInsensitiveStringMap({{"PaTh", "one"}}));
            input->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
            const auto loaded = resolution->resolve_relation(input).value();
            const auto first = leaf(loaded);
            check(f.session->temp_reads() == 1 && f.tables->loads() == 1 && f.tables->names() == std::vector<std::string>({"Ns", "MiXeD"}),
                  "temp before exact catalog table load");
            check(loaded->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(0), "zero Connect plan ID retained");
            const auto cache = AnalysisContext::get()->values().relation_cache;
            check(cache->size() == 1, "success cached once");
            const AnalysisRelationCache::Key cache_key{{"prod","Ns","MiXeD"},std::nullopt};
            const auto cached = cache->at(cache_key);
            check(!cached->get_tag_value(LogicalPlan::plan_id_tag), "Connect tag never contaminates cached root");
            const TreeNodeTag<int> marker{"relation_resolution_test_marker"};
            leaf(cached)->set_tag_value(marker, 17);
            auto second_input = unresolved("MiXeD", CaseInsensitiveStringMap({{"path", "two"}}));
            second_input->set_tag_value(LogicalPlan::plan_id_tag, int64_t(9));
            const auto second = resolution->resolve_relation(second_input).value();
            check(f.tables->loads() == 1 && second->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(9), "cache hit avoids table load and isolates Connect tag");
            check(!(first->output().at(0)->expr_id() == leaf(second)->output().at(0)->expr_id()) &&
                  leaf(second)->get_tag_value(marker) == std::optional<int>(17), "cache hit newInstance refreshes IDs and copies tags");
            check(leaf(second)->options().get("path") == std::optional<std::string>("one"), "source cache key excludes operation options");
            check(cache->size()==1 && cache->lookup(cache_key).value()==cached, "full catalog cache identity");
            check(loaded->output().at(0)->qualifier() == std::vector<std::string>({"prod", "Ns", "MiXeD"}), "source qualifier applied");
            auto write = unresolved("written")->require_write_privileges({TableWritePrivilege::INSERT, TableWritePrivilege::UPDATE});
            auto write_plan = resolution->resolve_relation(write).value();
            check(f.tables->writes() == 1 && f.tables->privileges() == std::set<TableWritePrivilege>({TableWritePrivilege::INSERT, TableWritePrivilege::UPDATE}), "source shared write privilege enum and dispatch");
            check(!leaf(write_plan)->options().contains_key(UnresolvedRelation::required_write_privileges) &&
                  write->options().contains_key(UnresolvedRelation::required_write_privileges), "strip write privilege only from relation options");
            const auto version_input = unresolved("history", CaseInsensitiveStringMap({{"VERSIONASOF", "v1"}}));
            resolution->resolve_relation(version_input);
            resolution->resolve_relation(unresolved("history"), TimeTravelSpec{AsOfVersion{"v2"}});
            resolution->resolve_relation(unresolved("history"), TimeTravelSpec{AsOfTimestamp{-42}});
            check(f.tables->versions() == std::vector<std::string>({"v1", "v2"}) && f.tables->timestamps() == std::vector<int64_t>({-42}), "history spec chooses distinct cache keys and overloads");
            const auto before = cache->size();
            f.tables->missing(true);
            check(!resolution->resolve_relation(unresolved("missing")) && !resolution->resolve_relation(unresolved("missing")), "missing relation remains missing");
            check(cache->size() == before, "no negative cache");
            f.tables->missing(false);
            check(bool(resolution->resolve_relation(unresolved("missing"))), "missing may later load");
            f.tables->fail(true);
            rejects<std::domain_error>([&] { resolution->resolve_relation(unresolved("failure")); }, "load error propagates");
            f.tables->fail(false);
            f.tables->data()->columns({make_column("x", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                std::nullopt, std::string(R"({"owner":"catalog"})"))});
            const auto metadata = resolution->resolve_relation(unresolved("metadata")).value();
            check(leaf(metadata)->output().at(0)->metadata() == MetadataBuilder().put("owner", std::string("catalog")).build(),
                "valid column JSON is carried into the resolved relation");
            f.tables->data()->columns({make_column("x", AnnotatedType(duckdb::LogicalType::INTEGER), true,
                std::nullopt, std::string("{"))});
            const auto before_bad_schema = cache->size();
            rejects<std::invalid_argument>([&] { resolution->resolve_relation(unresolved("bad_metadata")); },
                "malformed column metadata propagates");
            check(cache->size() == before_bad_schema, "failed relation creation never caches");
        });
        AnalysisContext::with_new_analysis_context([&] {
            Fixture f; auto resolution = f.resolution();
            rejects<AnalysisException>([&] { resolution->resolve_relation(unresolved("x", CaseInsensitiveStringMap({{"versionAsOf", "v"}, {"timestampAsOf", "t"}}))); }, "both option specs reject");
            rejects<AnalysisException>([&] { resolution->resolve_relation(unresolved("x", CaseInsensitiveStringMap({{"versionAsOf", "v"}})), TimeTravelSpec{AsOfVersion{"v"}}); }, "explicit plus options reject");
            rejects<UnsupportedAnalysisPath>([&] { resolution->resolve_relation(unresolved("x", CaseInsensitiveStringMap({{"timestampAsOf", "t"}}))); }, "timestamp cast must not be faked");
            check(f.session->temp_reads() == 0 && f.tables->loads() == 0, "option checks precede catalogs");
            rejects<UnsupportedAnalysisPath>([&] { resolution->resolve_relation(unresolved("x", CaseInsensitiveStringMap{}, true)); }, "streaming unported path refuses");
            f.session->fail_temp(true);
            rejects<std::domain_error>([&] { resolution->resolve_relation(unresolved()); }, "temp lookup failure cannot fall through to permanent table");
            check(f.tables->loads() == 0, "permanent table not loaded after temp failure");
            AnalysisContext::ViewMetadata view; view.catalog_and_namespace = {"prod", "view_ns"};
            const auto reads = f.session->temp_reads();
            AnalysisContext::with_analysis_context(view, 10, [&] {
                check(!resolution->lookup_temp_view({"not_recorded"}), "old view cannot acquire new temp dependency");
                check(bool(resolution->resolve_relation(make_node<UnresolvedRelation>(std::vector<std::string>{"t"}))), "captured view catalog/namespace permanent load");
                check(f.tables->names() == std::vector<std::string>({"view_ns", "t"}), "captured identifier expansion");
            });
            check(f.session->temp_reads() == reads, "unrecorded view name bypasses temp backend");
            view.referred_temp_view_names = {{"recorded"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                rejects<std::domain_error>([&] { resolution->lookup_temp_view({"recorded"}); }, "recorded temp name must consult backend");
            });
            f.session->fail_temp(false);
            check(!f.session->is_temp_view({"absent"}), "isTempView uses same typed raw lookup");
            // Source isDefined observes Option presence, independent of the pointer payload.
            // An unported descriptor must never be interpreted as a missing temp object.
            f.session->present_temp(true);
            check(f.session->is_temp_view({"present"}), "isTempView follows source Option.isDefined");
            const auto before_temp_guard = f.tables->loads();
            rejects<UnsupportedAnalysisPath>([&] { resolution->resolve_relation(unresolved("temp_present")); },
                "present temp descriptor must reject unported expansion rather than fall through");
            const auto reject_time_travel_on_temp = [&](const auto &attempt) {
                try {
                    attempt();
                    throw std::runtime_error("time travel on a temporary view should fail");
                } catch (const AnalysisException &error) {
                    check(error.condition == "UNSUPPORTED_FEATURE.TIME_TRAVEL", "time travel rejection condition");
                    check(error.sql_state == "0A000", "time travel rejection SQLSTATE");
                    check(error.parameters.at("relationId") == "`prod`.`Ns`.`temp_present`",
                        "time travel rejection names the fully qualified temporary view");
                }
            };
            reject_time_travel_on_temp([&] {
                resolution->resolve_relation(unresolved("temp_present"), TimeTravelSpec{AsOfTimestamp{42}});
            });
            reject_time_travel_on_temp([&] {
                resolution->resolve_relation(unresolved("temp_present", CaseInsensitiveStringMap({{"versionAsOf", "v"}})));
            });
            check(f.tables->loads() == before_temp_guard, "present temp cannot load permanent table");
            f.session->present_temp(false);
            auto custom = f.resolution(RelationResolutionSettings{"at_time", "at_version", "UTC"});
            custom->resolve_relation(unresolved("custom", CaseInsensitiveStringMap({{"at_version", "V"}})));
            check(!f.tables->versions().empty() && f.tables->versions().back() == "V", "configured SQLConf key snapshot");

            RelationResolutionSettings timestamp_settings{"at_time", "at_version", "Asia/Shanghai"};
            timestamp_settings.parse_timestamp = make_closure<RelationResolutionSettings::ParseTimestamp>(
                std::tuple<>{}, [](PlanningOwnerAccess &, const std::tuple<> &, const std::string &text,
                        const std::string &zone) -> std::optional<int64_t> {
                    check(zone == "Asia/Shanghai", "timestamp option uses the configured zone");
                    if (text == "2024-01-01 00:00:00") return 1704038400000000LL;
                    return {};
                });
            const auto timed = f.resolution(std::move(timestamp_settings));
            const auto input = unresolved("history", CaseInsensitiveStringMap({{"AT_TIME", "2024-01-01 00:00:00"}}));
            const auto first = timed->resolve_relation(input);
            check(first && f.tables->timestamps() == std::vector<int64_t>{1704038400000000LL},
                "case-insensitive timestamp option reaches the timestamp-specific load overload");
            const auto second = timed->resolve_relation(unresolved("history"), TimeTravelSpec{AsOfTimestamp{1704038400000000LL}});
            check(second && f.tables->timestamps().size() == 1 &&
                !(leaf(*first)->output().at(0)->expr_id() == leaf(*second)->output().at(0)->expr_id()),
                "explicit and option timestamps share one cache slot while yielding fresh output identities");
            const auto before_invalid_timestamp = f.tables->loads();
            rejects<AnalysisException>([&] {
                timed->resolve_relation(unresolved("history", CaseInsensitiveStringMap({{"at_time", "invalid"}})));
            }, "invalid timestamp option fails before catalog access");
            rejects<AnalysisException>([&] {
                timed->resolve_relation(input, TimeTravelSpec{AsOfVersion{"v"}});
            }, "explicit version conflicts with timestamp option");
            check(f.tables->loads() == before_invalid_timestamp, "rejected snapshot options do not load a table");
        });
        });
        std::cout << "RelationResolution load/cache contracts passed\n";
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystRelationResolution, ScopedSourceLookupAndCatalogPublication) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
