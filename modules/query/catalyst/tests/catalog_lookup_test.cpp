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
#include "lemo/catalyst/catalog/lookup_catalog.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
#include <atomic>
#include <future>
#include <typeinfo>
#include <iostream>
namespace {
using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Plugin : public CatalogPlugin {
protected:
    struct BaseGCArgs{std::tuple<std::string,CaseInsensitiveStringMap::Map,size_t> fields;};
    static BaseGCArgs prepare_base(){return {{std::string{},CaseInsensitiveStringMap::Map{},0}};}
    Plugin(PlanningOwnerAccess &access,BaseGCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {prepare_base()};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plugin(access,std::move(args.base)){}
    void initialize(std::string name,CaseInsensitiveStringMap options)const override{fields_.get<0>()=std::move(name);fields_.get<1>()=options.entries();++fields_.get<2>();}
    std::string name()const override{return fields_.get<0>();}
    std::vector<std::string> default_namespace()const override{return {"a","b"};}
    const auto &options()const{return fields_.get<1>();}size_t initializations()const{return fields_.get<2>();}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
private:mutable PlanningFields<std::string,CaseInsensitiveStringMap::Map,size_t> fields_;
};
class Namespaces final : public Plugin,public SupportsNamespaces {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Namespaces>;
    static GCArgs prepare(PlanningOwnerAccess &){return {prepare_base()};}
public:
    Namespaces(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plugin(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{Plugin::Trace(v);SupportsNamespaces::Trace(v);}
    std::vector<Namespace> list_namespaces()const override{return {{"default"},{"test"}};}
    std::vector<Namespace> list_namespaces(const Namespace &)const override{return {};}
    Properties load_namespace_metadata(const Namespace &parts)const override{if(parts!=Namespace{"default"}&&parts!=Namespace{"test"})throw NoSuchNamespaceException(parts);return {};}
    void create_namespace(const Namespace &,const Properties &)const override{throw std::logic_error("fixture DDL unused");}
    void alter_namespace(const Namespace &,const std::vector<std::shared_ptr<const NamespaceChange>> &)const override{throw std::logic_error("fixture DDL unused");}
    bool drop_namespace(const Namespace &,bool)const override{throw std::logic_error("fixture DDL unused");}
};
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<std::string,size_t> fields;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{"default",0}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;++fields_.get<1>();}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check_name)const override{check_name(name);fields_.get<0>()=name;}
    const std::string &database()const{return fields_.get<0>();}
private:mutable PlanningFields<std::string,size_t> fields_;
};
class Lookup final : public lemo::execution::PlanningHeapObject,public LookupCatalog {
    struct GCArgs{LookupBaseGCArgs base;std::tuple<cppgc::Member<const CatalogManager>> fields;};friend struct lemo::catalyst::NodeFactory<Lookup>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager){return {prepare_lookup_base(access),{access.member(manager)}};}
public:
    Lookup(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),LookupCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);LookupCatalog::Trace(v);fields_.Trace(v);}
protected:PlanningBorrow<const CatalogManager> catalog_manager()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:PlanningFields<cppgc::Member<const CatalogManager>> fields_;
};
class Counter final : public lemo::execution::PlanningHeapObject {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Counter>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Counter(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access),fields_(std::tuple<size_t>{0}){}
    void increment()const{++fields_.get<0>();}size_t value()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
private:mutable PlanningFields<size_t> fields_;
};
class FailingInitialization final : public Plugin {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<FailingInitialization>;
    static GCArgs prepare(PlanningOwnerAccess &){return {prepare_base()};}
public:
    FailingInitialization(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plugin(access,std::move(args.base)){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{throw std::domain_error("catalog initialization failed");}
};
class Fixture final : public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<cppgc::Member<const Namespaces>,cppgc::Member<const Session>,cppgc::Member<const CatalogManagerSettings>,cppgc::Member<const CatalogManager>,cppgc::Member<const Counter>,cppgc::Member<const CatalogPlugin>,size_t> fields;};friend struct lemo::catalyst::NodeFactory<Fixture>;
    static GCArgs prepare(PlanningOwnerAccess &access){
        auto builtin=NodeFactory<Namespaces>::make(access);auto session=NodeFactory<Session>::make(access);auto settings=NodeFactory<CatalogManagerSettings>::make(access);auto manager=NodeFactory<CatalogManager>::make(access,builtin,session,settings);
        builtin->initialize("spark_catalog",CaseInsensitiveStringMap{});auto counter=NodeFactory<Counter>::make(access);
        return {{access.member(builtin),access.member(session),access.member(settings),access.member(manager),access.member(counter),{},0}};
    }
public:
    Fixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    auto builtin()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}auto session()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    auto settings()const{auto access=CurrentAccess::get();return access.local(fields_.get<2>());}auto manager()const{auto access=CurrentAccess::get();return access.local(fields_.get<3>());}auto counter()const{auto access=CurrentAccess::get();return access.local(fields_.get<4>());}
    PlanningBorrow<const Plugin> add(const std::string &name)const{
        auto access=CurrentAccess::get();auto plugin=NodeFactory<Plugin>::make(access);
        auto factory=CatalogFactory::make(access,plugin,[](PlanningOwnerAccess &,const PlanningBorrow<const Plugin> &captured)->PlanningBorrow<const CatalogPlugin>{return captured;});
        settings()->register_catalog(name,{std::move(factory),CaseInsensitiveStringMap{{{"OPT","yes"}}}});return plugin;
    }
    void record_instance(PlanningBorrow<const CatalogPlugin> instance)const{auto access=CurrentAccess::get();auto previous=access.local(fields_.get<5>());if(previous)check(access.same_identity(previous,instance),"parallel lookups share cache entry");else fields_.get<5>()=access.member(instance);++fields_.get<6>();}
    size_t recorded_lookups()const{return fields_.get<6>();}
private:mutable PlanningFields<cppgc::Member<const Namespaces>,cppgc::Member<const Session>,cppgc::Member<const CatalogManagerSettings>,cppgc::Member<const CatalogManager>,cppgc::Member<const Counter>,cppgc::Member<const CatalogPlugin>,size_t> fields_;
};
void source_manager_states() {
    auto access=CurrentAccess::get();
    auto fixture=NodeFactory<Fixture>::make(access);
    auto other = fixture->add("other"), third = fixture->add("third");
    check(fixture->manager()->current_catalog() == fixture->builtin() &&
          fixture->manager()->current_namespace() == std::vector<std::string>{"default"}, "initial session catalog uses V1 current database");
    fixture->settings()->set_default_catalog("other");
    check(fixture->manager()->current_catalog() == other && fixture->manager()->current_namespace() == std::vector<std::string>{"a", "b"},
          "unset current catalog follows configuration changes as source suite requires");
    fixture->manager()->set_current_catalog("other"); // Same as the dynamic default: source leaves explicit state unset.
    fixture->settings()->set_default_catalog("spark_catalog");
    check(fixture->manager()->current_catalog() == fixture->builtin(), "setting the already-current default does not manufacture explicit state");
    fixture->manager()->set_current_catalog("other");
    fixture->manager()->set_current_namespace({"custom"});
    fixture->settings()->set_default_catalog("third");
    check(fixture->manager()->current_catalog() == other, "explicit selection overrides subsequent default changes");
    fixture->manager()->set_current_catalog("other");
    check(fixture->manager()->current_namespace() == std::vector<std::string>{"custom"}, "same catalog leaves namespace unchanged");
    fixture->manager()->set_current_catalog("third");
    check(fixture->manager()->current_catalog() == third && fixture->manager()->current_namespace() == std::vector<std::string>{"a", "b"},
          "switching catalogs resets namespace to plugin default");
    check(other->initializations() == 1 && third->initializations() == 1 && other->options().at("opt") == "yes",
          "manager caches initialized instances and passes normalized options");
    fixture->manager()->set_current_catalog("spark_catalog");
    fixture->manager()->set_current_namespace({"test"});
    check(fixture->session()->database() == "test", "session namespace updates the sole V1 current database");
    try { fixture->manager()->set_current_namespace({"missing"}); throw std::runtime_error("missing namespace accepted"); }
    catch (const NoSuchNamespaceException &error) { check(error.condition == "SCHEMA_NOT_FOUND" && error.sql_state == "42704", "source namespace error identity"); }
    check(fixture->session()->database() == "test" && fixture->manager()->current_namespace() == std::vector<std::string>{"test"},
          "failed name check does not publish new session namespace");
    fixture->manager()->set_current_catalog("other");
    check(fixture->session()->database() == "default", "switching catalog resets V1 database");
}
void source_lookup_rules() {
    auto access=CurrentAccess::get();
    auto fixture=NodeFactory<Fixture>::make(access);
    auto prod = fixture->add("prod"), reserved = fixture->add("global_temp");
    auto lookup=NodeFactory<Lookup>::make(access,fixture->manager());
    auto one = lookup->catalog_and_identifier({"prod"});
    check(one.value().first == fixture->builtin() && one.value().second->name() == "prod" && prod->initializations() == 0,
          "one-part object name wins over registered catalog name");
    auto explicit_catalog = lookup->catalog_and_identifier({"prod", "db", "table"});
    check(explicit_catalog.value().first == prod && explicit_catalog.value().second->name_space() == std::vector<std::string>{"db"},
          "registered catalog prefix wins over namespace");
    auto implicit_catalog = lookup->catalog_and_identifier({"db", "nested", "table"});
    check(implicit_catalog.value().first == fixture->builtin() && implicit_catalog.value().second->name_space() == std::vector<std::string>{"db", "nested"},
          "catalog-not-found falls back to full current-catalog namespace");
    auto path = lookup->catalog_and_identifier({"org.apache.spark.sql.json", "s3://bucket/file.json"});
    check(path.value().first == fixture->builtin() && path.value().second->name_space() == std::vector<std::string>{"org.apache.spark.sql.json"},
          "unregistered dotted prefix is not rejected before lookup fallback");
    auto temporary = lookup->catalog_and_identifier({"GLOBAL_TEMP", "nested", "v"});
    check(temporary.value().first == fixture->builtin() && temporary.value().second->name_space() == std::vector<std::string>{"GLOBAL_TEMP", "nested"} &&
          reserved->initializations() == 0, "reserved global-temp identifier uses session catalog without custom catalog lookup");
    auto name_space = lookup->catalog_and_namespace({"global_temp", "ns"});
    check(name_space.first == reserved && name_space.second == std::vector<std::string>{"ns"},
          "namespace extractor has no special global-temp identifier rule");
    check(lookup->session_catalog_and_identifier({"db", "t"}).has_value() &&
          !lookup->non_session_catalog_and_identifier({"db", "t"}) &&
          lookup->non_session_catalog_and_identifier({"prod", "t"}).has_value(), "session/non-session extractors keep distinct qualification");
    try { lookup->as_table_identifier({"db", "t"}); throw std::runtime_error("unported legacy table extractor accepted"); }
    catch (const UnsupportedMetadataOperation &) {}
    auto first = Identifier::of({"db", "a.b"}, "a`b");
    auto same = Identifier::of({"db", "a.b"}, "a`b");
    check(first->equals(*same) && first->hash_code() == same->hash_code() && first->to_string() == "db.`a.b`.`a``b`",
          "identifier retains component identity, equal hash and quoteIfNeeded rendering");
}
void session_catalog_classification() {
    auto access=CurrentAccess::get();
    auto plugin=NodeFactory<Namespaces>::make(access);
    plugin->initialize("SPARK_CATALOG", CaseInsensitiveStringMap{});
    auto session=NodeFactory<Session>::make(access);
    auto manager=NodeFactory<CatalogManager>::make(access,plugin,session);
    auto lookup=NodeFactory<Lookup>::make(access,manager);
    check(lookup->session_catalog_and_identifier({"object"}).has_value() &&
          !lookup->non_session_catalog_and_identifier({"object"}),
          "source isSessionCatalog classifies plugin names case-insensitively");
    manager->set_current_namespace({"test"});
    check(session->database() == "test", "session namespace setter uses the same source classification");
}
void failure_and_cache_boundaries(lemo::execution::PlanningHeapHost &host){
    auto root=host.export_root([](PlanningOwnerAccess &access){return NodeFactory<Fixture>::make(access);});
    host.invoke([&](PlanningOwnerAccess &access){
        auto fixture=access.borrow(root);check(!fixture->manager()->is_catalog_registered("absent"),"only unregistered catalog becomes false");
        auto calls=NodeFactory<Counter>::make(access);
        auto broken=CatalogFactory::make(access,calls,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &captured)->PlanningBorrow<const CatalogPlugin>{captured->increment();throw std::domain_error("plugin load failure");});
        fixture->settings()->register_catalog("broken",{std::move(broken),CaseInsensitiveStringMap{}});
        auto lookup=NodeFactory<Lookup>::make(access,fixture->manager());
        for(int n=0;n<2;++n){try{lookup->catalog_and_identifier({"broken","t"});throw std::runtime_error("plugin error became namespace fallback");}catch(const std::domain_error &){}}
        check(calls->value()==2,"failed instantiation is not cached and is not catalog-not-found");
        auto dotted=CatalogFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &a,const std::tuple<> &)->PlanningBorrow<const CatalogPlugin>{return NodeFactory<Plugin>::make(a);});
        fixture->settings()->register_catalog("bad.name",{std::move(dotted),CaseInsensitiveStringMap{}});
        try{lookup->catalog_and_identifier({"bad.name","t"});throw std::runtime_error("configured dotted catalog became fallback");}catch(const UnsupportedMetadataOperation &){}
        auto initialized=NodeFactory<Counter>::make(access);
        auto bad_init=CatalogFactory::make(access,initialized,[](PlanningOwnerAccess &a,const PlanningBorrow<const Counter> &captured)->PlanningBorrow<const CatalogPlugin>{captured->increment();return NodeFactory<FailingInitialization>::make(a);});
        fixture->settings()->register_catalog("bad_init",{std::move(bad_init),CaseInsensitiveStringMap{}});
        for(int n=0;n<2;++n){try{fixture->manager()->catalog("bad_init");throw std::runtime_error("initialization error was hidden");}catch(const std::domain_error &){}}
        check(initialized->value()==2,"failed initialization never publishes a partially initialized cache entry");
        fixture->manager()->set_current_namespace({"test"});
        try {
            fixture->manager()->set_current_catalog("bad_init");
            throw std::runtime_error("catalog switch ignored initialization failure");
        } catch (const std::domain_error &) {}
        check(initialized->value()==3 && fixture->manager()->current_catalog()==fixture->builtin() &&
            fixture->manager()->current_namespace()==std::vector<std::string>{"test"} &&
            fixture->session()->database()=="test",
            "failed catalog switch preserves current catalog, namespace and session database");
        auto parallel=CatalogFactory::make(access,fixture->counter(),[](PlanningOwnerAccess &a,const PlanningBorrow<const Counter> &captured)->PlanningBorrow<const CatalogPlugin>{captured->increment();return NodeFactory<Plugin>::make(a);});
        fixture->settings()->register_catalog("parallel",{std::move(parallel),CaseInsensitiveStringMap{}});
    });
    // Concurrent callers enter the owner queue; no Borrow leaves an active frame.
    const auto dispatcher=host.dispatcher();std::vector<std::future<bool>> pending;
    for(int n=0;n<8;++n)pending.push_back(std::async(std::launch::async,[dispatcher,&root]{return dispatcher.invoke([&](PlanningOwnerAccess &access){auto fixture=access.borrow(root);fixture->record_instance(fixture->manager()->catalog("parallel"));return true;});}));
    for(auto &result:pending)check(result.get(),"queued lookup completes");
    host.invoke([&](PlanningOwnerAccess &access){auto fixture=access.borrow(root);
        check(fixture->counter()->value()==1 && fixture->recorded_lookups()==8,"owner-confined cache instantiates exactly once for concurrent callers");
        check(fixture->manager()->list_catalogs()==std::vector<std::string>{"parallel","spark_catalog"},"listing includes loaded catalogs only plus session, sorted and distinct");
        check(fixture->manager()->list_catalogs("  SPARK*|[|PARA[L]LEL|SPARK_CATALOG  ") ==
            std::vector<std::string>{"parallel", "spark_catalog"},
            "catalog name filtering ignores invalid alternatives and preserves sorted distinct matches");
        check(fixture->manager()->list_catalogs("PARA*") == std::vector<std::string>{"parallel"} &&
            fixture->manager()->list_catalogs("ARA").empty() &&
            fixture->manager()->list_catalogs("").empty(),
            "catalog name filtering matches whole names, with optional wildcard and case folding");
        fixture->manager()->reset();check(fixture->manager()->list_catalogs()==std::vector<std::string>{"spark_catalog"},"reset clears loaded cache");
        fixture->settings()->set_v2_session_catalog_implementation("extension");
        try{fixture->manager()->catalog("spark_catalog");throw std::runtime_error("unported session extension accepted");}catch(const UnsupportedMetadataOperation &){}
    });
}

Origin catalog_failure_origin(){
    Origin origin;origin.line=17;origin.start_position=3;origin.start_index=2;origin.stop_index=8;
    origin.sql_text=std::make_shared<const std::u16string>(u"SELECT 缺失");
    origin.object_type=u"TABLE";origin.object_name=u"catalog.object";
    origin.stack_trace=std::make_shared<const std::vector<StackTraceElement>>(
        std::vector<StackTraceElement>{{u"catalog.lookup",u"actual producer"}});
    origin.foreign_error_context=std::make_pair(std::u16string(u"query"),std::u16string(u"catalog"));
    return origin;
}
void same_failure_origin(const Origin &actual,const Origin &expected){
    check(actual.line==expected.line && actual.start_position==expected.start_position &&
        actual.start_index==expected.start_index && actual.stop_index==expected.stop_index &&
        actual.object_type==expected.object_type && actual.object_name==expected.object_name &&
        actual.foreign_error_context==expected.foreign_error_context && bool(actual.sql_text)==bool(expected.sql_text) &&
        bool(actual.stack_trace)==bool(expected.stack_trace),"catalog failure preserves every optional Origin field");
    if(expected.sql_text)check(*actual.sql_text==*expected.sql_text,"catalog failure preserves UTF-16 SQL context");
    if(expected.stack_trace){
        check(actual.stack_trace->size()==expected.stack_trace->size(),"catalog failure preserves stack size");
        for(size_t i=0;i<expected.stack_trace->size();++i)
            check((*actual.stack_trace)[i].method_name==(*expected.stack_trace)[i].method_name &&
                (*actual.stack_trace)[i].description==(*expected.stack_trace)[i].description,
                "catalog failure preserves native stack fields");
    }
}
void native_catalog_failure_record(){
    using namespace lemo::execution;
    static_assert(!std::is_base_of_v<AnalysisException,CatalogNotFoundException>);
    static_assert(std::is_convertible_v<CatalogNotFoundException *,PlanningNativeErrorSource *>);
    PlanningHeapHost host;
    auto original=std::make_exception_ptr(CatalogNotFoundException("missing.catalog"));
    uint64_t identity=0;PlanningFailureHandle external;
    auto root=host.export_root([&](PlanningOwnerAccess &access){
        auto record=PlanningFailure::capture(access,original);identity=record->identity();
        check(record->kind()==PlanningFailureKind::Native && !record->value() && !record->actual() && !record->cause(),
            "CatalogNotFound stays an exact native leaf without fabricated structured graph fields");
        external=PlanningFailure::export_handle(access,record);return record;
    });
    host.collect();std::exception_ptr received;
    try{external.rethrow();}catch(const NameResolutionError &error){
        check(typeid(error)==typeid(CatalogNotFoundException) && error.condition=="CATALOG_NOT_FOUND" &&
            error.sql_state=="42P08" && error.parameters==std::map<std::string,std::string>{{"catalogName","`missing`.`catalog`"},{"config","\"spark.sql.catalog.missing.catalog\""}} &&
            std::string(error.what())=="CATALOG_NOT_FOUND",
            "CatalogNotFound native replay preserves exact type fields and original parent catch");
        received=std::current_exception();
    }
    check(received==original,"CatalogNotFound record rethrows the actual original native exception allocation");
    host.invoke([&](PlanningOwnerAccess &access){
        check(access.borrow(root)->identity()==identity && external.identity()==identity &&
            access.same_identity(access.borrow(root),PlanningFailure::import_handle(access,external)),
            "native catalog failure export and replay retain the same actual record across frames");
    });
    root.reset();external={};received={};original={};host.collect();host.close();
}
template<class Leaf>void structured_catalog_failure_record(Leaf producer,const std::string &condition,
        const std::string &state,const std::map<std::string,std::string> &parameters){
    using namespace lemo::execution;
    static_assert(std::is_convertible_v<Leaf *,PlanningFailureSource *>);
    check(typeid(producer)==typeid(Leaf) && producer.condition==condition && producer.sql_state==state &&
        producer.parameters==parameters,"actual catalog leaf producer preserves its independent source fields");
    PlanningHeapHost host;const auto origin=catalog_failure_origin();
    uint64_t identity=0,native_cause_identity=0;PlanningFailureHandle external;
    auto root=host.export_root([&](PlanningOwnerAccess &access){
        PlanningFailure::Ptr record;
        if constexpr(std::is_same_v<Leaf,NoSuchNamespaceException>){
            // Namespace's actual public producer has no Origin/cause arguments.
            record=PlanningFailure::capture(access,std::make_exception_ptr(producer));
        }else{
            auto cause=PlanningFailure::capture(access,std::make_exception_ptr(std::runtime_error("catalog native cause")));
            native_cause_identity=cause->identity();
            Leaf contextual(producer.condition,producer.sql_state,producer.parameters,origin,producer.get_simple_message(),
                PlanningFailure::export_handle(access,cause));
            record=PlanningFailure::capture(access,std::make_exception_ptr(contextual));
        }
        identity=record->identity();external=PlanningFailure::export_handle(access,record);return record;
    });
    host.collect();
    for(int attempt=0;attempt<2;++attempt){
        bool caught=false;
        try{external.rethrow();}catch(const AnalysisException &error){
            caught=true;
            check(typeid(error)==typeid(Leaf) && error.condition==condition && error.sql_state==state &&
                error.parameters==parameters && error.get_simple_message()==producer.get_simple_message() &&
                error.failure().identity()==identity,
                "catalog structured replay preserves exact leaf parent catch fields and record identity");
            if constexpr(std::is_same_v<Leaf,NoSuchNamespaceException>){
                same_failure_origin(error.origin,producer.origin);
                check(!error.cause,"namespace's actual source constructor does not invent a cause");
            }else{
                same_failure_origin(error.origin,origin);
                check(error.origin.sql_text!=origin.sql_text && error.origin.stack_trace!=origin.stack_trace &&
                    error.cause.identity()==native_cause_identity,"catalog replay detaches Origin ownership and retains its original cause record");
                bool cause_seen=false;
                try{error.cause.rethrow();}catch(const std::runtime_error &cause){
                    cause_seen=true;check(typeid(cause)==typeid(std::runtime_error) && std::string(cause.what())=="catalog native cause",
                        "catalog leaf retains the original native cause type and message");
                }
                check(cause_seen,"catalog leaf cause must rethrow");
            }
            host.invoke([&](PlanningOwnerAccess &access){
                const auto &exact=dynamic_cast<const Leaf &>(error);
                auto imported=PlanningFailure::capture(access,std::make_exception_ptr(exact));
                check(imported->identity()==identity && access.same_identity(imported,access.borrow(root)),
                    "recapturing an exact catalog facade imports its original record without slicing");
            });
        }
        check(caught,"catalog structured leaf must replay through AnalysisException");
    }
    if constexpr(std::is_base_of_v<NoSuchDatabaseException,Leaf>){
        bool caught=false;try{external.rethrow();}catch(const NoSuchDatabaseException &error){
            caught=true;check(typeid(error)==typeid(Leaf) && error.failure().identity()==identity,
                "namespace retains its actual intermediate NoSuchDatabaseException catch hierarchy");
        }check(caught,"catalog database parent catch must match");
    }
    auto actual=host.export_root([](PlanningOwnerAccess &access){return NodeFactory<OneRowRelation>::make(access);});
    uint64_t annotated_identity=0;PlanningFailureHandle annotated;
    auto annotation_root=host.export_root([&](PlanningOwnerAccess &access){
        AnalysisException context("CATALOG_CONTEXT","42000",{{"leaf",condition}},origin,"catalog lookup context",external);
        auto source=PlanningFailure::capture(access,std::make_exception_ptr(context));
        auto record=ExtendedAnalysisException::annotate(access,source,access.borrow(actual));
        annotated_identity=record->identity();
        check(ExtendedAnalysisException::annotate(access,record,access.borrow(actual))->identity()==annotated_identity,
            "annotating the same actual plan preserves the existing extended record");
        annotated=PlanningFailure::export_handle(access,record);return record;
    });
    host.collect();auto visible_plan=annotated.plan();bool caught=false;
    try{annotated.rethrow();}catch(const ExtendedAnalysisException &error){
        caught=true;check(typeid(error)==typeid(ExtendedAnalysisException) && error.failure().identity()==annotated_identity &&
            error.cause.identity()==identity && error.condition=="CATALOG_CONTEXT" && error.sql_state=="42000" &&
            error.parameters==std::map<std::string,std::string>{{"leaf",condition}} && error.get_simple_message()=="catalog lookup context",
            "Extended annotation preserves its own exact facade and the actual catalog leaf cause identity");
        same_failure_origin(error.origin,origin);
        bool leaf_seen=false;try{error.cause.rethrow();}catch(const Leaf &leaf){
            leaf_seen=true;check(typeid(leaf)==typeid(Leaf) && leaf.failure().identity()==identity &&
                leaf.condition==condition && leaf.sql_state==state && leaf.parameters==parameters,
                "annotation retains the typed catalog cause without slicing it to AnalysisException");
        }check(leaf_seen,"annotated catalog cause must rethrow its actual leaf");
        host.invoke([&](PlanningOwnerAccess &access){
            auto same=PlanningFailure::capture(access,std::make_exception_ptr(error));
            check(same->identity()==annotated_identity && same->cause()->identity()==identity &&
                access.same_identity(access.borrow(actual),access.borrow(visible_plan)) &&
                access.same_identity(same->actual(),access.cast<const AnyTreeNode>(access.borrow(actual))),
                "annotation recapture preserves exact record cause and original LogicalPlan object identity");
        });
    }check(caught,"catalog annotation must replay as ExtendedAnalysisException");
    actual.reset();visible_plan.reset();annotation_root.reset();annotated={};root.reset();external={};host.collect();host.close();
}
std::atomic<int> released_catalog_payloads{0};
class CatalogExceptionPayload final:public lemo::execution::PlanningHeapObject{
    struct GCArgs{std::tuple<int>fields;};friend struct lemo::catalyst::NodeFactory<CatalogExceptionPayload>;
    static GCArgs prepare(PlanningOwnerAccess &){return {std::tuple<int>(73)};}
public:
    CatalogExceptionPayload(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    ~CatalogExceptionPayload()noexcept override{++released_catalog_payloads;}
    int value()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:PlanningFields<int>fields_;
};
template<class Base>class UnknownCatalogPayload final:public Base{
public:
    using Root=lemo::execution::PlanningRoot<const CatalogExceptionPayload>;
    UnknownCatalogPayload(Base base,Root payload):Base(std::move(base)),payload_(std::move(payload)){}
    UnknownCatalogPayload(UnknownCatalogPayload &&)=default;
    UnknownCatalogPayload(const UnknownCatalogPayload &)=delete;
    const Root &payload()const{return payload_;}
private:Root payload_;
};
template<class Base>void unknown_catalog_payload_is_not_admitted(Base producer){
    using namespace lemo::execution;
    PlanningHeapHost host;const auto before=released_catalog_payloads.load();
    std::exception_ptr original,received;bool admitted=false;
    host.invoke([&](PlanningOwnerAccess &access){
        auto payload=NodeFactory<CatalogExceptionPayload>::make(access);
        try{throw UnknownCatalogPayload<Base>(producer,access.export_root(payload));}
        catch(...){original=std::current_exception();}
    });
    host.collect();check(released_catalog_payloads==before,"native unknown catalog error retains its actual opaque Root payload");
    bool caught=false;
    try{host.invoke([&](PlanningOwnerAccess &access){auto record=PlanningFailure::capture(access,original);admitted=bool(record);});}
    catch(const Base &error){
        caught=true;check(typeid(error)==typeid(UnknownCatalogPayload<Base>),"unknown derived catalog payload is not sliced during rejection");
        received=std::current_exception();const auto &exact=dynamic_cast<const UnknownCatalogPayload<Base> &>(error);
        host.invoke([&](PlanningOwnerAccess &access){check(access.borrow(exact.payload())->value()==73,
            "unknown catalog rejection preserves the same actual graph payload");});
    }
    check(caught && !admitted && received==original,"unknown catalog-derived payload bypasses the record unchanged through its original parent catch");
    host.collect();check(released_catalog_payloads==before,"rejected native exception keeps payload alive until its last native reference is released");
    original={};received={};host.collect();
    check(released_catalog_payloads==before+1,"releasing the actual rejected native exception allows its original Root payload to be collected");
    host.close();
}
void catalog_failure_leaf_contracts(){
    native_catalog_failure_record();
    structured_catalog_failure_record(NoSuchTableException(std::vector<std::string>{"db","table"}),"TABLE_OR_VIEW_NOT_FOUND","42P01",{{"relationName","`db`.`table`"}});
    structured_catalog_failure_record(NoSuchFunctionException("db","function"),"ROUTINE_NOT_FOUND","42883",{{"routineName","`db`.`function`"}});
    structured_catalog_failure_record(NoSuchDatabaseException("DATABASE_TEST","42704",{{"database","db"}},Origin{},"database failure"),"DATABASE_TEST","42704",{{"database","db"}});
    structured_catalog_failure_record(NoSuchNamespaceException(std::vector<std::string>{"db","namespace"}),"SCHEMA_NOT_FOUND","42704",{{"schemaName","`db`.`namespace`"}});
    unknown_catalog_payload_is_not_admitted(CatalogNotFoundException("missing.catalog"));
    unknown_catalog_payload_is_not_admitted(NoSuchTableException(std::vector<std::string>{"db","table"}));
    unknown_catalog_payload_is_not_admitted(NoSuchFunctionException("db","function"));
    unknown_catalog_payload_is_not_admitted(NoSuchDatabaseException("DATABASE_TEST","42704",{{"database","db"}},Origin{},"database failure"));
    unknown_catalog_payload_is_not_admitted(NoSuchNamespaceException(std::vector<std::string>{"db","namespace"}));
}

}

TEST(CatalystCatalogLookup, SourceManagerStates) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { source_manager_states(); });
}

TEST(CatalystCatalogLookup, SourceLookupRules) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { source_lookup_rules(); });
}

TEST(CatalystCatalogLookup, SessionCatalogClassification) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { session_catalog_classification(); });
}

TEST(CatalystCatalogLookup, FailureAndCacheBoundaries) {
    lemo::execution::PlanningHeapHost host;
    failure_and_cache_boundaries(host);
}

TEST(CatalystCatalogLookup, CatalogFailureLeafContracts) {
    catalog_failure_leaf_contracts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
