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
#include "cspark/catalyst/catalog/lookup_catalog.hpp"
#include "cspark/catalyst/catalog/supports_namespaces.hpp"
#include <future>
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Plugin : public CatalogPlugin {
protected:
    struct BaseGCArgs{std::tuple<std::string,CaseInsensitiveStringMap::Map,size_t> fields;};
    static BaseGCArgs prepare_base(){return {{std::string{},CaseInsensitiveStringMap::Map{},0}};}
    Plugin(PlanningOwnerAccess &access,BaseGCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct cspark::catalyst::NodeFactory<Plugin>;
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
    struct GCArgs{BaseGCArgs base;};friend struct cspark::catalyst::NodeFactory<Namespaces>;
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
    struct GCArgs{BaseGCArgs base;std::tuple<std::string,size_t> fields;};friend struct cspark::catalyst::NodeFactory<Session>;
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
class Lookup final : public cspark::execution::PlanningHeapObject,public LookupCatalog {
    struct GCArgs{LookupBaseGCArgs base;std::tuple<cppgc::Member<const CatalogManager>> fields;};friend struct cspark::catalyst::NodeFactory<Lookup>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager){return {prepare_lookup_base(access),{access.member(manager)}};}
public:
    Lookup(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),LookupCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);LookupCatalog::Trace(v);fields_.Trace(v);}
protected:PlanningBorrow<const CatalogManager> catalog_manager()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:PlanningFields<cppgc::Member<const CatalogManager>> fields_;
};
class Counter final : public cspark::execution::PlanningHeapObject {
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<Counter>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Counter(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access),fields_(std::tuple<size_t>{0}){}
    void increment()const{++fields_.get<0>();}size_t value()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
private:mutable PlanningFields<size_t> fields_;
};
class FailingInitialization final : public Plugin {
    struct GCArgs{BaseGCArgs base;};friend struct cspark::catalyst::NodeFactory<FailingInitialization>;
    static GCArgs prepare(PlanningOwnerAccess &){return {prepare_base()};}
public:
    FailingInitialization(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plugin(access,std::move(args.base)){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{throw std::domain_error("catalog initialization failed");}
};
class Fixture final : public cspark::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<cppgc::Member<const Namespaces>,cppgc::Member<const Session>,cppgc::Member<const CatalogManagerSettings>,cppgc::Member<const CatalogManager>,cppgc::Member<const Counter>,cppgc::Member<const CatalogPlugin>,size_t> fields;};friend struct cspark::catalyst::NodeFactory<Fixture>;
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
    auto fixture=NodeFactory<Fixture>::make(CurrentAccess::get());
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
    auto fixture=NodeFactory<Fixture>::make(CurrentAccess::get());
    auto prod = fixture->add("prod"), reserved = fixture->add("global_temp");
    auto lookup=NodeFactory<Lookup>::make(CurrentAccess::get(),fixture->manager());
    auto one = lookup->catalog_and_identifier({"prod"});
    check(one->first == fixture->builtin() && one->second->name() == "prod" && prod->initializations() == 0,
          "one-part object name wins over registered catalog name");
    auto explicit_catalog = lookup->catalog_and_identifier({"prod", "db", "table"});
    check(explicit_catalog->first == prod && explicit_catalog->second->name_space() == std::vector<std::string>{"db"},
          "registered catalog prefix wins over namespace");
    auto implicit_catalog = lookup->catalog_and_identifier({"db", "nested", "table"});
    check(implicit_catalog->first == fixture->builtin() && implicit_catalog->second->name_space() == std::vector<std::string>{"db", "nested"},
          "catalog-not-found falls back to full current-catalog namespace");
    auto path = lookup->catalog_and_identifier({"org.apache.spark.sql.json", "s3://bucket/file.json"});
    check(path->first == fixture->builtin() && path->second->name_space() == std::vector<std::string>{"org.apache.spark.sql.json"},
          "unregistered dotted prefix is not rejected before lookup fallback");
    auto temporary = lookup->catalog_and_identifier({"GLOBAL_TEMP", "nested", "v"});
    check(temporary->first == fixture->builtin() && temporary->second->name_space() == std::vector<std::string>{"GLOBAL_TEMP", "nested"} &&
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
    auto plugin=NodeFactory<Namespaces>::make(CurrentAccess::get());
    plugin->initialize("SPARK_CATALOG", CaseInsensitiveStringMap{});
    auto session=NodeFactory<Session>::make(CurrentAccess::get());
    auto manager=NodeFactory<CatalogManager>::make(CurrentAccess::get(),plugin,session);
    auto lookup=NodeFactory<Lookup>::make(CurrentAccess::get(),manager);
    check(lookup->session_catalog_and_identifier({"object"}).has_value() &&
          !lookup->non_session_catalog_and_identifier({"object"}),
          "source isSessionCatalog classifies plugin names case-insensitively");
    manager->set_current_namespace({"test"});
    check(session->database() == "test", "session namespace setter uses the same source classification");
}
void failure_and_cache_boundaries(cspark::execution::PlanningHeapHost &host){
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
        fixture->manager()->reset();check(fixture->manager()->list_catalogs()==std::vector<std::string>{"spark_catalog"},"reset clears loaded cache");
        fixture->settings()->set_v2_session_catalog_implementation("extension");
        try{fixture->manager()->catalog("spark_catalog");throw std::runtime_error("unported session extension accepted");}catch(const UnsupportedMetadataOperation &){}
    });
}

}
int main() {
    try {cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){source_manager_states();source_lookup_rules();session_catalog_classification();});failure_and_cache_boundaries(host);
          std::cout << "Catalog lookup contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
