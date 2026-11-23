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
class Plugin : public virtual CatalogPlugin {
public:
    void initialize(std::string name, CaseInsensitiveStringMap options) override {
        name_ = std::move(name); options_ = options.entries(); ++initializations;
    }
    std::string name() const override { return name_; }
    std::vector<std::string> default_namespace() const override { return {"a", "b"}; }
    std::string name_;
    CaseInsensitiveStringMap::Map options_;
    size_t initializations = 0;
};
class Namespaces final : public Plugin, public SupportsNamespaces {
public:
    std::vector<Namespace> list_namespaces() const override { return {{"default"}, {"test"}}; }
    std::vector<Namespace> list_namespaces(const Namespace &) const override { return {}; }
    Properties load_namespace_metadata(const Namespace &parts) const override {
        if (parts != Namespace{"default"} && parts != Namespace{"test"}) throw NoSuchNamespaceException(parts);
        return {};
    }
    void create_namespace(const Namespace &, const Properties &) override { throw std::logic_error("fixture DDL unused"); }
    void alter_namespace(const Namespace &, const std::vector<std::shared_ptr<const NamespaceChange>> &) override { throw std::logic_error("fixture DDL unused"); }
    bool drop_namespace(const Namespace &, bool) override { throw std::logic_error("fixture DDL unused"); }
};
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return database; }
    void set_current_database(const std::string &name) override { database = name; ++resets; }
    void set_current_database_with_name_check(const std::string &name,
        const std::function<void(const std::string &)> &check_name) override { check_name(name); database = name; }
    std::string database = "default";
    size_t resets = 0;
};
class Lookup final : public LookupCatalog {
public:
    explicit Lookup(CatalogManager &manager) : manager_(manager) {}
protected:
    CatalogManager &catalog_manager() const override { return manager_; }
private:
    CatalogManager &manager_;
};
struct Fixture {
    std::shared_ptr<Namespaces> builtin = std::make_shared<Namespaces>();
    std::shared_ptr<Session> session = std::make_shared<Session>();
    std::shared_ptr<CatalogManagerSettings> settings = std::make_shared<CatalogManagerSettings>();
    CatalogManager manager{builtin, session, settings};
    Fixture() { builtin->initialize("spark_catalog", CaseInsensitiveStringMap{}); }
    std::shared_ptr<Plugin> add(const std::string &name) {
        auto plugin = std::make_shared<Plugin>();
        settings->registrations.emplace(name, CatalogRegistration{[plugin] { return plugin; }, CaseInsensitiveStringMap{{{"OPT", "yes"}}}});
        return plugin;
    }
};
void source_manager_states() {
    Fixture fixture;
    auto other = fixture.add("other"), third = fixture.add("third");
    check(fixture.manager.current_catalog() == fixture.builtin &&
          fixture.manager.current_namespace() == std::vector<std::string>{"default"}, "initial session catalog uses V1 current database");
    fixture.settings->default_catalog = "other";
    check(fixture.manager.current_catalog() == other && fixture.manager.current_namespace() == std::vector<std::string>{"a", "b"},
          "unset current catalog follows configuration changes as source suite requires");
    fixture.manager.set_current_catalog("other"); // Same as the dynamic default: source leaves explicit state unset.
    fixture.settings->default_catalog = "spark_catalog";
    check(fixture.manager.current_catalog() == fixture.builtin, "setting the already-current default does not manufacture explicit state");
    fixture.manager.set_current_catalog("other");
    fixture.manager.set_current_namespace({"custom"});
    fixture.settings->default_catalog = "third";
    check(fixture.manager.current_catalog() == other, "explicit selection overrides subsequent default changes");
    fixture.manager.set_current_catalog("other");
    check(fixture.manager.current_namespace() == std::vector<std::string>{"custom"}, "same catalog leaves namespace unchanged");
    fixture.manager.set_current_catalog("third");
    check(fixture.manager.current_catalog() == third && fixture.manager.current_namespace() == std::vector<std::string>{"a", "b"},
          "switching catalogs resets namespace to plugin default");
    check(other->initializations == 1 && third->initializations == 1 && other->options_.at("opt") == "yes",
          "manager caches initialized instances and passes normalized options");
    fixture.manager.set_current_catalog("spark_catalog");
    fixture.manager.set_current_namespace({"test"});
    check(fixture.session->database == "test", "session namespace updates the sole V1 current database");
    try { fixture.manager.set_current_namespace({"missing"}); throw std::runtime_error("missing namespace accepted"); }
    catch (const NoSuchNamespaceException &error) { check(error.condition == "SCHEMA_NOT_FOUND" && error.sql_state == "42704", "source namespace error identity"); }
    check(fixture.session->database == "test" && fixture.manager.current_namespace() == std::vector<std::string>{"test"},
          "failed name check does not publish new session namespace");
    fixture.manager.set_current_catalog("other");
    check(fixture.session->database == "default", "switching catalog resets V1 database");
}
void source_lookup_rules() {
    Fixture fixture;
    auto prod = fixture.add("prod"), reserved = fixture.add("global_temp");
    Lookup lookup(fixture.manager);
    auto one = lookup.catalog_and_identifier({"prod"});
    check(one->first == fixture.builtin && one->second->name() == "prod" && prod->initializations == 0,
          "one-part object name wins over registered catalog name");
    auto explicit_catalog = lookup.catalog_and_identifier({"prod", "db", "table"});
    check(explicit_catalog->first == prod && explicit_catalog->second->name_space() == std::vector<std::string>{"db"},
          "registered catalog prefix wins over namespace");
    auto implicit_catalog = lookup.catalog_and_identifier({"db", "nested", "table"});
    check(implicit_catalog->first == fixture.builtin && implicit_catalog->second->name_space() == std::vector<std::string>{"db", "nested"},
          "catalog-not-found falls back to full current-catalog namespace");
    auto path = lookup.catalog_and_identifier({"org.apache.spark.sql.json", "s3://bucket/file.json"});
    check(path->first == fixture.builtin && path->second->name_space() == std::vector<std::string>{"org.apache.spark.sql.json"},
          "unregistered dotted prefix is not rejected before lookup fallback");
    auto temporary = lookup.catalog_and_identifier({"GLOBAL_TEMP", "nested", "v"});
    check(temporary->first == fixture.builtin && temporary->second->name_space() == std::vector<std::string>{"GLOBAL_TEMP", "nested"} &&
          reserved->initializations == 0, "reserved global-temp identifier uses session catalog without custom catalog lookup");
    auto name_space = lookup.catalog_and_namespace({"global_temp", "ns"});
    check(name_space.first == reserved && name_space.second == std::vector<std::string>{"ns"},
          "namespace extractor has no special global-temp identifier rule");
    check(lookup.session_catalog_and_identifier({"db", "t"}).has_value() &&
          !lookup.non_session_catalog_and_identifier({"db", "t"}) &&
          lookup.non_session_catalog_and_identifier({"prod", "t"}).has_value(), "session/non-session extractors keep distinct qualification");
    try { lookup.as_table_identifier({"db", "t"}); throw std::runtime_error("unported legacy table extractor accepted"); }
    catch (const UnsupportedMetadataOperation &) {}
    auto first = Identifier::of({"db", "a.b"}, "a`b");
    auto same = Identifier::of({"db", "a.b"}, "a`b");
    check(first->equals(*same) && first->hash_code() == same->hash_code() && first->to_string() == "db.`a.b`.`a``b`",
          "identifier retains component identity, equal hash and quoteIfNeeded rendering");
}
void session_catalog_classification() {
    auto plugin = std::make_shared<Namespaces>();
    plugin->initialize("SPARK_CATALOG", CaseInsensitiveStringMap{});
    auto session = std::make_shared<Session>();
    CatalogManager manager(plugin, session);
    Lookup lookup(manager);
    check(lookup.session_catalog_and_identifier({"object"}).has_value() &&
          !lookup.non_session_catalog_and_identifier({"object"}),
          "source isSessionCatalog classifies plugin names case-insensitively");
    manager.set_current_namespace({"test"});
    check(session->database == "test", "session namespace setter uses the same source classification");
}
void failure_and_cache_boundaries() {
    Fixture fixture;
    check(!fixture.manager.is_catalog_registered("absent"), "only unregistered catalog becomes false");
    size_t calls = 0;
    fixture.settings->registrations.emplace("broken", CatalogRegistration{[&]() -> std::shared_ptr<CatalogPlugin> {
        ++calls; throw std::domain_error("plugin load failure"); }, CaseInsensitiveStringMap{}});
    Lookup lookup(fixture.manager);
    for (int n = 0; n < 2; ++n) {
        try { lookup.catalog_and_identifier({"broken", "t"}); throw std::runtime_error("plugin error became namespace fallback"); }
        catch (const std::domain_error &) {}
    }
    check(calls == 2, "failed instantiation is not cached and is not catalog-not-found");
    fixture.settings->registrations.emplace("bad.name", CatalogRegistration{[] { return std::make_shared<Plugin>(); }, CaseInsensitiveStringMap{}});
    try { lookup.catalog_and_identifier({"bad.name", "t"}); throw std::runtime_error("configured dotted catalog became fallback"); }
    catch (const UnsupportedMetadataOperation &) {}
    size_t initialized = 0;
    class FailingInitialization final : public Plugin {
    public:
        void initialize(std::string, CaseInsensitiveStringMap) override {
            throw std::domain_error("catalog initialization failed");
        }
    };
    fixture.settings->registrations.emplace("bad_init", CatalogRegistration{[&] {
        ++initialized; return std::make_shared<FailingInitialization>();
    }, CaseInsensitiveStringMap{}});
    for (int n = 0; n < 2; ++n) {
        try { fixture.manager.catalog("bad_init"); throw std::runtime_error("initialization error was hidden"); }
        catch (const std::domain_error &) {}
    }
    check(initialized == 2, "failed initialization never publishes a partially initialized cache entry");
    size_t made = 0;
    fixture.settings->registrations.emplace("parallel", CatalogRegistration{[&] { ++made; return std::make_shared<Plugin>(); }, CaseInsensitiveStringMap{}});
    std::vector<std::future<std::shared_ptr<CatalogPlugin>>> pending;
    for (int n = 0; n < 8; ++n) pending.push_back(std::async(std::launch::async, [&] { return fixture.manager.catalog("parallel"); }));
    auto instance = pending[0].get();
    for (size_t n = 1; n < pending.size(); ++n) check(pending[n].get() == instance, "parallel lookups share cache entry");
    check(made == 1, "synchronized cache instantiates exactly once");
    check(fixture.manager.list_catalogs() == std::vector<std::string>{"parallel", "spark_catalog"},
          "listing includes loaded catalogs only plus session, sorted and distinct");
    fixture.manager.reset();
    check(fixture.manager.list_catalogs() == std::vector<std::string>{"spark_catalog"}, "reset clears loaded cache");
    fixture.settings->v2_session_catalog_implementation = "extension";
    try { fixture.manager.catalog("spark_catalog"); throw std::runtime_error("unported session extension accepted"); }
    catch (const UnsupportedMetadataOperation &) {}
}
}
int main() {
    try { source_manager_states(); source_lookup_rules(); session_catalog_classification(); failure_and_cache_boundaries();
          std::cout << "Catalog lookup contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
