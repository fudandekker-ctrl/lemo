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
#include "cspark/catalyst/analysis/resolve_catalogs.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/keep_legacy_outputs.hpp"
#include "cspark/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/catalog/supports_namespaces.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
class Plugin : public virtual CatalogPlugin {
public:
    std::string catalog_name = "spark_catalog";
    int initializations = 0;
    void initialize(std::string name, CaseInsensitiveStringMap) override { catalog_name = std::move(name); ++initializations; }
    std::string name() const override { return catalog_name; }
};
class Namespaces final : public Plugin, public SupportsNamespaces {
public:
    mutable int loads = 0;
    mutable std::vector<Namespace> loaded;
    Properties properties{{"comment", "owned metadata"}};
    bool fail = false;
    std::vector<Namespace> list_namespaces() const override { return {}; }
    std::vector<Namespace> list_namespaces(const Namespace &) const override { return {}; }
    Properties load_namespace_metadata(const Namespace &ns) const override {
        ++loads; loaded.push_back(ns);
        if (fail) throw std::runtime_error("metadata loader failed");
        if (ns == Namespace{"missing"}) throw NoSuchNamespaceException(ns);
        return properties;
    }
    void create_namespace(const Namespace &, const Properties &) override { throw std::logic_error("fixture DDL"); }
    void alter_namespace(const Namespace &, const std::vector<std::shared_ptr<const NamespaceChange>> &) override { throw std::logic_error("fixture DDL"); }
    bool drop_namespace(const Namespace &, bool) override { throw std::logic_error("fixture DDL"); }
};
class Session final : public SessionCatalog {
public:
    std::string db = "db1";
    std::set<std::vector<std::string>> temporary_views;
    mutable int temp_probes = 0;
    std::string get_current_database() const override { return db; }
    void set_current_database(const std::string &name) override { db = name; }
    void set_current_database_with_name_check(const std::string &name, const std::function<void(const std::string &)> &f) override { f(name); db = name; }
    bool is_temp_view(const std::vector<std::string> &name) const override { ++temp_probes; return temporary_views.count(name); }
};
struct Fixture {
    std::shared_ptr<Namespaces> catalog = std::make_shared<Namespaces>();
    std::shared_ptr<Session> session = std::make_shared<Session>();
    std::shared_ptr<CatalogManagerSettings> settings = std::make_shared<CatalogManagerSettings>();
    std::shared_ptr<CatalogManager> manager = std::make_shared<CatalogManager>(catalog, session, settings);
    ResolveCatalogs rule{manager};
    template<class T> void add(const std::string &name, std::shared_ptr<T> plugin) {
        settings->registrations.emplace(name, CatalogRegistration{[plugin] { return plugin; }, CaseInsensitiveStringMap{}});
    }
};
template<class T> auto expect(const Plan &plan) {
    auto typed = std::dynamic_pointer_cast<const T>(plan); check(bool(typed), "unexpected resolved node type"); return typed;
}
template<class F> void unsupported(F action) {
    try { action(); throw std::runtime_error("unsupported variable path accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
}
void namespace_contract() {
    Fixture f;
    auto root = expect<ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{})));
    auto current = expect<ResolvedNamespace>(f.rule.apply(CurrentNamespace::instance()));
    check(root->name_space().empty() && current->name_space() == std::vector<std::string>{"db1"} && root->catalog() == f.catalog && !root->fast_equals(*current),
          "root namespace and CurrentNamespace are different source nodes");
    auto prod = std::make_shared<Namespaces>(); f.add("prod", prod);
    auto explicit_ns = expect<ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"prod", "ns"}, false)));
    check(explicit_ns->catalog() == prod && explicit_ns->name_space() == std::vector<std::string>{"ns"} && prod->loads == 0, "fetch false performs no metadata existence validation");
    auto fetched = expect<ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"prod", "ns"}, true)));
    check(fetched->metadata().at("comment") == "owned metadata" && prod->loaded.back() == std::vector<std::string>{"ns"}, "load metadata only through capability and explicit fetch flag");
    prod->properties["comment"] = "changed"; check(fetched->metadata().at("comment") == "owned metadata", "resolved metadata is an owned snapshot");
    auto explicit_root = expect<ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"prod"}, true)));
    check(explicit_root->catalog() == prod && explicit_root->name_space().empty(), "one-part namespace selects registered catalog root");
    auto fallback = expect<ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"unknown", "nested"})));
    check(fallback->catalog() == f.catalog && fallback->name_space() == std::vector<std::string>({"unknown", "nested"}), "only catalog-not-found falls back with all namespace parts");
    auto loaded = std::dynamic_pointer_cast<const ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"owned"}, true)));
    f.catalog->properties["comment"] = "later mutation";
    check(loaded->metadata().at("comment") == "owned metadata" && loaded->clone()->fast_equals(*loaded), "namespace metadata is an owned snapshot and clones preserve it");
    StatisticsOptions stats; stats.cbo_enabled = true;
    check(loaded->resolved() && !loaded->analyzed() && loaded->output().empty() && loaded->stats(stats) == Statistics::dummy(), "resolved namespace uses direct dummy stats without accepting plan");
    auto plain = std::make_shared<Plugin>(); f.add("plain", plain);
    auto no_capability = expect<ResolvedNamespace>(f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"plain", "ns"}, true)));
    check(no_capability->catalog() == plain && no_capability->metadata().empty(), "source metadata gate does not invent a missing-capability error");
    prod->fail = true;
    try { f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"prod", "ns"}, true)); throw std::logic_error("loader error swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "metadata loader failed", "loader failure propagated exactly"); }
    prod->fail = false;
    try { f.rule.apply(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"prod", "missing"}, true)); throw std::runtime_error("missing namespace swallowed"); }
    catch (const NoSuchNamespaceException &) {}
    auto show_ns = f.rule.apply(std::make_shared<ShowNamespaces>(std::make_shared<UnresolvedNamespace>(std::vector<std::string>{}), std::nullopt));
    auto show_tables = f.rule.apply(std::make_shared<ShowTables>(CurrentNamespace::instance(), std::nullopt));
    check(expect<ResolvedNamespace>(show_ns->children()[0])->name_space().empty() && expect<ResolvedNamespace>(show_tables->children()[0])->name_space() == std::vector<std::string>{"db1"}, "real command children retain root/current parser distinction");
    check(KeepLegacyOutputs(true).apply(show_tables)->output()[0]->name() == "database", "catalog targets and output compatibility compose without execution");
}
void identifier_contract() {
    Fixture f; auto prod = std::make_shared<Plugin>(); f.add("prod", prod);
    auto single = expect<ResolvedIdentifier>(f.rule.apply(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"prod"})));
    check(single->catalog() == f.catalog && single->identifier()->name() == "prod" && single->identifier()->name_space() == std::vector<std::string>{"db1"} && prod->initializations == 0 && f.session->temp_probes == 0,
          "single identifier is object, not catalog; allowTemp false does not consult temp views");
    auto qualified = expect<ResolvedIdentifier>(f.rule.apply(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"prod", "ns", "t"})));
    check(qualified->catalog() == prod && qualified->identifier()->name_space() == std::vector<std::string>{"ns"} && qualified->identifier()->name() == "t", "qualified identifier uses shared catalog locator");
    f.session->temporary_views.insert({"global_temp", "t"});
    auto reserved = std::make_shared<Plugin>(); f.add("global_temp", reserved);
    auto ordinary = expect<ResolvedIdentifier>(f.rule.apply(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"global_temp", "t"}, false)));
    check(ordinary->catalog() == f.catalog && reserved->initializations == 0 && f.session->temp_probes == 0, "global-temp prefix reservation differs from actual temporary-view match");
    auto temp = expect<ResolvedIdentifier>(f.rule.apply(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"global_temp", "t"}, true)));
    check(temp->catalog() == FakeSystemCatalog::instance() && temp->identifier()->name_space() == std::vector<std::string>{"global_temp"}, "allowTemp hit uses exact placeholder identity and original parts");
    auto miss = expect<ResolvedIdentifier>(f.rule.apply(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"no_temp"}, true)));
    check(miss->catalog() == f.catalog && f.session->temp_probes == 2, "temp miss proceeds to ordinary catalog lookup");
    try { f.session->SessionCatalog::is_temp_view({"v"}); throw std::runtime_error("unbound temp metadata silently treated as absent"); }
    catch (const UnsupportedAnalysisPath &) {}
    check(!std::dynamic_pointer_cast<SupportsNamespaces>(FakeSystemCatalog::instance()), "placeholder has no namespace capability");
    try { f.rule.apply(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{})); throw std::runtime_error("empty identifier became CurrentNamespace"); }
    catch (const std::invalid_argument &) {}
    auto marked = std::make_shared<UnresolvedNamespace>(std::vector<std::string>{"prod"}, true); marked->set_analyzed();
    check(f.rule.apply(marked) == marked, "analyzed leaf bypasses resolution");
    auto parent = std::make_shared<ShowTables>(std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"missing"}, true), std::nullopt); parent->set_analyzed();
    const int probes = f.session->temp_probes; check(f.rule.apply(parent) == parent && f.session->temp_probes == probes, "analyzed parent skips whole subtree");
    for (const Plan &node : {Plan(single), Plan(temp)}) {
        check(node->resolved() && node->output().empty() && node->expressions().empty(), "resolved metadata leaves have no row output");
        for (bool cbo : {false, true}) { StatisticsOptions opts; opts.cbo_enabled = cbo; check(node->stats(opts).size_in_bytes == Statistics::dummy().size_in_bytes, "no-stats leaf bypasses estimation for either CBO mode"); }
        auto clone = node->clone(); check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code(), "catalog object and structural Identifier retained in copies");
    }
}
void variable_guard_and_descriptors() {
    Fixture f; auto prod = std::make_shared<Plugin>(); f.add("prod", prod);
    auto name = std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"prod", "v"}, true);
    auto literal = std::make_shared<Literal>(duckdb::Value::INTEGER(1));
    auto value = std::make_shared<DefaultValueExpression>(literal, "1");
    auto create = std::make_shared<CreateVariable>(name, value, true); auto drop = std::make_shared<DropVariable>(name, true);
    unsupported([&] { f.rule.apply(create); }); unsupported([&] { f.rule.apply(drop); });
    check(prod->initializations == 0 && f.session->temp_probes == 0 && !name->resolved(), "unsupported variable parent is rejected before generic child resolution");
    check(dynamic_cast<const SupportsSubquery *>(create.get()) && create->expressions()[0] == value && !value->foldable() && value->data_type() == literal->data_type(), "permanent source default/subquery descriptors carry metadata, no evaluation");
    try { value->to_v2("DECLARE", "v"); throw std::runtime_error("unported V2 default conversion accepted"); }
    catch (const std::logic_error &) {}
    auto copied = expect<CreateVariable>(create->with_new_children({std::make_shared<UnresolvedIdentifier>(std::vector<std::string>{"other"})}));
    check(copied->replace() && copied->default_expr() == value && value->original_sql() == "1", "variable child copy retains source flags and default identity");
    auto drop_copy = expect<DropVariable>(drop->clone()); check(drop_copy->if_exists(), "drop source payload retained");
    try { value->to_v2("statement", "column"); throw std::runtime_error("unported V2 default accepted"); } catch (const std::logic_error &) {}
}
}
int main() {
    try { namespace_contract(); identifier_contract(); variable_guard_and_descriptors(); std::cout << "ResolveCatalogs contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
