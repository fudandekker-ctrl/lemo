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
#include "lemo/catalyst/analysis/resolve_catalogs.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/keep_legacy_outputs.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
template<class Closure,class... Args> auto make_closure(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return Closure::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
class Plugin : public CatalogPlugin {
protected:
    using BaseGCArgs=std::tuple<std::string,int>;
    static BaseGCArgs prepare_base(){return {"spark_catalog",0};}
    Plugin(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept:CatalogPlugin(access),fields_(std::move(args)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {prepare_base()};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Plugin(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    int initializations()const{return fields_.get<1>();}
    void initialize(std::string name,CaseInsensitiveStringMap)const override{fields_.get<0>()=std::move(name);++fields_.get<1>();}
    std::string name()const override{return fields_.get<0>();}
private:mutable PlanningFields<std::string,int> fields_;
};
class Namespaces final : public Plugin, public SupportsNamespaces {
    struct GCArgs{BaseGCArgs base;std::tuple<int,std::vector<Namespace>,Properties,bool> fields;};friend struct lemo::catalyst::NodeFactory<Namespaces>;
    static GCArgs prepare(PlanningOwnerAccess &){return {prepare_base(),{0,std::vector<Namespace>{},Properties{{"comment","owned metadata"}},false}};}
public:
    Namespaces(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plugin(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Plugin::Trace(v);SupportsNamespaces::Trace(v);fields_.Trace(v);}
    int loads()const{return fields_.get<0>();}const std::vector<Namespace> &loaded()const{return fields_.get<1>();}
    void comment(std::string value)const{fields_.get<2>()["comment"]=std::move(value);}void fail(bool value)const{fields_.get<3>()=value;}
    std::vector<Namespace> list_namespaces()const override{return {};}
    std::vector<Namespace> list_namespaces(const Namespace &)const override{return {};}
    Properties load_namespace_metadata(const Namespace &ns)const override{
        ++fields_.get<0>();fields_.get<1>().push_back(ns);
        if(fields_.get<3>())throw std::runtime_error("metadata loader failed");
        if(ns==Namespace{"missing"})throw NoSuchNamespaceException(ns);return fields_.get<2>();
    }
    void create_namespace(const Namespace &,const Properties &)const override{throw std::logic_error("fixture DDL");}
    void alter_namespace(const Namespace &,const std::vector<std::shared_ptr<const NamespaceChange>> &)const override{throw std::logic_error("fixture DDL");}
    bool drop_namespace(const Namespace &,bool)const override{throw std::logic_error("fixture DDL");}
private:mutable PlanningFields<int,std::vector<Namespace>,Properties,bool> fields_;
};
class Session final : public SessionCatalog {
    using Views=std::vector<std::vector<std::string>>;
    struct GCArgs{BaseGCArgs base;std::tuple<std::string,Views,int> fields;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{"db1",Views{},0}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    void add_view(std::vector<std::string> name)const{auto &views=fields_.get<1>();if(std::find(views.begin(),views.end(),name)==views.end())views.push_back(std::move(name));}int temp_probes()const{return fields_.get<2>();}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &f)const override{f(name);fields_.get<0>()=name;}
    bool is_temp_view(const std::vector<std::string> &name)const override{++fields_.get<2>();const auto &views=fields_.get<1>();return std::find(views.begin(),views.end(),name)!=views.end();}
private:mutable PlanningFields<std::string,Views,int> fields_;
};
struct Fixture {
    PlanningBorrow<const Namespaces> catalog = make_node<Namespaces>();
    PlanningBorrow<const Session> session = make_node<Session>();
    PlanningBorrow<const CatalogManagerSettings> settings = make_node<CatalogManagerSettings>();
    PlanningBorrow<const CatalogManager> manager = make_node<CatalogManager>(catalog, session, settings);
    PlanningBorrow<const ResolveCatalogs> rule=make_node<ResolveCatalogs>(manager);
    template<class T> void add(const std::string &name, PlanningBorrow<const T> plugin) {
        settings->register_catalog(name,CatalogRegistration{make_closure<CatalogFactory>(std::tuple{plugin},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const T>> &captures)->PlanningBorrow<const CatalogPlugin>{return std::get<0>(captures);}),CaseInsensitiveStringMap{}});
    }
};
template<class T> auto expect(const Plan &plan) {
    auto typed = CurrentAccess::get().cast<const T>(plan); check(bool(typed), "unexpected resolved node type"); return typed;
}
template<class F> void unsupported(F action) {
    try { action(); throw std::runtime_error("unsupported variable path accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
}
void namespace_contract() {
    Fixture f;
    auto root = expect<ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{})));
    auto current = expect<ResolvedNamespace>(f.rule->apply(CurrentNamespace::instance()));
    check(root->name_space().empty() && current->name_space() == std::vector<std::string>{"db1"} && root->catalog() == f.catalog && !root->fast_equals(*current),
          "root namespace and CurrentNamespace are different source nodes");
    auto prod = make_node<Namespaces>(); f.add("prod", prod);
    auto explicit_ns = expect<ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"prod", "ns"}, false)));
    check(explicit_ns->catalog() == prod && explicit_ns->name_space() == std::vector<std::string>{"ns"} && prod->loads() == 0, "fetch false performs no metadata existence validation");
    auto fetched = expect<ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"prod", "ns"}, true)));
    check(fetched->metadata().at("comment") == "owned metadata" && prod->loaded().at(0) == std::vector<std::string>{"ns"}, "load metadata only through capability and explicit fetch flag");
    prod->comment("changed"); check(fetched->metadata().at("comment") == "owned metadata", "resolved metadata is an owned snapshot");
    auto explicit_root = expect<ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"prod"}, true)));
    check(explicit_root->catalog() == prod && explicit_root->name_space().empty(), "one-part namespace selects registered catalog root");
    auto fallback = expect<ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"unknown", "nested"})));
    check(fallback->catalog() == f.catalog && fallback->name_space() == std::vector<std::string>({"unknown", "nested"}), "only catalog-not-found falls back with all namespace parts");
    auto loaded = CurrentAccess::get().cast<const ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"owned"}, true)));
    f.catalog->comment("later mutation");
    check(loaded->metadata().at("comment") == "owned metadata" && loaded->clone()->fast_equals(*loaded), "namespace metadata is an owned snapshot and clones preserve it");
    StatisticsOptions stats; stats.cbo_enabled = true;
    check(loaded->resolved() && !loaded->analyzed() && loaded->output().empty() && loaded->stats(stats) == Statistics::dummy(), "resolved namespace uses direct dummy stats without accepting plan");
    auto plain = make_node<Plugin>(); f.add("plain", plain);
    auto no_capability = expect<ResolvedNamespace>(f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"plain", "ns"}, true)));
    check(no_capability->catalog() == plain && no_capability->metadata().empty(), "source metadata gate does not invent a missing-capability error");
    prod->fail(true);
    try { f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"prod", "ns"}, true)); throw std::logic_error("loader error swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "metadata loader failed", "loader failure propagated exactly"); }
    prod->fail(false);
    try { f.rule->apply(make_node<UnresolvedNamespace>(std::vector<std::string>{"prod", "missing"}, true)); throw std::runtime_error("missing namespace swallowed"); }
    catch (const NoSuchNamespaceException &) {}
    auto show_ns = f.rule->apply(make_node<ShowNamespaces>(make_node<UnresolvedNamespace>(std::vector<std::string>{}), std::nullopt));
    auto show_tables = f.rule->apply(make_node<ShowTables>(CurrentNamespace::instance(), std::nullopt));
    check(expect<ResolvedNamespace>(show_ns->children()[0])->name_space().empty() && expect<ResolvedNamespace>(show_tables->children()[0])->name_space() == std::vector<std::string>{"db1"}, "real command children retain root/current parser distinction");
    check(make_node<KeepLegacyOutputs>(true)->apply(show_tables)->output().at(0)->name() == "database", "catalog targets and output compatibility compose without execution");
}
void identifier_contract() {
    Fixture f; auto prod = make_node<Plugin>(); f.add("prod", prod);
    auto single = expect<ResolvedIdentifier>(f.rule->apply(make_node<UnresolvedIdentifier>(std::vector<std::string>{"prod"})));
    check(single->catalog() == f.catalog && single->identifier()->name() == "prod" && single->identifier()->name_space() == std::vector<std::string>{"db1"} && prod->initializations() == 0 && f.session->temp_probes() == 0,
          "single identifier is object, not catalog; allowTemp false does not consult temp views");
    auto qualified = expect<ResolvedIdentifier>(f.rule->apply(make_node<UnresolvedIdentifier>(std::vector<std::string>{"prod", "ns", "t"})));
    check(qualified->catalog() == prod && qualified->identifier()->name_space() == std::vector<std::string>{"ns"} && qualified->identifier()->name() == "t", "qualified identifier uses shared catalog locator");
    f.session->add_view({"global_temp", "t"});
    auto reserved = make_node<Plugin>(); f.add("global_temp", reserved);
    auto ordinary = expect<ResolvedIdentifier>(f.rule->apply(make_node<UnresolvedIdentifier>(std::vector<std::string>{"global_temp", "t"}, false)));
    check(ordinary->catalog() == f.catalog && reserved->initializations() == 0 && f.session->temp_probes() == 0, "global-temp prefix reservation differs from actual temporary-view match");
    auto temp = expect<ResolvedIdentifier>(f.rule->apply(make_node<UnresolvedIdentifier>(std::vector<std::string>{"global_temp", "t"}, true)));
    check(temp->catalog() == FakeSystemCatalog::instance() && temp->identifier()->name_space() == std::vector<std::string>{"global_temp"}, "allowTemp hit uses exact placeholder identity and original parts");
    auto miss = expect<ResolvedIdentifier>(f.rule->apply(make_node<UnresolvedIdentifier>(std::vector<std::string>{"no_temp"}, true)));
    check(miss->catalog() == f.catalog && f.session->temp_probes() == 2, "temp miss proceeds to ordinary catalog lookup");
    try { f.session->SessionCatalog::is_temp_view({"v"}); throw std::runtime_error("unbound temp metadata silently treated as absent"); }
    catch (const UnsupportedAnalysisPath &) {}
    check(!CurrentAccess::get().cast<const SupportsNamespaces>(FakeSystemCatalog::instance()), "placeholder has no namespace capability");
    try { f.rule->apply(make_node<UnresolvedIdentifier>(std::vector<std::string>{})); throw std::runtime_error("empty identifier became CurrentNamespace"); }
    catch (const std::invalid_argument &) {}
    auto marked = make_node<UnresolvedNamespace>(std::vector<std::string>{"prod"}, true); marked->set_analyzed();
    check(f.rule->apply(marked) == marked, "analyzed leaf bypasses resolution");
    auto parent = make_node<ShowTables>(make_node<UnresolvedIdentifier>(std::vector<std::string>{"missing"}, true), std::nullopt); parent->set_analyzed();
    const int probes = f.session->temp_probes(); check(f.rule->apply(parent) == parent && f.session->temp_probes() == probes, "analyzed parent skips whole subtree");
    for (const Plan &node : {Plan(single), Plan(temp)}) {
        check(node->resolved() && node->output().empty() && node->expressions().empty(), "resolved metadata leaves have no row output");
        for (bool cbo : {false, true}) { StatisticsOptions opts; opts.cbo_enabled = cbo; check(node->stats(opts).size_in_bytes == Statistics::dummy().size_in_bytes, "no-stats leaf bypasses estimation for either CBO mode"); }
        auto clone = node->clone(); check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code(), "catalog object and structural Identifier retained in copies");
    }
}
void variable_guard_and_descriptors() {
    Fixture f; auto prod = make_node<Plugin>(); f.add("prod", prod);
    auto name = make_node<UnresolvedIdentifier>(std::vector<std::string>{"prod", "v"}, true);
    auto literal = make_node<Literal>(duckdb::Value::INTEGER(1));
    auto value = make_node<DefaultValueExpression>(literal, "1");
    auto create = make_node<CreateVariable>(name, value, true); auto drop = make_node<DropVariable>(name, true);
    unsupported([&] { f.rule->apply(create); }); unsupported([&] { f.rule->apply(drop); });
    check(prod->initializations() == 0 && f.session->temp_probes() == 0 && !name->resolved(), "unsupported variable parent is rejected before generic child resolution");
    check(dynamic_cast<const SupportsSubquery *>(&*create) && create->expressions()[0] == value && !value->foldable() && value->data_type() == literal->data_type(), "permanent source default/subquery descriptors carry metadata, no evaluation");
    const auto v2_default = value->to_v2("DECLARE", "v");
    check(v2_default->get_sql() == "1" && v2_default->get_value()->value().GetValue<int32_t>() == 1 &&
        v2_default->get_value()->data_type().native_type == literal->data_type(), "source V2 metadata conversion retains the existing literal without evaluation");
    auto copied = expect<CreateVariable>(create->with_new_children({make_node<UnresolvedIdentifier>(std::vector<std::string>{"other"})}));
    check(copied->replace() && copied->default_expr() == value && value->original_sql() == "1", "variable child copy retains source flags and default identity");
    auto drop_copy = expect<DropVariable>(drop->clone()); check(drop_copy->if_exists(), "drop source payload retained");
    const auto again = value->to_v2("statement", "column");
    check(again != v2_default && again->equals(*v2_default) && again->hash_code() == v2_default->hash_code(), "each source conversion returns fresh value-equal metadata");
}
}

TEST(CatalystResolveCatalogs, NamespaceContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { namespace_contract(); });
}

TEST(CatalystResolveCatalogs, IdentifierContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { identifier_contract(); });
}

TEST(CatalystResolveCatalogs, VariableGuardAndDescriptors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { variable_guard_and_descriptors(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
