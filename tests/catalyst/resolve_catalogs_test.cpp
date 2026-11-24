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
namespace resolve_catalogs_fixture { struct NameLess {bool operator()(const std::vector<std::string> &a,const std::vector<std::string> &b) const {return a<b;}}; }
namespace cspark::catalyst {template<> struct PlanningNativePolicy<resolve_catalogs_fixture::NameLess>:std::true_type {};}
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
class Plugin : public CatalogPlugin {
protected:
    using BaseGCArgs=std::tuple<std::string,int>;
    static BaseGCArgs prepare_base(){return {"spark_catalog",0};}
    Plugin(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept:CatalogPlugin(access),fields_(std::move(args)){}
private:
    struct GCArgs{BaseGCArgs base;};friend struct cspark::catalyst::NodeFactory<Plugin>;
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
    struct GCArgs{BaseGCArgs base;std::tuple<int,std::vector<Namespace>,Properties,bool> fields;};friend struct cspark::catalyst::NodeFactory<Namespaces>;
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
    using Views=std::set<std::vector<std::string>,resolve_catalogs_fixture::NameLess>;
    struct GCArgs{BaseGCArgs base;std::tuple<std::string,Views,int> fields;};friend struct cspark::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{"db1",Views{},0}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    void add_view(std::vector<std::string> name)const{fields_.get<1>().insert(std::move(name));}int temp_probes()const{return fields_.get<2>();}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &f)const override{f(name);fields_.get<0>()=name;}
    bool is_temp_view(const std::vector<std::string> &name)const override{++fields_.get<2>();return fields_.get<1>().count(name);}
private:mutable PlanningFields<std::string,Views,int> fields_;
};
struct Fixture {
    PlanningBorrow<const Namespaces> catalog = NodeFactory<Namespaces>::make(CurrentAccess::get());
    PlanningBorrow<const Session> session = NodeFactory<Session>::make(CurrentAccess::get());
    PlanningBorrow<const CatalogManagerSettings> settings = NodeFactory<CatalogManagerSettings>::make(CurrentAccess::get());
    PlanningBorrow<const CatalogManager> manager = NodeFactory<CatalogManager>::make(CurrentAccess::get(), catalog, session, settings);
    PlanningBorrow<const ResolveCatalogs> rule=NodeFactory<ResolveCatalogs>::make(CurrentAccess::get(),manager);
    template<class T> void add(const std::string &name, PlanningBorrow<const T> plugin) {
        settings->register_catalog(name,CatalogRegistration{CatalogFactory::make(CurrentAccess::get(),std::tuple{plugin},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const T>> &captures)->PlanningBorrow<const CatalogPlugin>{return std::get<0>(captures);}),CaseInsensitiveStringMap{}});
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
    auto root = expect<ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{})));
    auto current = expect<ResolvedNamespace>(f.rule->apply(CurrentNamespace::instance()));
    check(root->name_space().empty() && current->name_space() == std::vector<std::string>{"db1"} && root->catalog() == f.catalog && !root->fast_equals(*current),
          "root namespace and CurrentNamespace are different source nodes");
    auto prod = NodeFactory<Namespaces>::make(CurrentAccess::get()); f.add("prod", prod);
    auto explicit_ns = expect<ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "ns"}, false)));
    check(explicit_ns->catalog() == prod && explicit_ns->name_space() == std::vector<std::string>{"ns"} && prod->loads() == 0, "fetch false performs no metadata existence validation");
    auto fetched = expect<ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "ns"}, true)));
    check(fetched->metadata().at("comment") == "owned metadata" && prod->loaded().back() == std::vector<std::string>{"ns"}, "load metadata only through capability and explicit fetch flag");
    prod->comment("changed"); check(fetched->metadata().at("comment") == "owned metadata", "resolved metadata is an owned snapshot");
    auto explicit_root = expect<ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"prod"}, true)));
    check(explicit_root->catalog() == prod && explicit_root->name_space().empty(), "one-part namespace selects registered catalog root");
    auto fallback = expect<ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"unknown", "nested"})));
    check(fallback->catalog() == f.catalog && fallback->name_space() == std::vector<std::string>({"unknown", "nested"}), "only catalog-not-found falls back with all namespace parts");
    auto loaded = CurrentAccess::get().cast<const ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"owned"}, true)));
    f.catalog->comment("later mutation");
    check(loaded->metadata().at("comment") == "owned metadata" && loaded->clone()->fast_equals(*loaded), "namespace metadata is an owned snapshot and clones preserve it");
    StatisticsOptions stats; stats.cbo_enabled = true;
    check(loaded->resolved() && !loaded->analyzed() && loaded->output().empty() && loaded->stats(stats) == Statistics::dummy(), "resolved namespace uses direct dummy stats without accepting plan");
    auto plain = NodeFactory<Plugin>::make(CurrentAccess::get()); f.add("plain", plain);
    auto no_capability = expect<ResolvedNamespace>(f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"plain", "ns"}, true)));
    check(no_capability->catalog() == plain && no_capability->metadata().empty(), "source metadata gate does not invent a missing-capability error");
    prod->fail(true);
    try { f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "ns"}, true)); throw std::logic_error("loader error swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "metadata loader failed", "loader failure propagated exactly"); }
    prod->fail(false);
    try { f.rule->apply(NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "missing"}, true)); throw std::runtime_error("missing namespace swallowed"); }
    catch (const NoSuchNamespaceException &) {}
    auto show_ns = f.rule->apply(NodeFactory<ShowNamespaces>::make(CurrentAccess::get(), NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{}), std::nullopt));
    auto show_tables = f.rule->apply(NodeFactory<ShowTables>::make(CurrentAccess::get(), CurrentNamespace::instance(), std::nullopt));
    check(expect<ResolvedNamespace>(show_ns->children()[0])->name_space().empty() && expect<ResolvedNamespace>(show_tables->children()[0])->name_space() == std::vector<std::string>{"db1"}, "real command children retain root/current parser distinction");
    check(NodeFactory<KeepLegacyOutputs>::make(CurrentAccess::get(),true)->apply(show_tables)->output()[0]->name() == "database", "catalog targets and output compatibility compose without execution");
}
void identifier_contract() {
    Fixture f; auto prod = NodeFactory<Plugin>::make(CurrentAccess::get()); f.add("prod", prod);
    auto single = expect<ResolvedIdentifier>(f.rule->apply(NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"prod"})));
    check(single->catalog() == f.catalog && single->identifier()->name() == "prod" && single->identifier()->name_space() == std::vector<std::string>{"db1"} && prod->initializations() == 0 && f.session->temp_probes() == 0,
          "single identifier is object, not catalog; allowTemp false does not consult temp views");
    auto qualified = expect<ResolvedIdentifier>(f.rule->apply(NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "ns", "t"})));
    check(qualified->catalog() == prod && qualified->identifier()->name_space() == std::vector<std::string>{"ns"} && qualified->identifier()->name() == "t", "qualified identifier uses shared catalog locator");
    f.session->add_view({"global_temp", "t"});
    auto reserved = NodeFactory<Plugin>::make(CurrentAccess::get()); f.add("global_temp", reserved);
    auto ordinary = expect<ResolvedIdentifier>(f.rule->apply(NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"global_temp", "t"}, false)));
    check(ordinary->catalog() == f.catalog && reserved->initializations() == 0 && f.session->temp_probes() == 0, "global-temp prefix reservation differs from actual temporary-view match");
    auto temp = expect<ResolvedIdentifier>(f.rule->apply(NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"global_temp", "t"}, true)));
    check(temp->catalog() == FakeSystemCatalog::instance() && temp->identifier()->name_space() == std::vector<std::string>{"global_temp"}, "allowTemp hit uses exact placeholder identity and original parts");
    auto miss = expect<ResolvedIdentifier>(f.rule->apply(NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"no_temp"}, true)));
    check(miss->catalog() == f.catalog && f.session->temp_probes() == 2, "temp miss proceeds to ordinary catalog lookup");
    try { f.session->SessionCatalog::is_temp_view({"v"}); throw std::runtime_error("unbound temp metadata silently treated as absent"); }
    catch (const UnsupportedAnalysisPath &) {}
    check(!CurrentAccess::get().cast<const SupportsNamespaces>(FakeSystemCatalog::instance()), "placeholder has no namespace capability");
    try { f.rule->apply(NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{})); throw std::runtime_error("empty identifier became CurrentNamespace"); }
    catch (const std::invalid_argument &) {}
    auto marked = NodeFactory<UnresolvedNamespace>::make(CurrentAccess::get(), std::vector<std::string>{"prod"}, true); marked->set_analyzed();
    check(f.rule->apply(marked) == marked, "analyzed leaf bypasses resolution");
    auto parent = NodeFactory<ShowTables>::make(CurrentAccess::get(), NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"missing"}, true), std::nullopt); parent->set_analyzed();
    const int probes = f.session->temp_probes(); check(f.rule->apply(parent) == parent && f.session->temp_probes() == probes, "analyzed parent skips whole subtree");
    for (const Plan &node : {Plan(single), Plan(temp)}) {
        check(node->resolved() && node->output().empty() && node->expressions().empty(), "resolved metadata leaves have no row output");
        for (bool cbo : {false, true}) { StatisticsOptions opts; opts.cbo_enabled = cbo; check(node->stats(opts).size_in_bytes == Statistics::dummy().size_in_bytes, "no-stats leaf bypasses estimation for either CBO mode"); }
        auto clone = node->clone(); check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code(), "catalog object and structural Identifier retained in copies");
    }
}
void variable_guard_and_descriptors() {
    Fixture f; auto prod = NodeFactory<Plugin>::make(CurrentAccess::get()); f.add("prod", prod);
    auto name = NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "v"}, true);
    auto literal = NodeFactory<Literal>::make(CurrentAccess::get(), duckdb::Value::INTEGER(1));
    auto value = NodeFactory<DefaultValueExpression>::make(CurrentAccess::get(), literal, "1");
    auto create = NodeFactory<CreateVariable>::make(CurrentAccess::get(), name, value, true); auto drop = NodeFactory<DropVariable>::make(CurrentAccess::get(), name, true);
    unsupported([&] { f.rule->apply(create); }); unsupported([&] { f.rule->apply(drop); });
    check(prod->initializations() == 0 && f.session->temp_probes() == 0 && !name->resolved(), "unsupported variable parent is rejected before generic child resolution");
    check(dynamic_cast<const SupportsSubquery *>(&*create) && create->expressions()[0] == value && !value->foldable() && value->data_type() == literal->data_type(), "permanent source default/subquery descriptors carry metadata, no evaluation");
    try { value->to_v2("DECLARE", "v"); throw std::runtime_error("unported V2 default conversion accepted"); }
    catch (const std::logic_error &) {}
    auto copied = expect<CreateVariable>(create->with_new_children({NodeFactory<UnresolvedIdentifier>::make(CurrentAccess::get(), std::vector<std::string>{"other"})}));
    check(copied->replace() && copied->default_expr() == value && value->original_sql() == "1", "variable child copy retains source flags and default identity");
    auto drop_copy = expect<DropVariable>(drop->clone()); check(drop_copy->if_exists(), "drop source payload retained");
    try { value->to_v2("statement", "column"); throw std::runtime_error("unported V2 default accepted"); } catch (const std::logic_error &) {}
}
}
int main() {
    try { cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){namespace_contract(); identifier_contract(); variable_guard_and_descriptors();}); std::cout << "ResolveCatalogs contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
