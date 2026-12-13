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
#include "lemo/catalyst/analysis/resolver/metadata_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/bridged_relation_metadata_provider.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Closure,class... Args> auto make_closure(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return Closure::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Plugin final : public CatalogPlugin {
    struct GCArgs{std::tuple<std::string> fields;};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {{std::string{}}};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string name,CaseInsensitiveStringMap)const override{fields_.get<0>()=std::move(name);}
    std::string name()const override{return fields_.get<0>();}
private:mutable PlanningFields<std::string> fields_;
};
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<std::string> fields;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{std::string("default")}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check_name)const override{check_name(name);fields_.get<0>()=name;}
private:mutable PlanningFields<std::string> fields_;
};
struct Fixture {
    PlanningBorrow<const Plugin> plugin=make_node<Plugin>();
    PlanningBorrow<const Session> session=make_node<Session>();
    PlanningBorrow<const CatalogManagerSettings> settings=make_node<CatalogManagerSettings>();
    PlanningBorrow<const CatalogManager> catalog;
    Fixture(){
        plugin->initialize("spark_catalog",CaseInsensitiveStringMap{});
        settings->register_catalog("prod",CatalogRegistration{make_closure<CatalogFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &)->PlanningBorrow<const CatalogPlugin>{return make_node<Plugin>();}),CaseInsensitiveStringMap{}});
        catalog=make_node<CatalogManager>(plugin,session,settings);
    }
};
auto comparator() { return NameScopeSettings{}.name_comparator; }
auto relation(std::vector<std::string> parts, std::string option = "one", bool streaming = false) {
    return make_node<UnresolvedRelation>(std::move(parts), CaseInsensitiveStringMap{{{"OPT", std::move(option)}}}, streaming);
}
class LookupFixture final : public RelationResolution {
    struct GCArgs{BaseGCArgs base;std::tuple<std::vector<std::string>,std::optional<cppgc::Member<const LogicalPlan>>,bool> fields;};friend struct lemo::catalyst::NodeFactory<LookupFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog){return {prepare_base(access,catalog,comparator()),{std::vector<std::string>{},std::nullopt,false}};}
public:
    LookupFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RelationResolution(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RelationResolution::Trace(v);fields_.Trace(v);}
    std::optional<Plan> resolve_relation(const PlanningBorrow<const UnresolvedRelation> &input,std::optional<TimeTravelSpec>)const override{
        fields_.get<0>().push_back(input->table_name());if(fields_.get<2>())throw std::domain_error("native metadata lookup failed");
        auto access=CurrentAccess::get();return FieldRead<std::optional<cppgc::Member<const LogicalPlan>>>::read(access,fields_.get<1>());
    }
    const std::vector<std::string> &calls()const{return fields_.get<0>();}void clear_calls()const{fields_.get<0>().clear();}
    void result(Plan value)const{auto access=CurrentAccess::get();fields_.get<1>()=access.member(value);}
    void throw_error(bool value)const{fields_.get<2>()=value;}
private:mutable PlanningFields<std::vector<std::string>,std::optional<cppgc::Member<const LogicalPlan>>,bool> fields_;
};
class Extension final : public ResolverExtension {
    struct GCArgs{std::tuple<bool,size_t> fields;};friend struct lemo::catalyst::NodeFactory<Extension>;static GCArgs prepare(PlanningOwnerAccess &,bool use_resolver=false){return {{use_resolver,0}};}
public:
    Extension(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ResolverExtension(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ResolverExtension::Trace(v);fields_.Trace(v);}
    std::string name()const override{return "metadata-fixture";}
    std::optional<Plan> resolve_operator(const Plan &input,const LogicalPlanResolver &resolver)const override{++fields_.get<1>();if(fields_.get<0>())return resolver.resolve(input);return make_node<OneRowRelation>();}
    size_t calls()const{return fields_.get<1>();}
private:mutable PlanningFields<bool,size_t> fields_;
};
void bridge_identity_and_refresh() {
    Fixture fixture;
    auto resolution=make_node<RelationResolution>(fixture.catalog, comparator());
    auto input = relation({"t"});
    auto bridge = make_node<AnalyzerBridgeState>();
    Plan metadata = make_node<OneRowRelation>();
    bridge->insert_or_assign(input, metadata);
    auto provider=make_node<BridgedRelationMetadataProvider>(fixture.catalog, resolution, bridge);
    auto qualified = make_node<UnresolvedRelation>(std::vector<std::string>{"spark_catalog", "default", "t"},
        CaseInsensitiveStringMap{{{"opt", "one"}}});
    auto id = provider->relation_id_from_unresolved_relation(input);
    check(id.multipart_identifier == std::vector<std::string>{"spark_catalog", "default", "t"} &&
          id == provider->relation_id_from_unresolved_relation(qualified) &&
          id.hash_code() == provider->relation_id_from_unresolved_relation(qualified).hash_code(),
          "relation ID canonicalizes catalog/namespace/name while retaining normalized options");
    check(provider->get_relation_with_resolved_metadata(qualified) == metadata,
          "bridge lookup uses canonical relation identity rather than raw LP spelling");
    check(!provider->get_relation_with_resolved_metadata(relation({"t"}, "two")) &&
          !provider->get_relation_with_resolved_metadata(relation({"t"}, "one", true)),
          "options and streaming mismatches never reuse bridge entry");
    AnalysisContext::ViewMetadata view;
    view.catalog_and_namespace = {"prod", "view_db"};
    AnalysisContext::with_analysis_context(view, 10, [&] {
        check(!provider->get_relation_with_resolved_metadata(input), "new view identity is absent before bridge refresh");
        provider->resolve(input);
        check(provider->get_relation_with_resolved_metadata(input) == metadata &&
              provider->relation_id_from_unresolved_relation(input).multipart_identifier ==
                  std::vector<std::string>{"prod", "view_db", "t"}, "resolve refreshes expanded bridge identity in current context");
        check(resolution->expand_identifier({"other_db", "t"}) == std::vector<std::string>{"prod", "other_db", "t"} &&
              resolution->expand_identifier({"prod", "explicit_db", "t"}) == std::vector<std::string>{"prod", "explicit_db", "t"},
              "view expansion prepends saved catalog only when first part is not a registered catalog");
        auto temp = view; temp.referred_temp_view_names = {{"TEMP"}};
        AnalysisContext::with_analysis_context(temp, 10, [&] {
            check(resolution->expand_identifier({"temp"}) == std::vector<std::string>{"temp"},
                  "recorded temporary view name bypasses saved catalog prefix");
        });
    });
    check(provider->get_relation_with_resolved_metadata(input) == metadata,
          "refresh does not clear previously expanded IDs and original context is restored");
    bridge->insert_or_assign(relation({"null_value"}), Plan{});
    provider->resolve(input);
    check(!provider->get_relation_with_resolved_metadata(relation({"null_value"})), "source Option(null) is a miss");
}
void traversal_and_optional_fallback() {
    Fixture fixture;
    auto native=make_node<LookupFixture>(fixture.catalog);
    native->result(make_node<OneRowRelation>());
    auto provider=make_node<MetadataResolver>(fixture.catalog, native);
    auto inside_with = make_node<UnresolvedWith>(relation({"body"}),
        UnresolvedWith::Relations{{"d", make_node<SubqueryAlias>("d", relation({"definition"}))}});
    auto filter = make_node<Filter>(make_node<Exists>(relation({"inside_expr"})), relation({"right"}));
    provider->resolve(make_node<Union>(LogicalPlan::Children{relation({"left"}), inside_with, filter}));
    check(native->calls() == std::vector<std::string>{"inside_expr", "right", "definition", "body", "left"},
          "source LIFO traversal visits expressions, inner CTE definitions and ordinary children in exact push order");
    auto repeated = relation({"once"});
    native->clear_calls();
    provider->resolve(make_node<Union>(LogicalPlan::Children{repeated, relation({"spark_catalog", "default", "once"})}));
    check(native->calls().size() == 1, "successful metadata caches by canonical ID across spelling variants");
    auto missing=make_node<LookupFixture>(fixture.catalog);
    auto miss=make_node<MetadataResolver>(fixture.catalog, missing);
    miss->resolve(make_node<Union>(LogicalPlan::Children{repeated, repeated}));
    check(missing->calls().size() == 2 && !miss->get_relation_with_resolved_metadata(repeated), "unresolved misses are not negatively cached");
    auto extension = make_node<Extension>();
    auto extended=make_node<MetadataResolver>(fixture.catalog, missing, Resolver::Extensions{extension});
    extended->resolve(repeated);
    check(extension->calls() == 1 && extended->get_relation_with_resolved_metadata(repeated).has_value(),
          "only actual None result permits metadata extension fallback");
    auto prohibited = make_node<Extension>(true);
    auto forbidden=make_node<MetadataResolver>(fixture.catalog, missing, Resolver::Extensions{prohibited});
    try { forbidden->resolve(repeated); throw std::runtime_error("extension invoked ordinary analysis during metadata traversal"); }
    catch (const CatalystInternalError &error) { check(error.condition == "INTERNAL_ERROR", "ProhibitedResolver rejects traversal reentry"); }
    auto failing=make_node<LookupFixture>(fixture.catalog); failing->throw_error(true);
    auto fallback = make_node<Extension>();
    auto failure=make_node<MetadataResolver>(fixture.catalog, failing, Resolver::Extensions{fallback});
    try { failure->resolve(repeated); throw std::runtime_error("real metadata failure was hidden"); }
    catch (const std::domain_error &) {}
    check(fallback->calls() == 0, "lookup exceptions never become extension-not-applicable");
}
void resolver_entry() {
    Fixture fixture;
    auto attribute = make_node<AttributeReference>("x", duckdb::LogicalType::INTEGER);
    Plan metadata = make_node<SubqueryAlias>("t", make_node<LocalRelation>(LogicalPlan::Attributes{attribute}));
    auto input = relation({"t"});
    auto bridge = make_node<AnalyzerBridgeState>();
    bridge->insert_or_assign(input, metadata);
    auto name = make_node<UnresolvedAttribute>(std::vector<std::string>{"t", "x"});
    auto plan = make_node<Project>(Project::ProjectList{name}, input);
    auto resolver=make_node<Resolver>(fixture.catalog);
    auto resolved = resolver->lookup_metadata_and_resolve(plan, bridge);
    check(resolved->resolved() && resolved->output().at(0)->expr_id() == attribute->expr_id(),
          "actual metadata entry installs bridge then resolves operator and attribute identities");
    make_node<ResolutionValidator>()->validate_plan(resolved);
    auto local_definition = make_node<SubqueryAlias>("t", make_node<Project>(Project::ProjectList{
        make_node<Alias>(make_node<Literal>(duckdb::Value::INTEGER(7)), "x")}, make_node<OneRowRelation>()));
    auto with = make_node<UnresolvedWith>(plan, UnresolvedWith::Relations{{"t", local_definition}});
    auto cte_first=make_node<Resolver>(fixture.catalog);
    auto with_result = CurrentAccess::get().cast<const WithCTE>(cte_first->lookup_metadata_and_resolve(with, bridge));
    auto with_project = CurrentAccess::get().cast<const Project>(with_result->plan());
    auto with_alias = CurrentAccess::get().cast<const SubqueryAlias>(with_project->child());
    auto reference = CurrentAccess::get().cast<const CTERelationRef>(with_alias->child());
    check(reference && reference->cte_id() == with_result->cte_defs().at(0)->id() &&
          with_result->output().at(0)->expr_id() != attribute->expr_id(),
          "visible CTE takes precedence over an available bridge relation with the same name");
    make_node<ResolutionValidator>()->validate_plan(with_result);
    auto empty_bridge=make_node<Resolver>(fixture.catalog);
    try { empty_bridge->lookup_metadata_and_resolve(plan, make_node<AnalyzerBridgeState>());
          throw std::runtime_error("missing bridge relation was accepted"); }
    catch (const AnalysisException &error) { check(error.condition == "TABLE_OR_VIEW_NOT_FOUND" && error.sql_state == "42P01", "bridge miss does not fall back to native catalog lookup"); }
    auto default_empty=make_node<Resolver>(fixture.catalog);
    check(default_empty->lookup_metadata_and_resolve(make_node<OneRowRelation>())->resolved(),
          "default metadata traversal handles relation-free plan before ordinary resolution");
    auto default_relation=make_node<Resolver>(fixture.catalog);
    try { default_relation->lookup_metadata_and_resolve(plan); throw std::runtime_error("unported native relation lookup accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
}
}

TEST(RelationMetadata, BridgeIdentityAndRefresh) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        AnalysisContext::with_new_analysis_context([] { bridge_identity_and_refresh(); });
    });
}

TEST(RelationMetadata, TraversalAndOptionalFallback) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        AnalysisContext::with_new_analysis_context([] { traversal_and_optional_fallback(); });
    });
}

TEST(RelationMetadata, ResolverEntry) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        AnalysisContext::with_new_analysis_context([] { resolver_entry(); });
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
