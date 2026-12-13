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
#include "lemo/catalyst/analysis/resolve_relations.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/catalog/table_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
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
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
    std::optional<PlanningBorrow<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(const std::vector<std::string> &)const override{return {};}
    std::optional<CatalogTable> lookup_persistent_view(const TableIdentifier &requested) const override {
        if (requested.table != "persistent_view" && requested.table != "different_view") return {};
        return CatalogTable(TableIdentifier("persistent_view", "ns", "spark_catalog"), CatalogTableType::VIEW,
            CatalogStorageFormat{}, PlanSchema{{{"saved_id", duckdb::LogicalType::INTEGER, false, {}, {}}}},
            {}, {}, {}, "owner", 0, 0, "",
            {{"view.catalogAndNamespace.numParts", "2"}, {"view.catalogAndNamespace.part.0", "prod"},
                {"view.catalogAndNamespace.part.1", "saved"}, {"view.schemaMode", "TYPE EVOLUTION"},
                {"view.query.out.numCols", "1"}, {"view.query.out.col.0", "id"}}, {},
            "SELECT * FROM dependency", {}, {}, {}, false, true, {}, "SELECT * FROM dependency");
    }
};
class Data final : public Table {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Data>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Data(PlanningOwnerAccess &access,GCArgs &&)noexcept:Table(access){}
    std::string name()const override{return "source.table";}
    PlanSchema schema()const override{throw std::logic_error("use columns");}
    std::vector<Column::Ptr> columns()const override{auto access=CurrentAccess::get();return {Column::create(access,"id",AnnotatedType(duckdb::LogicalType::INTEGER),false)};}
    std::set<TableCapability> capabilities()const override{return {TableCapability::BATCH_READ};}
};
class Tables final : public CatalogPlugin,public TableCatalog {
    struct GCArgs{std::tuple<std::string,cppgc::Member<const Table>,int,bool,bool> fields;};friend struct lemo::catalyst::NodeFactory<Tables>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto data=NodeFactory<Data>::make(access);return {{std::string{},access.member(data),0,false,false}};}
public:
    Tables(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);TableCatalog::Trace(v);fields_.Trace(v);}
    void initialize(std::string name,CaseInsensitiveStringMap)const override{fields_.get<0>()=std::move(name);}
    std::string name()const override{return fields_.get<0>();}
    std::vector<std::shared_ptr<const Identifier>> list_tables(const std::vector<std::string> &)const override{return {};}
    TablePtr load_table(const Identifier &id)const override{
        ++fields_.get<2>();if(fields_.get<3>())throw std::domain_error("catalog error");if(fields_.get<4>())throw NoSuchTableException(id);
        auto access=CurrentAccess::get();return access.local(fields_.get<1>());
    }
    TablePtr alter_table(const Identifier &,const std::vector<TableChange::Ptr> &) const override{throw std::logic_error("unused");}
    bool drop_table(const Identifier &)const override{throw std::logic_error("unused");}
    void rename_table(const Identifier &,const Identifier &)const override{throw std::logic_error("unused");}
    int loads()const{return fields_.get<2>();}void fail(bool value)const{fields_.get<3>()=value;}void missing(bool value)const{fields_.get<4>()=value;}
private:mutable PlanningFields<std::string,cppgc::Member<const Table>,int,bool,bool> fields_;
};
class BatchFixture final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const Rule<LogicalPlan>>> fields;};friend struct lemo::catalyst::NodeFactory<BatchFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Rule<LogicalPlan>> rule){return {{access.member(rule)}};}
public:
    BatchFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "ResolveRelationsBatchFixture";}
    std::vector<Batch> batches()const override{auto access=CurrentAccess::get();return {{"fixture relations only",fixed_point(5,true),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const Rule<LogicalPlan>>> fields_;
};
RelationResolution::NameComparator exact_names(){return make_closure<RelationResolution::NameComparator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
auto input(std::string name) {
    return make_node<UnresolvedRelation>(std::vector<std::string>{"prod", "ns", std::move(name)});
}
}

static int run_contract() {
    try {
        lemo::test::initialize_planner_conf();
        using namespace lemo::catalyst;
        lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){AnalysisContext::with_new_analysis_context([&] {
            auto tables = make_node<Tables>();
            auto builtin = make_node<Tables>(); builtin->initialize("spark_catalog", CaseInsensitiveStringMap{});
            auto settings = make_node<CatalogManagerSettings>();
            settings->register_catalog("prod",CatalogRegistration{make_closure<CatalogFactory>(std::tuple{tables},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Tables>> &captures)->PlanningBorrow<const CatalogPlugin>{return std::get<0>(captures);}),CaseInsensitiveStringMap{}});
            auto manager = make_node<CatalogManager>(builtin, make_node<Session>(), settings);
            auto relations = make_node<RelationResolution>(manager, exact_names());
            auto rule = make_node<ResolveRelations>(relations);
            check(rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations", "canonical rule identity");
            auto bridge = make_node<AnalyzerBridgeState>();
            AnalysisContext::get()->set_single_pass_resolver_bridge_state(bridge);
            const auto unresolved = input("t");
            unresolved->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
            auto project = make_node<Project>(std::vector<LogicalPlan::Named>{
                make_node<UnresolvedAttribute>(std::vector<std::string>{"id"})}, unresolved);
            const auto result = CurrentAccess::get().cast<const Project>(make_node<BatchFixture>(rule)->execute(project));
            check(result && result->child()->resolved() && !result->resolved(), "relations rule resolves table while attribute resolution remains separate");
            check(CurrentAccess::get().cast<const SubqueryAlias>(result->child()) && tables->loads() == 1, "real metadata loading through rule executor");
            check(bridge->relations_with_resolved_metadata().size() == 1 &&
                bridge->relations_with_resolved_metadata().at(unresolved)->fast_equals(*result->child()), "successful resolution published to query bridge");
            check(result->child()->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(0), "zero plan ID through rule transformation");
            auto validator=make_node<ResolutionValidator>();
            validator->validate_plan(result->child());
            check(!result->analyzed(), "relation lookup must not certify analyzed status");
            const auto hit = rule->resolve_relation(input("t")).value();
            check(tables->loads() == 1 && !(hit->output().at(0)->expr_id() == result->child()->output().at(0)->expr_id()), "rule helper retains source cache fresh IDs");
            check(rule->apply(result) == result, "rule fixed point identity");
            // Spark 4.0.1 DataSourceResolver handles LogicalRelation, not DSv2.
            auto single_pass=make_node<Resolver>(manager);
            bool rejected = false;
            try { single_pass->lookup_metadata_and_resolve(unresolved, bridge); }
            catch (const ExplicitlyUnsupportedResolverFeature &error) {
                rejected = std::string(error.what()).find("unsupported operator: org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation") != std::string::npos;
            }
            check(rejected && tables->loads() == 1, "bridge avoids metadata reload but must not invent single-pass DSv2 support");
            const auto before = bridge->relations_with_resolved_metadata().size();
            tables->missing(true);
            const auto absent = input("absent");
            check(rule->apply(absent) == absent && bridge->relations_with_resolved_metadata().size() == before,
                  "missing remains unresolved and is not published");
            tables->missing(false); tables->fail(true);
            bool failed = false;
            try { rule->apply(input("error")); } catch (const std::domain_error &) { failed = true; }
            check(failed && bridge->relations_with_resolved_metadata().size() == before, "catalog failure propagates and is not published");
            tables->fail(false);
            AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
            check(bool(rule->resolve_relation(input("without_bridge"))), "bridge is optional");
            const ColumnResolutionSettings columns{exact_names(), true};
            auto references=make_node<ResolveReferences>(manager,columns,PlanningBorrow<const CollationRulesRunner>{},false);
            const auto resolved_project = references->apply(result);
            check(resolved_project->resolved() && resolved_project->output().at(0)->data_type() == duckdb::LogicalType::INTEGER &&
                  !resolved_project->output().at(0)->nullable() && !resolved_project->analyzed(), "real table relation output binds Project in fixed-point rule components");
            auto project_validator=make_node<ResolutionValidator>();
            project_validator->validate_plan(resolved_project);
            auto access = CurrentAccess::get();
            const std::vector<std::string> target_name{"prod", "ns", "t"};
            const auto ddl = make_node<UnresolvedTable>(target_name, "COMMENT ON TABLE");
            const auto table_or_view = make_node<UnresolvedTableOrView>(target_name, "DESCRIBE TABLE", false);
            const auto relation = access.cast<const DataSourceV2Relation>(
                access.cast<const SubqueryAlias>(result->child())->child());
            for (const auto &target : LogicalPlan::Children{ddl, table_or_view}) {
                const auto resolved = access.cast<const ResolvedTable>(rule->apply(target));
                check(resolved && resolved->catalog() == access.cast<const TableCatalog>(tables) &&
                    resolved->identifier()->equals(*Identifier::of({"ns"}, "t")) &&
                    resolved->table() == relation->table(),
                    "DDL uses the loaded table and the original catalog-qualified identifier");
            }
            tables->missing(true);
            check(rule->apply(ddl) == ddl && rule->apply(table_or_view) == table_or_view,
                "a missing DDL target retains its original unresolved descriptor");
            tables->missing(false);

            const std::vector<std::string> persistent_name{"spark_catalog", "ns", "persistent_view"};
            const auto view_loads = builtin->loads();
            const auto resolved_view = access.cast<const ResolvedPersistentView>(rule->apply(
                make_node<UnresolvedView>(persistent_name, "ALTER VIEW", false)));
            check(resolved_view && resolved_view->catalog() == builtin &&
                resolved_view->identifier()->equals(*Identifier::of({"ns"}, "persistent_view")) &&
                resolved_view->metadata().table_type == CatalogTableType::VIEW &&
                builtin->loads() == view_loads,
                "session view metadata is consumed without calling the table provider");
            check(bool(access.cast<const ResolvedPersistentView>(rule->apply(
                make_node<UnresolvedTableOrView>(persistent_name, "DESCRIBE", true)))),
                "table-or-view resolution accepts persistent view metadata");
            try {
                (void)rule->apply(make_node<UnresolvedTable>(persistent_name, "ALTER TABLE"));
                throw std::runtime_error("expected table-only command to reject persistent view");
            } catch (const AnalysisException &error) {
                check(error.condition == "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE", "persistent view uses the table kind error");
            }
            try {
                (void)rule->apply(make_node<UnresolvedView>(
                    std::vector<std::string>{"spark_catalog", "ns", "different_view"}, "ALTER VIEW", false));
                throw std::runtime_error("expected rejection for view metadata naming a different view");
            } catch (const UnsupportedAnalysisPath &) {
                check(builtin->loads() == view_loads, "invalid persistent view metadata must not fall through");
            }

            builtin->missing(true);
            RelationResolutionSettings view_settings;
            view_settings.build_persistent_view_body =
                make_closure<RelationResolutionSettings::BuildPersistentViewBody>(std::tuple{},
                    [](PlanningOwnerAccess &, const std::tuple<> &, const CatalogTable &view) -> Plan {
                        check(view.view_text == "SELECT * FROM dependency", "builder receives saved SQL");
                        return make_node<UnresolvedRelation>(std::vector<std::string>{"dependency"});
                    });
            const auto view_relations = make_node<RelationResolution>(manager, exact_names(),
                LookupCatalogSettings{}, view_settings);
            const auto view_rule = make_node<ResolveRelations>(view_relations,
                make_closure<ViewResolution::ResolveChild>(std::tuple{view_relations, references},
                    [](PlanningOwnerAccess &owner, const std::tuple<PlanningBorrow<const RelationResolution>,
                            PlanningBorrow<const ResolveReferences>> &captures, const Plan &body) -> Plan {
                        const auto projection = owner.cast<const Project>(body);
                        check(bool(projection), "Catalyst wraps the parsed definition in a saved output projection");
                        const auto dependency = owner.cast<const UnresolvedRelation>(projection->child());
                        const auto &relations = std::get<0>(captures);
                        check(bool(dependency) && relations->expand_identifier(dependency->multipart_identifier()) ==
                            std::vector<std::string>{"prod", "saved", "dependency"}, "dependency uses saved view scope");
                        const auto loaded = relations->resolve_relation(dependency);
                        check(bool(loaded), "view dependency loads in saved scope");
                        return std::get<1>(captures)->apply(projection->with_new_children(LogicalPlan::Children{*loaded}));
                    }),
                make_closure<ViewResolution::CheckChild>(std::tuple{},
                    [](PlanningOwnerAccess &, const std::tuple<> &, const Plan &body) {
                        check(body->resolved(), "view child is resolved before checking");
                    }));
            const auto query_view = make_node<UnresolvedRelation>(persistent_name);
            const auto view_alias = access.cast<const SubqueryAlias>(view_rule->apply(query_view));
            const auto expanded = view_alias ? access.cast<const View>(view_alias->child()) : PlanningBorrow<const View>{};
            check(bool(expanded) && expanded->resolved() && expanded->output().size() == 1 &&
                expanded->output().at(0)->name() == "saved_id", "expanded persistent view exposes its saved column name");
            check(AnalysisContext::get()->values().catalog_and_namespace.empty(), "view scope is restored");
            builtin->missing(false);

            const auto before_view = tables->loads();
            const auto unsupported_view = make_node<UnresolvedView>(target_name, "ALTER VIEW", false);
            try {
                (void)rule->apply(unsupported_view);
                throw std::runtime_error("view resolution unexpectedly accepted a non-session catalog");
            } catch (const UnsupportedAnalysisPath &) {
                check(tables->loads() == before_view, "view-only lookup refuses the non-session catalog before table loading");
            }
        });});
        std::cout << "ResolveRelations contracts passed\n";
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveRelations, RelationResolutionAndNativeCatalogLifecycle) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
