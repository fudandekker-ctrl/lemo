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
#include "lemo/catalyst/analysis/relation_time_travel.hpp"
#include "lemo/catalyst/analysis/time_travel_spec.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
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
    struct GCArgs{BaseGCArgs base;std::tuple<std::vector<std::string>,cppgc::Member<const TemporaryViewRelation>> fields;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{std::vector<std::string>{},nullptr}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
    std::optional<PlanningBorrow<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(
            const std::vector<std::string> &parts) const override {
        if (parts != fields_.get<0>() || !fields_.get<1>()) return {};
        return CurrentAccess::get().local(fields_.get<1>());
    }
    void set_temp_view(std::vector<std::string> parts, PlanningBorrow<const TemporaryViewRelation> view) const {
        fields_.get<0>() = std::move(parts);
        fields_.get<1>() = CurrentAccess::get().member(view);
    }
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
private:
    mutable PlanningFields<std::vector<std::string>,cppgc::Member<const TemporaryViewRelation>> fields_;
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
    struct GCArgs{std::tuple<std::string,cppgc::Member<const Table>,int,bool,bool,std::vector<std::string>,std::vector<int64_t>> fields;};friend struct lemo::catalyst::NodeFactory<Tables>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto data=NodeFactory<Data>::make(access);return {{std::string{},access.member(data),0,false,false,{}, {}}};}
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
    TablePtr load_table(const Identifier &id, const std::string &version) const override {
        fields_.get<5>().push_back(version);
        return load_table(id);
    }
    TablePtr load_table(const Identifier &id, int64_t timestamp) const override {
        fields_.get<6>().push_back(timestamp);
        return load_table(id);
    }
    const std::vector<std::string> &versions() const { return fields_.get<5>(); }
    const std::vector<int64_t> &timestamps() const { return fields_.get<6>(); }
    TablePtr alter_table(const Identifier &,const std::vector<TableChange::Ptr> &) const override{throw std::logic_error("unused");}
    bool drop_table(const Identifier &)const override{throw std::logic_error("unused");}
    void rename_table(const Identifier &,const Identifier &)const override{throw std::logic_error("unused");}
    int loads()const{return fields_.get<2>();}void fail(bool value)const{fields_.get<3>()=value;}void missing(bool value)const{fields_.get<4>()=value;}
private:mutable PlanningFields<std::string,cppgc::Member<const Table>,int,bool,bool,std::vector<std::string>,std::vector<int64_t>> fields_;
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

TEST(CatalystResolveRelations, PersistentViewBodyFailureDoesNotCachePartialRelationOrRetainSQLConf) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        lemo::test::initialize_planner_conf();
        AnalysisContext::with_new_analysis_context([&] {
            const auto builtin = make_node<Tables>();
            builtin->initialize("spark_catalog", CaseInsensitiveStringMap{});
            builtin->missing(true);
            const auto manager = make_node<CatalogManager>(builtin, make_node<Session>());
            const auto context = AnalysisContext::get();
            const auto cache = context->values().relation_cache;
            const auto conf = lemo::sql::internal::SQLConf::get();
            const auto input = make_node<UnresolvedRelation>(
                std::vector<std::string>{"spark_catalog", "ns", "persistent_view"});
            RelationResolutionSettings failing;
            failing.build_persistent_view_body = make_closure<RelationResolutionSettings::BuildPersistentViewBody>(
                std::tuple<>{}, [](PlanningOwnerAccess &, const std::tuple<> &, const CatalogTable &) -> Plan {
                    throw std::domain_error("persistent view body failed");
                });
            const auto failed = make_node<RelationResolution>(manager, exact_names(), LookupCatalogSettings{}, failing);
            for (unsigned repeat = 0; repeat != 2; ++repeat) {
                try {
                    (void)failed->resolve_relation(input);
                    FAIL() << "expected persistent view body failure";
                } catch (const std::domain_error &error) {
                    EXPECT_EQ(std::string(error.what()), "persistent view body failed");
                }
                EXPECT_EQ(cache->size(), 0U);
                EXPECT_EQ(AnalysisContext::get(), context);
                EXPECT_EQ(lemo::sql::internal::SQLConf::get(), conf);
                EXPECT_FALSE(input->analyzed());
            }
            EXPECT_EQ(builtin->loads(), 2);
            const auto body = make_node<LocalRelation>(LogicalPlan::Attributes{
                make_node<AttributeReference>("id", duckdb::LogicalType::INTEGER, false)});
            RelationResolutionSettings successful;
            successful.build_persistent_view_body = make_closure<RelationResolutionSettings::BuildPersistentViewBody>(
                std::tuple<Plan>{body}, [](PlanningOwnerAccess &, const std::tuple<Plan> &captured,
                        const CatalogTable &) -> Plan { return std::get<0>(captured); });
            const auto resolver = make_node<RelationResolution>(manager, exact_names(), LookupCatalogSettings{}, successful);
            const auto loaded = resolver->resolve_relation(input);
            ASSERT_TRUE(loaded);
            const auto alias = access.cast<const SubqueryAlias>(*loaded);
            ASSERT_TRUE(alias);
            EXPECT_TRUE(access.cast<const View>(alias->child()));
            EXPECT_EQ(cache->size(), 1U);
            EXPECT_EQ(builtin->loads(), 3);
            EXPECT_EQ(lemo::sql::internal::SQLConf::get(), conf);
            const auto hit = resolver->resolve_relation(input);
            EXPECT_TRUE(hit);
            EXPECT_EQ(builtin->loads(), 3);
            EXPECT_EQ(cache->size(), 1U);
            const AnalysisContext::RelationCacheKey key{{"spark_catalog", "ns", "persistent_view"}, {}};
            const auto cached = cache->at(key);
            const auto write = input->require_write_privileges({TableWritePrivilege::INSERT});
            try {
                (void)resolver->resolve_relation(write);
                FAIL() << "expected cached persistent view to reject writes";
            } catch (const UnsupportedAnalysisPath &error) {
                EXPECT_EQ(error.feature(), "persistent view only supports ordinary read relations");
            }
            EXPECT_EQ(builtin->loads(), 3);
            EXPECT_EQ(cache->at(key), cached);
            EXPECT_TRUE(write->options().contains_key(UnresolvedRelation::required_write_privileges));
            try {
                (void)resolver->resolve_relation(input, TimeTravelSpec{AsOfVersion{"view-version"}});
                FAIL() << "expected persistent view to reject time travel";
            } catch (const UnsupportedAnalysisPath &error) {
                EXPECT_EQ(error.feature(), "persistent view only supports ordinary read relations");
            }
            EXPECT_EQ(builtin->loads(), 4);
            EXPECT_EQ(builtin->versions(), (std::vector<std::string>{"view-version"}));
            EXPECT_EQ(cache->size(), 1U);
            EXPECT_EQ(cache->at(key), cached);
            EXPECT_TRUE(resolver->resolve_relation(input));
            EXPECT_EQ(builtin->loads(), 4);
            EXPECT_EQ(lemo::sql::internal::SQLConf::get(), conf);
            EXPECT_EQ(AnalysisContext::get(), context);
        });
    });
}

TEST(CatalystResolveRelations, ExplicitTimeTravelRoutesMetadataAndDefersUnreadyTimestampExpressions) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        lemo::test::initialize_planner_conf();
        AnalysisContext::with_new_analysis_context([&] {
            const auto tables = make_node<Tables>();
            tables->initialize("spark_catalog", CaseInsensitiveStringMap{});
            const auto manager = make_node<CatalogManager>(tables, make_node<Session>());
            const auto relations = make_node<RelationResolution>(manager, exact_names());
            const auto rule = make_node<ResolveRelations>(relations);
            const auto target = make_node<UnresolvedRelation>(
                std::vector<std::string>{"spark_catalog", "ns", "history"});
            const auto timestamp = make_node<Literal>(duckdb::Value::TIMESTAMP(duckdb::timestamp_t(17)));
            const auto pending = make_node<UnresolvedAttribute>(std::vector<std::string>{"timestamp"});
            const auto scalar = make_node<ScalarSubquery>(make_node<LocalRelation>(LogicalPlan::Attributes{
                make_node<AttributeReference>("time", duckdb::LogicalType::TIMESTAMP)}));
            for (const Expression::Ptr &expression : Expression::Children{pending, scalar}) {
                const auto travel = make_node<RelationTimeTravel>(target,
                    std::optional<Expression::Ptr>{expression}, std::optional<std::string>{"v1"});
                EXPECT_EQ(rule->apply(travel), travel);
            }
            const auto no_spec = make_node<RelationTimeTravel>(target,
                std::optional<Expression::Ptr>{}, std::optional<std::string>{});
            EXPECT_EQ(rule->apply(no_spec), no_spec);
            const auto no_evaluator = make_node<RelationTimeTravel>(target,
                std::optional<Expression::Ptr>{timestamp}, std::optional<std::string>{});
            EXPECT_EQ(rule->apply(no_evaluator), no_evaluator);
            const auto resolved_target = make_node<LocalRelation>(LogicalPlan::Attributes{});
            const auto unrelated = make_node<RelationTimeTravel>(resolved_target,
                std::optional<Expression::Ptr>{}, std::optional<std::string>{"v1"});
            EXPECT_EQ(rule->apply(unrelated), unrelated);
            EXPECT_EQ(tables->loads(), 0);
            Origin origin;
            origin.line = 42;
            const auto conflict = CurrentOrigin::with_origin(origin, [&] {
                return make_node<RelationTimeTravel>(target, std::optional<Expression::Ptr>{timestamp},
                    std::optional<std::string>{"v1"});
            });
            try {
                (void)rule->apply(conflict);
                FAIL() << "expected duplicate time-travel specifications to refuse";
            } catch (const AnalysisException &error) {
                EXPECT_EQ(error.condition, "INVALID_TIME_TRAVEL_SPEC");
                EXPECT_EQ(error.sql_state, "42K0E");
                EXPECT_EQ(error.origin.line, origin.line);
            }
            EXPECT_EQ(tables->loads(), 0);
            const auto bridge = make_node<AnalyzerBridgeState>();
            AnalysisContext::get()->set_single_pass_resolver_bridge_state(bridge);
            for (const auto &version : std::vector<std::string>{"v1", ""}) {
                const auto travel = make_node<RelationTimeTravel>(target,
                    std::optional<Expression::Ptr>{}, std::optional<std::string>{version});
                EXPECT_TRUE(access.cast<const SubqueryAlias>(rule->apply(travel)));
            }
            EXPECT_EQ(tables->versions(), (std::vector<std::string>{"v1", ""}));
            EXPECT_EQ(tables->loads(), 2);
            // This adapter observes rule dispatch only; it does not evaluate a timestamp value.
            const auto evaluate = make_closure<ResolveRelations::EvaluateTimestamp>(std::tuple<Expression::Ptr>{timestamp},
                [](PlanningOwnerAccess &, const std::tuple<Expression::Ptr> &captured, Expression::Ptr expression) {
                    check(expression == std::get<0>(captured), "timestamp dispatch preserves the actual expression");
                    return int64_t(-17);
                });
            const auto timed = make_node<ResolveRelations>(relations, ViewResolution::ResolveChild{},
                ViewResolution::CheckChild{}, evaluate);
            const auto evaluable = make_node<RelationTimeTravel>(target,
                std::optional<Expression::Ptr>{timestamp}, std::optional<std::string>{});
            EXPECT_TRUE(access.cast<const SubqueryAlias>(timed->apply(evaluable)));
            EXPECT_TRUE(access.cast<const SubqueryAlias>(timed->apply(evaluable)));
            EXPECT_EQ(tables->timestamps(), (std::vector<int64_t>{-17}));
            EXPECT_EQ(tables->loads(), 3);
            EXPECT_TRUE(bridge->relations_with_resolved_metadata().empty());
            EXPECT_FALSE(target->analyzed());
        });
    });
}

TEST(CatalystResolveRelations, TemporaryViewDDLRetainsMetadataAndEnforcesRequestedObjectKind) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        lemo::test::initialize_planner_conf();
        AnalysisContext::with_new_analysis_context([&] {
            const auto tables = make_node<Tables>();
            tables->initialize("spark_catalog", CaseInsensitiveStringMap{});
            const auto session = make_node<Session>();
            const auto manager = make_node<CatalogManager>(tables, session);
            const auto relations = make_node<RelationResolution>(manager, exact_names());
            const auto rule = make_node<ResolveRelations>(relations);
            for (const auto &parts : std::vector<std::vector<std::string>>{
                    {"temp_view"}, {"global_temp", "temp_view"}}) {
                const std::optional<std::string> database = parts.size() == 2 ?
                    std::optional<std::string>{"global_temp"} : std::nullopt;
                const CatalogTable metadata(TableIdentifier("temp_view", database), CatalogTableType::VIEW,
                    CatalogStorageFormat{}, PlanSchema{}, {}, {}, {}, "owner", 0, 0, "",
                    {}, {}, {}, {}, {}, {}, false, true, {}, {});
                const auto temporary = make_node<TemporaryViewRelation>(metadata);
                session->set_temp_view(parts, temporary);
                const auto expected = Identifier::of(
                    std::vector<std::string>(parts.begin(), parts.end() - 1), parts.back());
                for (const Plan &input : LogicalPlan::Children{
                        make_node<UnresolvedView>(parts, "ALTER VIEW", true),
                        make_node<UnresolvedTableOrView>(parts, "DESCRIBE", true)}) {
                    const auto resolved = access.cast<const ResolvedTempView>(rule->apply(input));
                    ASSERT_TRUE(resolved);
                    EXPECT_TRUE(resolved->identifier()->equals(*expected));
                    EXPECT_EQ(resolved->metadata(), metadata);
                }
                const std::string quoted = parts.size() == 2 ? "`global_temp`.`temp_view`" : "`temp_view`";
                for (const auto &operation : std::vector<std::string>{"ALTER VIEW", "DESCRIBE"}) {
                    const Plan input = operation == "ALTER VIEW" ?
                        Plan(make_node<UnresolvedView>(parts, operation, false)) :
                        Plan(make_node<UnresolvedTableOrView>(parts, operation, false));
                    try {
                        (void)rule->apply(input);
                        FAIL() << "expected a permanent-view-only operation to reject a temporary view";
                    } catch (const AnalysisException &error) {
                        EXPECT_EQ(error.condition, "EXPECT_PERMANENT_VIEW_NOT_TEMP");
                        EXPECT_EQ(error.sql_state, "42809");
                        EXPECT_EQ(error.parameters.at("viewName"), quoted);
                        EXPECT_EQ(error.parameters.at("operation"), operation);
                    }
                }
                for (const bool suggest : {false, true}) {
                    try {
                        (void)rule->apply(make_node<UnresolvedTable>(parts, "ALTER TABLE", suggest));
                        FAIL() << "expected table-only operation to reject a temporary view";
                    } catch (const AnalysisException &error) {
                        EXPECT_EQ(error.condition, suggest ? "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW" :
                            "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE");
                        EXPECT_EQ(error.sql_state, "42809");
                        EXPECT_EQ(error.parameters.at("viewName"), quoted);
                        EXPECT_EQ(error.parameters.at("operation"), "ALTER TABLE");
                    }
                }
                EXPECT_EQ(tables->loads(), 0);
                EXPECT_EQ(temporary->table_meta(), metadata);
            }
        });
    });
}

TEST(CatalystResolveRelations, PreExistingUnresolvedViewRefusesBeforeCatalogLookupAndAllowsLaterTable) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        lemo::test::initialize_planner_conf();
        AnalysisContext::with_new_analysis_context([&] {
            const auto tables = make_node<Tables>();
            tables->initialize("spark_catalog", CaseInsensitiveStringMap{});
            const auto session = make_node<Session>();
            const auto manager = make_node<CatalogManager>(tables, session);
            const auto rule = make_node<ResolveRelations>(make_node<RelationResolution>(manager, exact_names()));
            const auto context = AnalysisContext::get();
            const auto metadata = session->lookup_persistent_view(TableIdentifier("persistent_view", "ns", "spark_catalog"));
            ASSERT_TRUE(metadata);
            const auto body = make_node<UnresolvedRelation>(std::vector<std::string>{"dependency"});
            const auto view = make_node<View>(*metadata, false, body);
            const auto alias = make_node<SubqueryAlias>("outer", view);
            for (const Plan &input : LogicalPlan::Children{view, alias}) {
                try {
                    (void)rule->apply(input);
                    FAIL() << "expected a pre-existing unresolved View to refuse";
                } catch (const UnsupportedAnalysisPath &error) {
                    EXPECT_EQ(error.feature(), "ResolveRelations pre-existing unresolved View input is not qualified");
                }
                EXPECT_EQ(tables->loads(), 0);
                EXPECT_EQ(view->child(), body);
                EXPECT_FALSE(view->resolved());
                EXPECT_EQ(AnalysisContext::get(), context);
                EXPECT_TRUE(context->values().relation_cache->empty());
            }
            const auto input = make_node<UnresolvedRelation>(std::vector<std::string>{"table"});
            EXPECT_TRUE(access.cast<const SubqueryAlias>(rule->apply(input)));
            EXPECT_EQ(tables->loads(), 1);
            EXPECT_FALSE(input->analyzed());
        });
    });
}

TEST(CatalystResolveRelations, TimeTravelOptionsPreserveParserInputsAndFailureBoundaries) {
    using namespace lemo::catalyst;
    int calls = 0;
    const auto parse = [&](const std::string &text, const std::string &zone) -> std::optional<int64_t> {
        ++calls;
        EXPECT_EQ(text, " raw timestamp ");
        EXPECT_EQ(zone, "Asia/Kathmandu");
        return -17;
    };
    EXPECT_FALSE(time_travel_spec_from_options(CaseInsensitiveStringMap{}, "time", "revision", "UTC", parse));
    const auto version = time_travel_spec_from_options(
        CaseInsensitiveStringMap({{"REVISION", ""}}), "time", "revision", "UTC", parse);
    ASSERT_TRUE(version);
    ASSERT_TRUE(std::holds_alternative<AsOfVersion>(*version));
    EXPECT_EQ(std::get<AsOfVersion>(*version).version, "");
    EXPECT_EQ(calls, 0);
    const CaseInsensitiveStringMap timestamp({{"TiMe", " raw timestamp "}});
    const auto parsed = time_travel_spec_from_options(timestamp, "time", "revision", "Asia/Kathmandu", parse);
    ASSERT_TRUE(parsed);
    ASSERT_TRUE(std::holds_alternative<AsOfTimestamp>(*parsed));
    EXPECT_EQ(std::get<AsOfTimestamp>(*parsed).timestamp, -17);
    EXPECT_EQ(calls, 1);
    try {
        (void)time_travel_spec_from_options(CaseInsensitiveStringMap({{"time", " raw timestamp "}, {"revision", "v"}}),
            "time", "revision", "Asia/Kathmandu", parse);
        FAIL() << "expected conflicting options to refuse before parsing";
    } catch (const AnalysisException &error) {
        EXPECT_EQ(error.condition, "INVALID_TIME_TRAVEL_SPEC");
        EXPECT_EQ(error.sql_state, "42K0E");
    }
    EXPECT_EQ(calls, 1);
    try {
        (void)time_travel_spec_from_options(timestamp, "time", "revision", "UTC",
            [](const std::string &, const std::string &) -> std::optional<int64_t> { return {}; });
        FAIL() << "expected absent parsed timestamp to refuse";
    } catch (const AnalysisException &error) {
        EXPECT_EQ(error.condition, "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.OPTION");
        EXPECT_EQ(error.sql_state, "42K0E");
        EXPECT_EQ(error.parameters.at("expr"), " raw timestamp ");
    }
    try {
        (void)time_travel_spec_from_options(timestamp, "time", "revision", "UTC",
            [](const std::string &, const std::string &) -> std::optional<int64_t> {
                throw std::domain_error("native timestamp parse failed");
            });
        FAIL() << "expected parser failure to propagate";
    } catch (const std::domain_error &error) {
        EXPECT_EQ(std::string(error.what()), "native timestamp parse failed");
    }
    EXPECT_EQ(timestamp.get("time"), std::optional<std::string>(" raw timestamp "));
    EXPECT_EQ(time_travel_spec_from_options(timestamp, "time", "revision", "Asia/Kathmandu", parse), parsed);
    EXPECT_EQ(calls, 2);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
