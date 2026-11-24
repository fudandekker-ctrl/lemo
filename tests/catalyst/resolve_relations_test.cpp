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
#include "cspark/catalyst/analysis/resolve_relations.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/catalog/table_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct cspark::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
    std::optional<PlanningBorrow<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(const std::vector<std::string> &)const override{return {};}
};
class Data final : public Table {
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<Data>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Data(PlanningOwnerAccess &access,GCArgs &&)noexcept:Table(access){}
    std::string name()const override{return "source.table";}
    PlanSchema schema()const override{throw std::logic_error("use columns");}
    std::vector<Column::Ptr> columns()const override{return {Column::create("id",AnnotatedType(duckdb::LogicalType::INTEGER),false)};}
    std::set<TableCapability> capabilities()const override{return {TableCapability::BATCH_READ};}
};
class Tables final : public CatalogPlugin,public TableCatalog {
    struct GCArgs{std::tuple<std::string,cppgc::Member<const Table>,int,bool,bool> fields;};friend struct cspark::catalyst::NodeFactory<Tables>;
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
    TablePtr alter_table(const Identifier &,const std::vector<std::shared_ptr<const TableChange>> &)override{throw std::logic_error("unused");}
    bool drop_table(const Identifier &)const override{throw std::logic_error("unused");}
    void rename_table(const Identifier &,const Identifier &)const override{throw std::logic_error("unused");}
    int loads()const{return fields_.get<2>();}void fail(bool value)const{fields_.get<3>()=value;}void missing(bool value)const{fields_.get<4>()=value;}
private:mutable PlanningFields<std::string,cppgc::Member<const Table>,int,bool,bool> fields_;
};
class BatchFixture final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const Rule<LogicalPlan>>> fields;};friend struct cspark::catalyst::NodeFactory<BatchFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Rule<LogicalPlan>> rule){return {{access.member(rule)}};}
public:
    BatchFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "ResolveRelationsBatchFixture";}
    std::vector<Batch> batches()const override{auto access=CurrentAccess::get();return {{"fixture relations only",fixed_point(5,true),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const Rule<LogicalPlan>>> fields_;
};
RelationResolution::NameComparator exact_names(){return RelationResolution::NameComparator::make(CurrentAccess::get(),std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
auto input(std::string name) {
    return NodeFactory<UnresolvedRelation>::make(CurrentAccess::get(), std::vector<std::string>{"prod", "ns", std::move(name)});
}
}
int main() {
    try {
        using namespace cspark::catalyst;
        cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){AnalysisContext::with_new_analysis_context([&] {
            auto tables = NodeFactory<Tables>::make(CurrentAccess::get());
            auto builtin = NodeFactory<Tables>::make(CurrentAccess::get()); builtin->initialize("spark_catalog", CaseInsensitiveStringMap{});
            auto settings = NodeFactory<CatalogManagerSettings>::make(CurrentAccess::get());
            settings->register_catalog("prod",CatalogRegistration{CatalogFactory::make(CurrentAccess::get(),std::tuple{tables},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Tables>> &captures)->PlanningBorrow<const CatalogPlugin>{return std::get<0>(captures);}),CaseInsensitiveStringMap{}});
            auto manager = NodeFactory<CatalogManager>::make(CurrentAccess::get(), builtin, NodeFactory<Session>::make(CurrentAccess::get()), settings);
            auto relations = NodeFactory<RelationResolution>::make(CurrentAccess::get(), manager, exact_names());
            auto rule = NodeFactory<ResolveRelations>::make(CurrentAccess::get(), relations);
            check(rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations", "canonical rule identity");
            auto bridge = NodeFactory<AnalyzerBridgeState>::make(CurrentAccess::get());
            AnalysisContext::get()->set_single_pass_resolver_bridge_state(bridge);
            const auto unresolved = input("t");
            unresolved->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
            auto project = NodeFactory<Project>::make(CurrentAccess::get(), std::vector<LogicalPlan::Named>{
                NodeFactory<UnresolvedAttribute>::make(CurrentAccess::get(), std::vector<std::string>{"id"})}, unresolved);
            const auto result = CurrentAccess::get().cast<const Project>(NodeFactory<BatchFixture>::make(CurrentAccess::get(),rule)->execute(project));
            check(result && result->child()->resolved() && !result->resolved(), "relations rule resolves table while attribute resolution remains separate");
            check(CurrentAccess::get().cast<const SubqueryAlias>(result->child()) && tables->loads() == 1, "real metadata loading through rule executor");
            check(bridge->relations_with_resolved_metadata().size() == 1 &&
                bridge->relations_with_resolved_metadata().at(unresolved)->fast_equals(*result->child()), "successful resolution published to query bridge");
            check(result->child()->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(0), "zero plan ID through rule transformation");
            auto validator=NodeFactory<ResolutionValidator>::make(CurrentAccess::get());
            validator->validate_plan(result->child());
            check(!result->analyzed(), "relation lookup must not certify analyzed status");
            const auto hit = *rule->resolve_relation(input("t"));
            check(tables->loads() == 1 && !(hit->output()[0]->expr_id() == result->child()->output()[0]->expr_id()), "rule helper retains source cache fresh IDs");
            check(rule->apply(result) == result, "rule fixed point identity");
            // Spark 4.0.1 DataSourceResolver handles LogicalRelation, not DSv2.
            auto single_pass=NodeFactory<Resolver>::make(CurrentAccess::get(),manager);
            bool rejected = false;
            try { single_pass->lookup_metadata_and_resolve(unresolved, bridge); }
            catch (const AnalysisException &error) {
                rejected = error.condition == "UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE";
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
            auto references=NodeFactory<ResolveReferences>::make(CurrentAccess::get(),manager,columns,PlanningBorrow<const CollationRulesRunner>{},false);
            const auto resolved_project = references->apply(result);
            check(resolved_project->resolved() && resolved_project->output()[0]->data_type() == duckdb::LogicalType::INTEGER &&
                  !resolved_project->output()[0]->nullable() && !resolved_project->analyzed(), "real table relation output binds Project in fixed-point rule components");
            auto project_validator=NodeFactory<ResolutionValidator>::make(CurrentAccess::get());
            project_validator->validate_plan(resolved_project);
        });});
        std::cout << "ResolveRelations contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
