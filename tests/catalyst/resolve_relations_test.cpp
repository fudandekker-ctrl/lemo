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
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) override { f(s); }
    std::optional<std::shared_ptr<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(const std::vector<std::string> &) const override { return {}; }
};
class Data final : public Table {
public:
    std::string name() const override { return "source.table"; }
    PlanSchema schema() const override { throw std::logic_error("use columns"); }
    std::vector<Column::Ptr> columns() const override { return {Column::create("id", AnnotatedType(duckdb::LogicalType::INTEGER), false)}; }
    std::set<TableCapability> capabilities() const override { return {TableCapability::BATCH_READ}; }
};
class Tables final : public TableCatalog {
public:
    void initialize(std::string name, CaseInsensitiveStringMap) override { name_ = std::move(name); }
    std::string name() const override { return name_; }
    std::vector<std::shared_ptr<const Identifier>> list_tables(const std::vector<std::string> &) const override { return {}; }
    TablePtr load_table(const Identifier &id) const override {
        ++loads;
        if (fail) throw std::domain_error("catalog error");
        if (missing) throw NoSuchTableException(id);
        return data;
    }
    TablePtr alter_table(const Identifier &, const std::vector<std::shared_ptr<const TableChange>> &) override { throw std::logic_error("unused"); }
    bool drop_table(const Identifier &) override { throw std::logic_error("unused"); }
    void rename_table(const Identifier &, const Identifier &) override { throw std::logic_error("unused"); }
    std::string name_;
    TablePtr data = std::make_shared<Data>();
    mutable int loads = 0;
    bool fail = false, missing = false;
};
class BatchFixture final : public RuleExecutor<LogicalPlan> {
public:
    explicit BatchFixture(std::shared_ptr<const Rule<LogicalPlan>> rule) : rule_(std::move(rule)) {}
protected:
    std::string name() const override { return "ResolveRelationsBatchFixture"; }
    std::vector<Batch> batches() const override { return {{"fixture relations only", fixed_point(5, true), {rule_}}}; }
private:
    std::shared_ptr<const Rule<LogicalPlan>> rule_;
};
auto input(std::string name) {
    return std::make_shared<UnresolvedRelation>(std::vector<std::string>{"prod", "ns", std::move(name)});
}
}
int main() {
    try {
        using namespace cspark::catalyst;
        AnalysisContext::with_new_analysis_context([&] {
            auto tables = std::make_shared<Tables>();
            auto builtin = std::make_shared<Tables>(); builtin->initialize("spark_catalog", CaseInsensitiveStringMap{});
            auto settings = std::make_shared<CatalogManagerSettings>();
            settings->registrations.emplace("prod", CatalogRegistration{[tables] { return tables; }, CaseInsensitiveStringMap{}});
            auto manager = std::make_shared<CatalogManager>(builtin, std::make_shared<Session>(), settings);
            auto relations = std::make_shared<RelationResolution>(manager, [](const std::string &a, const std::string &b) { return a == b; });
            auto rule = std::make_shared<ResolveRelations>(relations);
            check(rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations", "canonical rule identity");
            auto bridge = std::make_shared<AnalyzerBridgeState>();
            AnalysisContext::get()->set_single_pass_resolver_bridge_state(bridge);
            const auto unresolved = input("t");
            unresolved->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
            auto project = std::make_shared<Project>(std::vector<LogicalPlan::Named>{
                std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"id"})}, unresolved);
            const auto result = std::dynamic_pointer_cast<const Project>(BatchFixture(rule).execute(project));
            check(result && result->child()->resolved() && !result->resolved(), "relations rule resolves table while attribute resolution remains separate");
            check(std::dynamic_pointer_cast<const SubqueryAlias>(result->child()) && tables->loads == 1, "real metadata loading through rule executor");
            check(bridge->relations_with_resolved_metadata.size() == 1 &&
                bridge->relations_with_resolved_metadata.at(unresolved)->fast_equals(*result->child()), "successful resolution published to query bridge");
            check(result->child()->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(0), "zero plan ID through rule transformation");
            ResolutionValidator validator;
            validator.validate_plan(result->child());
            check(!result->analyzed(), "relation lookup must not certify analyzed status");
            const auto hit = *rule->resolve_relation(input("t"));
            check(tables->loads == 1 && !(hit->output()[0]->expr_id() == result->child()->output()[0]->expr_id()), "rule helper retains source cache fresh IDs");
            check(rule->apply(result) == result, "rule fixed point identity");
            // Spark 4.0.1 DataSourceResolver handles LogicalRelation, not DSv2.
            Resolver single_pass(manager);
            bool rejected = false;
            try { single_pass.lookup_metadata_and_resolve(unresolved, bridge); }
            catch (const AnalysisException &error) {
                rejected = error.condition == "UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE";
            }
            check(rejected && tables->loads == 1, "bridge avoids metadata reload but must not invent single-pass DSv2 support");
            const auto before = bridge->relations_with_resolved_metadata.size();
            tables->missing = true;
            const auto absent = input("absent");
            check(rule->apply(absent) == absent && bridge->relations_with_resolved_metadata.size() == before,
                  "missing remains unresolved and is not published");
            tables->missing = false; tables->fail = true;
            bool failed = false;
            try { rule->apply(input("error")); } catch (const std::domain_error &) { failed = true; }
            check(failed && bridge->relations_with_resolved_metadata.size() == before, "catalog failure propagates and is not published");
            tables->fail = false;
            AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
            check(bool(rule->resolve_relation(input("without_bridge"))), "bridge is optional");
            const ColumnResolutionSettings columns{[](const std::string &a, const std::string &b) { return a == b; }, true};
            ResolveReferences references(manager, columns, {}, false);
            const auto resolved_project = references.apply(result);
            check(resolved_project->resolved() && resolved_project->output()[0]->data_type() == duckdb::LogicalType::INTEGER &&
                  !resolved_project->output()[0]->nullable() && !resolved_project->analyzed(), "real table relation output binds Project in fixed-point rule components");
            ResolutionValidator project_validator;
            project_validator.validate_plan(resolved_project);
        });
        std::cout << "ResolveRelations contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
