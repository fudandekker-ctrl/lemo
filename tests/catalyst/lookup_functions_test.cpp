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
#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/analysis/lookup_functions.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/catalog/function_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
class Bound final : public BoundFunction {
public:
    std::string name() const override { return "native signature fixture"; }
    std::vector<AnnotatedType> input_types() const override { return {AnnotatedType(duckdb::LogicalType::INTEGER)}; }
    AnnotatedType result_type() const override { return AnnotatedType(duckdb::LogicalType::INTEGER); }
};
class Unbound final : public UnboundFunction {
public:
    mutable int binds = 0;
    std::string name() const override { return "unbound fixture"; }
    std::string description() const override { return "metadata only"; }
    std::shared_ptr<const BoundFunction> bind(const PlanSchema &schema) const override {
        ++binds;
        if (schema.fields.size() != 1 || schema.fields[0].data_type.id() != duckdb::LogicalTypeId::INTEGER)
            throw UnsupportedAnalysisPath("fixture input type");
        return std::make_shared<Bound>();
    }
};
class Catalog final : public FunctionCatalog {
public:
    enum class Failure { None, Namespace, Analysis, Runtime, Unsupported } failure = Failure::None;
    mutable int loads = 0;
    mutable std::vector<std::vector<std::string>> requests;
    std::map<std::vector<std::string>, std::shared_ptr<const UnboundFunction>> entries;
    std::string catalog_name = "spark_catalog";
    void initialize(std::string n, CaseInsensitiveStringMap) override { catalog_name = std::move(n); }
    std::string name() const override { return catalog_name; }
    std::vector<std::shared_ptr<const Identifier>> list_functions(const std::vector<std::string> &ns) const override {
        std::vector<std::shared_ptr<const Identifier>> result;
        for (const auto &entry : entries) if (std::vector<std::string>(entry.first.begin(), entry.first.end() - 1) == ns)
            result.push_back(Identifier::of(ns, entry.first.back()));
        return result;
    }
    std::shared_ptr<const UnboundFunction> load_function(const Identifier &id) const override {
        ++loads;
        auto key = id.name_space(); key.push_back(id.name()); requests.push_back(key);
        if (failure == Failure::Namespace) throw NoSuchNamespaceException(id.name_space());
        if (failure == Failure::Analysis) throw AnalysisException("ROUTINE_NOT_FOUND", "42883", {}, Origin{}, "ordinary analysis exception");
        if (failure == Failure::Runtime) throw std::runtime_error("catalog failure");
        if (failure == Failure::Unsupported) throw UnsupportedAnalysisPath("catalog implementation");
        const auto found = entries.find(key);
        if (found == entries.end()) throw NoSuchFunctionException(id);
        return found->second;
    }
};
class NonFunctionCatalog final : public CatalogPlugin {
public:
    void initialize(std::string n, CaseInsensitiveStringMap) override { name_ = std::move(n); }
    std::string name() const override { return name_; }
    std::string name_ = "no_functions";
};
class Registry : public SimpleFunctionRegistry {
public:
    using SimpleFunctionRegistry::lookup_function;
    mutable int metadata_calls = 0;
    Info lookup_function(const FunctionIdentifier &id) const override { ++metadata_calls; return SimpleFunctionRegistry::lookup_function(id); }
};
class Session final : public SessionCatalog {
public:
    using SessionCatalog::SessionCatalog;
    std::string database = "db1";
    std::string get_current_database() const override { return database; }
    void set_current_database(const std::string &name) override { database = name; }
    void set_current_database_with_name_check(const std::string &name, const std::function<void(const std::string &)> &check_name) override { check_name(name); database = name; }
};
struct Fixture {
    std::shared_ptr<Catalog> catalog = std::make_shared<Catalog>();
    std::shared_ptr<Registry> registered = std::make_shared<Registry>(), builtins = std::make_shared<Registry>(), internal = std::make_shared<Registry>();
    std::shared_ptr<Session> session = std::make_shared<Session>(registered, builtins);
    std::shared_ptr<CatalogManagerSettings> settings = std::make_shared<CatalogManagerSettings>();
    std::shared_ptr<CatalogManager> manager = std::make_shared<CatalogManager>(catalog, session, settings);
    std::shared_ptr<RelationResolution> relations = std::make_shared<RelationResolution>(manager, [](const std::string &a, const std::string &b) { return a == b; });
    std::shared_ptr<FunctionResolution> functions = std::make_shared<FunctionResolution>(manager, relations, internal);
    std::shared_ptr<Unbound> function = std::make_shared<Unbound>();
    LookupFunctions rule(bool sensitive = false) { return LookupFunctions(manager, relations, functions, sensitive); }
    void add(std::vector<std::string> key) { catalog->entries.emplace(std::move(key), function); }
    void registered_function(const std::string &name) {
        auto builder = std::make_shared<FunctionRegistry::Builder>("NeverBuild", [](const Expression::Children &) -> Expression::Ptr { throw std::runtime_error("precheck bound arguments"); });
        registered->register_function(FunctionIdentifier(name), std::make_shared<ExpressionInfo>("Fixture", name), builder);
    }
};
auto function(std::vector<std::string> name) {
    return std::make_shared<UnresolvedFunction>(std::move(name), Expression::Children{UnresolvedAttribute::quoted("unbound_parameter")}, false);
}
auto project(const std::vector<std::vector<std::string>> &names, Plan child = std::make_shared<OneRowRelation>()) {
    Project::ProjectList list;
    for (size_t i = 0; i < names.size(); ++i) list.push_back(std::make_shared<Alias>(function(names[i]), "call" + std::to_string(i)));
    return std::make_shared<Project>(std::move(list), std::move(child));
}
void catalog_contract() {
    Fixture f; f.add({"db1", "f"}); const auto id = Identifier::of({"db1"}, "f");
    check(f.catalog->function_exists(*id) && f.function->binds == 0 && f.catalog->list_functions({"db1"}).size() == 1, "default exists loads unbound metadata and never binds");
    check(!f.catalog->function_exists(*Identifier::of({"db1"}, "missing")), "only typed NoSuchFunction becomes false");
    for (auto failure : {Catalog::Failure::Namespace, Catalog::Failure::Analysis, Catalog::Failure::Runtime, Catalog::Failure::Unsupported}) {
        f.catalog->failure = failure; bool propagated = false;
        try { f.catalog->function_exists(*id); } catch (const std::exception &) { propagated = true; }
        check(propagated, "namespace/ordinary analysis/runtime/unsupported failures cannot become false");
    }
    try { as_function_catalog(std::make_shared<NonFunctionCatalog>()); throw std::runtime_error("missing capability accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "_LEGACY_ERROR_TEMP_1184" && e.sql_state.empty() && e.parameters.at("ability") == "functions", "source capability error"); }
    PlanSchema schema; schema.fields.push_back({"arg", duckdb::LogicalType::INTEGER, false, {}, {}});
    const auto bound = f.function->bind(schema);
    check(bound->input_types()[0].native_type == duckdb::LogicalType::INTEGER && bound->result_type().native_type == duckdb::LogicalType::INTEGER &&
          bound->is_result_nullable() && bound->is_deterministic(), "native type schema interface and source defaults");
    const auto first = bound->canonical_name(), second = bound->canonical_name();
    check(first != second && first.size() == 36 && first[14] == '4', "default canonical UUID is fresh even for the same object");
}
void cache_and_metadata() {
    Fixture f; f.add({"db1", "f"}); f.registered_function("reg");
    auto plan = project({{"f"}, {"f"}, {"f"}, {"reg"}, {"reg"}});
    auto rule = f.rule(); check(rule.apply(plan) == plan && f.catalog->loads == 1 && f.registered->metadata_calls == 5 && f.function->binds == 0,
        "external success cached per apply; every occurrence still checks registered metadata; original unbound tree retained");
    check(rule.apply(plan) == plan && f.catalog->loads == 2 && f.registered->metadata_calls == 10, "cache does not persist across apply");
    f.catalog->entries.clear();
    try { rule.apply(plan); throw std::runtime_error("old cache survived catalog removal"); }
    catch (const AnalysisException &e) { check(e.condition == "UNRESOLVED_ROUTINE", "subsequent invocation observes changed catalog"); }
    for (bool sensitive : {false, true}) {
        Fixture names; names.add({"db1", "F"}); names.add({"DB1", "f"});
        auto q = project({{"db1", "F"}, {"DB1", "f"}}); auto r = names.rule(sensitive); r.apply(q);
        check(names.catalog->loads == (sensitive ? 2 : 1) && names.catalog->requests[0] == std::vector<std::string>({"db1", "F"}), "case policy only normalizes full cache key, never actual Identifier");
        check(r.normalize_func_name({"Catalog", "DB", "Func"}) == (sensitive ? std::vector<std::string>{"Catalog", "DB", "Func"} : std::vector<std::string>{"catalog", "db", "func"}), "all key segments participate in normalization");
    }
    Fixture namespaces; namespaces.add({"db1", "f"}); namespaces.add({"db2", "f"}); namespaces.rule().apply(project({{"db1", "f"}, {"db2", "f"}}));
    check(namespaces.catalog->loads == 2, "same function in distinct namespaces is not collapsed");
}
class HintHandler final : public HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const Expression::Children &) override { throw std::runtime_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { throw std::runtime_error("unexpected hint"); }
    void join_not_found_for_join_hint(const HintInfo &) override { throw std::runtime_error("unexpected hint"); }
    void join_hint_not_supported(const HintInfo &, const std::string &) override { throw std::runtime_error("unexpected hint"); }
    void hint_overridden(const HintInfo &) override { throw std::runtime_error("unexpected hint"); }
};
class EarlyHost final : public Analyzer {
public:
    explicit EarlyHost(Fixture &f) : Analyzer(f.manager, config(f)) {}
    std::vector<Batch> actual_early_batches() const { return early_batches(); }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("early fixture has no full checks"); }
protected:
    std::vector<Batch> batches() const override { return early_batches(); }
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("early fixture has no views"); }
private:
    static AnalyzerSettings config(Fixture &f) { AnalyzerSettings s; s.hint_error_handler = std::make_shared<HintHandler>(); s.internal_function_registry = f.internal; s.rule_executor.testing = true; return s; }
};
void errors_and_batch() {
    const auto diagnostic = QueryCompilationErrors::unresolved_routine_error(std::vector<std::string>{"__auto_generated_subquery_name", "with.dot"},
        {"system.builtin", "`a.b`.c"}, Origin{});
    check(diagnostic.parameters.at("routineName") == "`with.dot`" && diagnostic.parameters.at("searchPath") == "[`system`.`builtin`, `a.b`.`c`]",
          "source SQL id string parser, literal sequence parts and automatic alias cleanup are distinct");
    Fixture f; f.registered_function("reg");
    auto other = std::make_shared<Catalog>();
    f.settings->registrations.emplace("prod", CatalogRegistration{[other] { return other; }, CaseInsensitiveStringMap{}});
    Origin origin; origin.line = 9; origin.start_index = 12; origin.stop_index = 18;
    auto missing = CurrentOrigin::with_origin(origin, [&] { return project({{"prod", "other_ns", "absent"}}, std::make_shared<UnresolvedRelation>(std::vector<std::string>{"missing_table"})); });
    try { f.rule().apply(missing); throw std::runtime_error("undefined function accepted"); }
    catch (const AnalysisException &e) {
        check(e.condition == "UNRESOLVED_ROUTINE" && e.sql_state == "42883" && e.origin.line == 9 && e.origin.start_index == 12 &&
            e.parameters.at("routineName") == "`prod`.`other_ns`.`absent`" &&
            e.parameters.at("searchPath") == "[`system`.`builtin`, `system`.`session`, `prod`.`db1`]", "function error precedes unresolved relation and retains origin/original name/current namespace search path");
    }
    auto no_functions = std::make_shared<NonFunctionCatalog>();
    f.settings->registrations.emplace("no_functions", CatalogRegistration{[no_functions] { return no_functions; }, CaseInsensitiveStringMap{}});
    try { f.rule().apply(project({{"no_functions", "f"}})); throw std::runtime_error("catalog capability silently ignored"); }
    catch (const AnalysisException &e) { check(e.condition == "_LEGACY_ERROR_TEMP_1184", "capability failure not remapped to unresolved routine"); }
    auto marked = project({{"absent"}}); marked->set_analyzed(); const int loads = f.catalog->loads;
    check(f.rule().apply(marked) == marked && f.catalog->loads == loads, "analyzed subtree bypasses precheck");
    EarlyHost host(f); auto batches = host.actual_early_batches();
    std::vector<std::string> names; for (const auto &batch : batches) names.push_back(batch.name);
    check(names == std::vector<std::string>({"Substitution", "Disable Hints", "Hints", "Simple Sanity Check", "Keep Legacy Outputs"}) &&
        batches[3].strategy.kind == EarlyHost::Strategy::Kind::Once && batches[3].rules[0]->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$LookupFunctions", "all five source early batches in original order");
    auto input = project({{"reg"}}); auto result = AnalysisHelperContext::mark_in_analyzer([&] { return host.execute(input); });
    check(result == input && !result->analyzed() && !AnalysisHelperContext::in_analyzer(), "real early batch chain preserves unresolved function, does not accept SQL and restores scope");
}
}
int main() { cspark::test::initialize_planner_conf();
    try { catalog_contract(); cache_and_metadata(); errors_and_batch(); std::cout << "LookupFunctions contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
