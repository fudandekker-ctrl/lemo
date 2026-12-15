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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/lookup_functions.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include <utility>
namespace lookup_functions_fixture {struct NameLess{bool operator()(const std::vector<std::string> &a,const std::vector<std::string> &b)const{return a<b;}};}
namespace lemo::catalyst {template<>struct PlanningNativePolicy<lookup_functions_fixture::NameLess>:std::true_type {};}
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
class Bound final : public BoundFunction {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Bound>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Bound(PlanningOwnerAccess &access,GCArgs &&)noexcept:BoundFunction(access){}
    std::string name()const override{return "native signature fixture";}
    std::vector<AnnotatedType> input_types()const override{return {AnnotatedType(duckdb::LogicalType::INTEGER)};}
    AnnotatedType result_type()const override{return AnnotatedType(duckdb::LogicalType::INTEGER);}
};
class Unbound final : public UnboundFunction {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Unbound>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    Unbound(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnboundFunction(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnboundFunction::Trace(v);fields_.Trace(v);}
    int binds()const{return fields_.get<0>();}
    std::string name()const override{return "unbound fixture";}
    std::string description()const override{return "metadata only";}
    PlanningBorrow<const BoundFunction> bind(const PlanSchema &schema)const override{
        ++fields_.get<0>();
        if(schema.fields.size()!=1 || schema.fields[0].data_type.id()!=duckdb::LogicalTypeId::INTEGER)throw UnsupportedAnalysisPath("fixture input type");
        return make_node<Bound>();
    }
private:mutable PlanningFields<int> fields_;
};
class Catalog final : public CatalogPlugin,public FunctionCatalog {
public:enum class Failure{None,Namespace,Analysis,Runtime,Unsupported};
private:
    using Entries=std::map<std::vector<std::string>,cppgc::Member<const UnboundFunction>,lookup_functions_fixture::NameLess>;
    struct GCArgs{std::tuple<Failure,int,std::vector<std::vector<std::string>>,Entries,std::string> fields;};friend struct lemo::catalyst::NodeFactory<Catalog>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Failure::None,0,std::vector<std::vector<std::string>>{},Entries{},"spark_catalog"}};}
public:
    Catalog(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);FunctionCatalog::Trace(v);fields_.Trace(v);}
    void failure(Failure value)const{fields_.get<0>()=value;}int loads()const{return fields_.get<1>();}
    const std::vector<std::vector<std::string>> &requests()const{return fields_.get<2>();}
    void add(std::vector<std::string> key,PlanningBorrow<const UnboundFunction> value)const{auto access=CurrentAccess::get();fields_.get<3>().emplace(std::move(key),access.member(value));}
    void clear()const{fields_.get<3>().clear();}
    void initialize(std::string n,CaseInsensitiveStringMap)const override{fields_.get<4>()=std::move(n);}
    std::string name()const override{return fields_.get<4>();}
    std::vector<std::shared_ptr<const Identifier>> list_functions(const std::vector<std::string> &ns)const override{
        std::vector<std::shared_ptr<const Identifier>> result;
        for(const auto &entry:fields_.get<3>())if(std::vector<std::string>(entry.first.begin(),entry.first.end()-1)==ns)result.push_back(Identifier::of(ns,entry.first.back()));return result;
    }
    PlanningBorrow<const UnboundFunction> load_function(const Identifier &id)const override{
        ++fields_.get<1>();auto key=id.name_space();key.push_back(id.name());fields_.get<2>().push_back(key);
        if(fields_.get<0>()==Failure::Namespace)throw NoSuchNamespaceException(id.name_space());
        if(fields_.get<0>()==Failure::Analysis)throw AnalysisException("ROUTINE_NOT_FOUND","42883",{},Origin{},"ordinary analysis exception");
        if(fields_.get<0>()==Failure::Runtime)throw std::runtime_error("catalog failure");
        if(fields_.get<0>()==Failure::Unsupported)throw UnsupportedAnalysisPath("catalog implementation");
        const auto found=fields_.get<3>().find(key);if(found==fields_.get<3>().end())throw NoSuchFunctionException(id);
        auto access=CurrentAccess::get();return access.local(found->second);
    }
private:mutable PlanningFields<Failure,int,std::vector<std::vector<std::string>>,Entries,std::string> fields_;
};
class NonFunctionCatalog final : public CatalogPlugin {
    struct GCArgs{std::tuple<std::string> fields;};friend struct lemo::catalyst::NodeFactory<NonFunctionCatalog>;static GCArgs prepare(PlanningOwnerAccess &){return {{"no_functions"}};}
public:
    NonFunctionCatalog(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string n,CaseInsensitiveStringMap)const override{fields_.get<0>()=std::move(n);}
    std::string name()const override{return fields_.get<0>();}
private:mutable PlanningFields<std::string> fields_;
};
class Registry final : public SimpleFunctionRegistry {
    struct GCArgs{RegistryGCArgs base;std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Registry>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{0}};}
public:
    Registry(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SimpleFunctionRegistry(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SimpleFunctionRegistry::Trace(v);fields_.Trace(v);}
    using SimpleFunctionRegistry::lookup_function;
    int metadata_calls()const{return fields_.get<0>();}
    Info lookup_function(const FunctionIdentifier &id)const override{++fields_.get<0>();return SimpleFunctionRegistry::lookup_function(id);}
private:mutable PlanningFields<int> fields_;
};
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<std::string> fields;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const FunctionRegistry> registered,PlanningBorrow<const FunctionRegistry> builtins){return {prepare_base(access,registered,builtins),{"db1"}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return fields_.get<0>();}
    void set_current_database(const std::string &name)const override{fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check_name)const override{check_name(name);fields_.get<0>()=name;}
private:mutable PlanningFields<std::string> fields_;
};
RelationResolution::NameComparator exact_names(){return make_closure<RelationResolution::NameComparator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
template<class T>CatalogRegistration registration(PlanningBorrow<const T> value){return {make_closure<CatalogFactory>(std::tuple{value},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const T>> &captures)->PlanningBorrow<const CatalogPlugin>{return std::get<0>(captures);}),CaseInsensitiveStringMap{}};}
struct Fixture {
    PlanningBorrow<const Catalog> catalog = make_node<Catalog>();
    PlanningBorrow<const Registry> registered = make_node<Registry>(), builtins = make_node<Registry>(), internal = make_node<Registry>();
    PlanningBorrow<const Session> session = make_node<Session>(registered, builtins);
    PlanningBorrow<const CatalogManagerSettings> settings = make_node<CatalogManagerSettings>();
    PlanningBorrow<const CatalogManager> manager = make_node<CatalogManager>(catalog, session, settings);
    PlanningBorrow<const RelationResolution> relations = make_node<RelationResolution>(manager, exact_names());
    PlanningBorrow<const FunctionResolution> functions = make_node<FunctionResolution>(manager, relations, internal);
    PlanningBorrow<const Unbound> function = make_node<Unbound>();
    PlanningBorrow<const LookupFunctions> rule(bool sensitive = false) { return make_node<LookupFunctions>(manager,relations,functions,sensitive); }
    void add(std::vector<std::string> key) { catalog->add(std::move(key),function); }
    void registered_function(const std::string &name) {
        auto builder = make_node<FunctionRegistry::Builder>("NeverBuild", make_closure<PlanningClosure<Expression::Ptr(const Expression::Children &)>>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &)->Expression::Ptr{throw std::runtime_error("precheck bound arguments");}));
        registered->register_function(FunctionIdentifier(name), make_node<ExpressionInfo>("Fixture", name), builder);
    }
};
auto function(std::vector<std::string> name) {
    return make_node<UnresolvedFunction>(std::move(name), Expression::Children{UnresolvedAttribute::quoted("unbound_parameter")}, false);
}
auto project(const std::vector<std::vector<std::string>> &names, Plan child = make_node<OneRowRelation>()) {
    Project::ProjectList list;
    for (size_t i = 0; i < names.size(); ++i) list.push_back(make_node<Alias>(function(names[i]), "call" + std::to_string(i)));
    return make_node<Project>(std::move(list), std::move(child));
}
void catalog_contract() {
    Fixture f; f.add({"db1", "f"}); const auto id = Identifier::of({"db1"}, "f");
    check(f.catalog->function_exists(*id) && f.function->binds() == 0 && f.catalog->list_functions({"db1"}).size() == 1, "default exists loads unbound metadata and never binds");
    check(!f.catalog->function_exists(*Identifier::of({"db1"}, "missing")), "only typed NoSuchFunction becomes false");
    for (auto failure : {Catalog::Failure::Namespace, Catalog::Failure::Analysis, Catalog::Failure::Runtime, Catalog::Failure::Unsupported}) {
        f.catalog->failure(failure); bool propagated = false;
        try { f.catalog->function_exists(*id); } catch (const std::exception &) { propagated = true; }
        check(propagated, "namespace/ordinary analysis/runtime/unsupported failures cannot become false");
    }
    try { as_function_catalog(make_node<NonFunctionCatalog>()); throw std::runtime_error("missing capability accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "_LEGACY_ERROR_TEMP_1184" && e.sql_state.empty() && e.parameters.at("ability") == "functions", "source capability error"); }
    PlanSchema schema; schema.fields.push_back({"arg", duckdb::LogicalType::INTEGER, false, {}, {}});
    const auto bound = f.function->bind(schema);
    check(bound->input_types().at(0).native_type == duckdb::LogicalType::INTEGER && bound->result_type().native_type == duckdb::LogicalType::INTEGER &&
          bound->is_result_nullable() && bound->is_deterministic(), "native type schema interface and source defaults");
    const auto first = bound->canonical_name(), second = bound->canonical_name();
    check(first != second && first.size() == 36 && first[14] == '4', "default canonical UUID is fresh even for the same object");
}
void cache_and_metadata() {
    Fixture f; f.add({"db1", "f"}); f.registered_function("reg");
    auto plan = project({{"f"}, {"f"}, {"f"}, {"reg"}, {"reg"}});
    auto rule = f.rule(); check(rule->apply(plan) == plan && f.catalog->loads() == 1 && f.registered->metadata_calls() == 5 && f.function->binds() == 0,
        "external success cached per apply; every occurrence still checks registered metadata; original unbound tree retained");
    check(rule->apply(plan) == plan && f.catalog->loads() == 2 && f.registered->metadata_calls() == 10, "cache does not persist across apply");
    f.catalog->clear();
    try { rule->apply(plan); throw std::runtime_error("old cache survived catalog removal"); }
    catch (const AnalysisException &e) { check(e.condition == "UNRESOLVED_ROUTINE", "subsequent invocation observes changed catalog"); }
    for (bool sensitive : {false, true}) {
        Fixture names; names.add({"db1", "F"}); names.add({"DB1", "f"});
        auto q = project({{"db1", "F"}, {"DB1", "f"}}); auto r = names.rule(sensitive); r->apply(q);
        check(names.catalog->loads() == (sensitive ? 2 : 1) && names.catalog->requests().at(0) == std::vector<std::string>({"db1", "F"}), "case policy only normalizes full cache key, never actual Identifier");
        check(r->normalize_func_name({"Catalog", "DB", "Func"}) == (sensitive ? std::vector<std::string>{"Catalog", "DB", "Func"} : std::vector<std::string>{"catalog", "db", "func"}), "all key segments participate in normalization");
    }
    Fixture namespaces; namespaces.add({"db1", "f"}); namespaces.add({"db2", "f"}); namespaces.rule()->apply(project({{"db1", "f"}, {"db2", "f"}}));
    check(namespaces.catalog->loads() == 2, "same function in distinct namespaces is not collapsed");
}
class HintHandler final : public HintErrorHandler {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<HintHandler>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    HintHandler(PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &, const Expression::Children &) const override { throw std::runtime_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { throw std::runtime_error("unexpected hint"); }
    void join_not_found_for_join_hint(const HintInfo &) const override { throw std::runtime_error("unexpected hint"); }
    void join_hint_not_supported(const HintInfo &, const std::string &) const override { throw std::runtime_error("unexpected hint"); }
    void hint_overridden(const HintInfo &) const override { throw std::runtime_error("unexpected hint"); }
};
class EarlyHost final : public Analyzer {
public:
private:
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<EarlyHost>;
    static GCArgs prepare(PlanningOwnerAccess &access,Fixture &f){return {prepare_base(access,f.manager,config(f))};}
public:
    EarlyHost(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{Analyzer::Trace(v);}
    std::vector<Batch> actual_early_batches() const { return early_batches(); }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("early fixture has no full checks"); }
protected:
    std::vector<Batch> batches() const override { return early_batches(); }
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("early fixture has no views"); }
private:
    static AnalyzerSettings config(Fixture &f) { AnalyzerSettings s; s.hint_error_handler = make_node<HintHandler>(); s.internal_function_registry = f.internal; s.rule_executor.testing = true; return s; }
};
void errors_and_batch() {
    const auto diagnostic = QueryCompilationErrors::unresolved_routine_error(std::vector<std::string>{"__auto_generated_subquery_name", "with.dot"},
        {"system.builtin", "`a.b`.c"}, Origin{});
    check(diagnostic.parameters.at("routineName") == "`with.dot`" && diagnostic.parameters.at("searchPath") == "[`system`.`builtin`, `a.b`.`c`]",
          "source SQL id string parser, literal sequence parts and automatic alias cleanup are distinct");
    Fixture f; f.registered_function("reg");
    auto other = make_node<Catalog>();
    f.settings->register_catalog("prod",registration(other));
    Origin origin; origin.line = 9; origin.start_index = 12; origin.stop_index = 18;
    auto missing = CurrentOrigin::with_origin(origin, [&] { return project({{"prod", "other_ns", "absent"}}, make_node<UnresolvedRelation>(std::vector<std::string>{"missing_table"})); });
    try { f.rule()->apply(missing); throw std::runtime_error("undefined function accepted"); }
    catch (const AnalysisException &e) {
        check(e.condition == "UNRESOLVED_ROUTINE" && e.sql_state == "42883" && e.origin.line == 9 && e.origin.start_index == 12 &&
            e.parameters.at("routineName") == "`prod`.`other_ns`.`absent`" &&
            e.parameters.at("searchPath") == "[`system`.`builtin`, `system`.`session`, `prod`.`db1`]", "function error precedes unresolved relation and retains origin/original name/current namespace search path");
    }
    auto no_functions = make_node<NonFunctionCatalog>();
    f.settings->register_catalog("no_functions",registration(no_functions));
    try { f.rule()->apply(project({{"no_functions", "f"}})); throw std::runtime_error("catalog capability silently ignored"); }
    catch (const AnalysisException &e) { check(e.condition == "_LEGACY_ERROR_TEMP_1184", "capability failure not remapped to unresolved routine"); }
    auto marked = project({{"absent"}}); marked->set_analyzed(); const int loads = f.catalog->loads();
    check(f.rule()->apply(marked) == marked && f.catalog->loads() == loads, "analyzed subtree bypasses precheck");
    auto host=make_node<EarlyHost>(f); auto batches = host->actual_early_batches();
    std::vector<std::string> names; for (const auto &batch : batches) names.push_back(batch.name);
    check(names == std::vector<std::string>({"Substitution", "Disable Hints", "Hints", "Simple Sanity Check"}) &&
        batches.at(3).strategy.kind == EarlyHost::Strategy::Kind::Once && batches.at(3).rules.at(0)->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$LookupFunctions", "current early batches retain their order without legacy output rewriting");
    auto input = project({{"reg"}}); auto result = AnalysisHelperContext::mark_in_analyzer([&] { return host->execute(input); });
    check(result == input && !result->analyzed() && !AnalysisHelperContext::in_analyzer(), "real early batch chain preserves unresolved function, does not accept SQL and restores scope");
}
}

TEST(CatalystLookupFunctions, CatalogContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { catalog_contract(); });
}

TEST(CatalystLookupFunctions, CacheAndMetadata) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { cache_and_metadata(); });
}

TEST(CatalystLookupFunctions, ErrorsAndBatch) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { errors_and_batch(); });
}

TEST(CatalystLookupFunctions, UnicodeInsensitiveLookupRefusesBeforeExternalProbeWithoutBindingFunction) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture fixture;
        const std::string name = u8"ÜFunction";
        fixture.add({"db1", name});
        const auto input = project({{"db1", name}});
        const auto insensitive = fixture.rule(false);
        try {
            (void)insensitive->apply(input);
            FAIL() << "expected unsupported Unicode ROOT normalization to refuse";
        } catch (const UnsupportedAnalysisPath &error) {
            EXPECT_EQ(error.feature(), "LookupFunctions Unicode ROOT case mapping");
        }
        EXPECT_EQ(fixture.catalog->loads(), 0);
        EXPECT_EQ(fixture.function->binds(), 0);
        EXPECT_FALSE(input->analyzed());
        const auto sensitive = fixture.rule(true);
        EXPECT_EQ(sensitive->normalize_func_name({"Catalog", "db1", name}),
            (std::vector<std::string>{"Catalog", "db1", name}));
        EXPECT_EQ(sensitive->apply(input), input);
        EXPECT_EQ(fixture.catalog->loads(), 1);
        ASSERT_EQ(fixture.catalog->requests().size(), 1U);
        EXPECT_EQ(fixture.catalog->requests()[0], (std::vector<std::string>{"db1", name}));
        EXPECT_EQ(fixture.function->binds(), 0);
        fixture.add({"db1", "ordinary"});
        const auto ordinary = project({{"db1", "ordinary"}});
        EXPECT_EQ(insensitive->apply(ordinary), ordinary);
        EXPECT_EQ(fixture.catalog->loads(), 2);
        EXPECT_EQ(fixture.function->binds(), 0);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
