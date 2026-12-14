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
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Closure,class... Args> auto make_closure(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return Closure::make(access,std::forward<Args>(args)...);}

using namespace lemo::catalyst;
using Info = FunctionRegistry::Info;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
struct MetadataFailure : std::runtime_error { MetadataFailure() : std::runtime_error("metadata failed") {} };
class Registry final:public SimpleFunctionRegistry {
    struct GCArgs{RegistryGCArgs base;std::tuple<int,bool> fields;};friend struct lemo::catalyst::NodeFactory<Registry>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{0,false}};}
public:
    Registry(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SimpleFunctionRegistry(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SimpleFunctionRegistry::Trace(v);fields_.Trace(v);}
    using SimpleFunctionRegistry::lookup_function;int reads()const{return fields_.get<0>();}void fail(bool value)const{fields_.get<1>()=value;}
    Info lookup_function(const FunctionIdentifier &id)const override{++fields_.get<0>();if(fields_.get<1>())throw MetadataFailure();return SimpleFunctionRegistry::lookup_function(id);}
private:mutable PlanningFields<int,bool> fields_;
};
class Session final:public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const FunctionRegistry> registry={},PlanningBorrow<const FunctionRegistry> builtin={},PlanningBorrow<const TableFunctionRegistry> tables={},PlanningBorrow<const TableFunctionRegistry> builtin_tables={}){return {prepare_base(access,registry,builtin,tables,builtin_tables)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &f)const override{f(name);}
};
class Plugin final:public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{throw std::logic_error("metadata fixture must not load catalog");}
    std::string name()const override{return "spark_catalog";}
};
RelationResolution::NameComparator exact_names(){return make_closure<RelationResolution::NameComparator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
struct Fixture {
    PlanningBorrow<const Registry> builtin = make_node<Registry>(), registered = make_node<Registry>(), internal = make_node<Registry>();
    PlanningBorrow<const Session> session = make_node<Session>(registered, builtin);
    PlanningBorrow<const CatalogManager> manager = make_node<CatalogManager>(make_node<Plugin>(), session);
    PlanningBorrow<const RelationResolution> relations = make_node<RelationResolution>(manager, exact_names());
    PlanningBorrow<const FunctionResolution> resolution=make_node<FunctionResolution>(manager,relations,internal);
    static Info add(const Registry &registry, const std::string &name) {
        auto info = make_node<ExpressionInfo>("MetadataFixture", name);
        auto builder = make_node<FunctionRegistry::Builder>("NeverBuild", make_closure<PlanningClosure<Expression::Ptr(const Expression::Children &)>>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &)->Expression::Ptr{throw std::runtime_error("metadata lookup invoked builder");}));
        registry.register_function(FunctionIdentifier(name), info, builder); return info;
    }
};
auto unresolved(const std::string &name, bool internal) {
    return make_node<UnresolvedFunction>(std::vector<std::string>{name}, Expression::Children{}, false,
        std::nullopt, false, SortOrder::Ordering{}, internal);
}
template<class F> void unsupported(F action) {
    try { action(); throw std::runtime_error("missing dependency accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
}
void ordinary_and_operators() {
    AnalysisContext::with_new_analysis_context([] {
        Fixture f;
        auto builtin = Fixture::add(*f.builtin, "builtin");
        auto session_builtin = Fixture::add(*f.registered, "builtin");
        auto temp = Fixture::add(*f.registered, "tmp");
        const auto refs = AnalysisContext::get()->values().referred_temp_function_names;
        check(f.resolution->lookup_builtin_or_temp_function({"BuIlTiN"}) == session_builtin && refs->empty(), "builtin classification bypasses temp capture and reads session registry");
        check(f.resolution->lookup_builtin_or_temp_function({"TmP"}) == temp && refs->count("TmP") && !refs->count("tmp"), "successful temp lookup records raw spelling");
        check(!f.resolution->lookup_builtin_or_temp_function({"absent"}) && !refs->count("absent"), "missing temp not captured");
        Fixture::add(*f.builtin, "orphan");
        check(!f.resolution->lookup_builtin_or_temp_function({"orphan"}) && !refs->count("orphan"), "builtin metadata is classification, not fallback authority for missing session entry");
        const int reads = f.builtin->reads() + f.registered->reads();
        const std::set<std::string> before{"TmP"};
        check(*refs==before,"complete temporary reference contents before virtual operator metadata");
        check(FunctionRegistry::builtin_operators().size() == 4, "exact source virtual operators");
        for (const auto &name : {"<>", "!=", "CASE", "||"}) {
            auto info = f.resolution->lookup_builtin_or_temp_function({name});
            check(info && !info->get_class_name() && !info->get_db() && info->get_source() == "built-in" && !info->get_usage().empty(), "virtual operator has source metadata and no builder identity");
        }
        check(f.builtin->reads() + f.registered->reads() == reads && *refs == before, "virtual operators precede registry/view bookkeeping");
        check(builtin != session_builtin, "fixture distinguishes classification and loaded metadata");
    });
}
void view_context() {
    AnalysisContext::with_new_analysis_context([] {
        Fixture f; Fixture::add(*f.builtin, "builtin"); auto b = Fixture::add(*f.registered, "builtin");
        auto temp = Fixture::add(*f.registered, "tmp"); Fixture::add(*f.registered, "late_shadow");
        auto original = AnalysisContext::get(); const auto original_refs = original->values().referred_temp_function_names;
        AnalysisContext::ViewMetadata view; view.catalog_and_namespace = {"spark_catalog", "original_db"}; view.referred_temp_function_names = {"TmP"};
        AnalysisContext::with_analysis_context(view, 100, [&] {
            const auto refs = AnalysisContext::get()->values().referred_temp_function_names;
            check(refs != original_refs && f.resolution->lookup_builtin_or_temp_function({"TmP"}) == temp, "view uses recorded temporary names in its own context");
            const int prior = f.registered->reads();
            check(!f.resolution->lookup_builtin_or_temp_function({"tmp"}) && !f.resolution->lookup_builtin_or_temp_function({"late_shadow"}) &&
                  f.registered->reads() == prior, "raw membership blocks unrecorded/case-changed temp before registry access");
            check(f.resolution->lookup_builtin_or_temp_function({"BuIlTiN"}) == b && *refs == std::set<std::string>{"TmP"}, "builtin visible in view without altering recorded temp references");
            AnalysisContext::ViewMetadata nested; nested.catalog_and_namespace = {"cat", "ns"};
            AnalysisContext::with_analysis_context(nested, 100, [&] {
                check(!f.resolution->lookup_builtin_or_temp_function({"TmP"}), "empty nested view metadata does not inherit temp permission");
            });
            check(AnalysisContext::get()->values().referred_temp_function_names == refs, "nested view restores exact parent references");
        });
        check(AnalysisContext::get() == original && original_refs->empty(), "view lookup does not leak references into outer query");
        f.registered->fail(true);
        try {
            AnalysisContext::with_analysis_context(view, 100, [&] { f.resolution->lookup_builtin_or_temp_function({"TmP"}); });
            throw std::runtime_error("metadata failure swallowed");
        } catch (const MetadataFailure &) {}
        check(AnalysisContext::get() == original && original_refs->empty(), "lookup failure restores context and records no successful temp");
        f.registered->fail(false);
        check(f.resolution->lookup_builtin_or_temp_function({"tmp"}) == temp, "catalog lock is usable after lookup failure");
    });
}
void dispatch_and_rejection() {
    AnalysisContext::with_new_analysis_context([] {
        Fixture f; auto temp = Fixture::add(*f.registered, "tmp"); auto internal = Fixture::add(*f.internal, "secret");
        check(f.resolution->lookup_builtin_or_temp_function({"secret"}, unresolved("secret", true)) == internal, "internal metadata uses separate real registry");
        const int session_reads = f.registered->reads(), builtin_reads = f.builtin->reads();
        check(!f.resolution->lookup_builtin_or_temp_function({"tmp"}, unresolved("tmp", true)) && f.registered->reads() == session_reads &&
            f.builtin->reads() == builtin_reads && !AnalysisContext::get()->values().referred_temp_function_names->count("tmp"), "internal miss never falls back or captures temp");
        check(f.resolution->lookup_builtin_or_temp_function({"tmp"}, unresolved("tmp", false)) == temp, "ordinary unresolved function takes session path");
        const int internal_reads = f.internal->reads();
        check(!f.resolution->lookup_builtin_or_temp_function({"db", "secret"}, unresolved("secret", true)) &&
              !f.resolution->lookup_builtin_or_temp_function({}) && f.internal->reads() == internal_reads, "non-single-part names bypass metadata registries");
        check(!f.resolution->lookup_builtin_or_temp_table_function({"db", "tvf"}), "qualified table function not local lookup");
        unsupported([&] { f.resolution->lookup_builtin_or_temp_table_function({"tvf"}); });
        auto missing_internal=make_node<FunctionResolution>(f.manager,f.relations);
        unsupported([&] { missing_internal->lookup_builtin_or_temp_function({"secret"}, unresolved("secret", true)); });
        check(missing_internal->lookup_builtin_or_temp_function({"tmp"}) == temp, "missing internal does not block ordinary configured session path");
        auto unconfigured=make_node<Session>();
        check(bool(unconfigured->lookup_builtin_or_temp_function("CASE")), "virtual operators need no builder registry configuration");
        unsupported([&] { unconfigured->lookup_builtin_or_temp_function("f"); });
        unsupported([&] { f.resolution->lookup_builtin_or_temp_function({u8"Ü"}); });
        f.builtin->fail(true);
        try { f.resolution->lookup_builtin_or_temp_function({"tmp"}); throw std::runtime_error("builtin classification failure swallowed"); }
        catch (const MetadataFailure &) {}
    });
    auto literal = make_node<Literal>(duckdb::Value::INTEGER(1));
    auto unresolved_body = unresolved("body", false);
    auto lambda = make_node<LambdaFunction>(unresolved_body, LambdaFunction::Arguments{});
    check(!FunctionResolution::has_lambda_and_resolved_arguments({}) && !FunctionResolution::has_lambda_and_resolved_arguments({literal}), "helper requires an actual lambda");
    check(FunctionResolution::has_lambda_and_resolved_arguments({lambda, literal}) && !FunctionResolution::has_lambda_and_resolved_arguments({lambda, unresolved_body}),
          "helper accepts lambda shape but requires all non-lambda arguments resolved; it is not a binding certificate");
}
}

TEST(CatalystFunctionResolutionMetadata, OrdinaryAndOperators) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { ordinary_and_operators(); });
}

TEST(CatalystFunctionResolutionMetadata, ViewContext) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { view_context(); });
}

TEST(CatalystFunctionResolutionMetadata, DispatchAndRejection) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { dispatch_and_rejection(); });
}


TEST(CatalystFunctionResolutionMetadata, TemporaryDropRequiresCompleteRegistriesAndProtectsBuiltins) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        const auto scalars = make_node<Registry>(), builtins = make_node<Registry>();
        const auto tables = make_node<SimpleTableFunctionRegistry>();
        const auto original = Fixture::add(*scalars, "temporary");
        const auto incomplete = make_node<Session>(scalars, builtins);
        EXPECT_THROW(incomplete->drop_temporary_function("temporary", true), UnsupportedAnalysisPath);
        EXPECT_EQ(scalars->lookup_function(FunctionIdentifier("temporary")), original);
        const auto session = make_node<Session>(scalars, builtins, tables);
        Fixture::add(*builtins, "protected");
        const auto protected_info = Fixture::add(*scalars, "protected");
        try {
            session->drop_temporary_function("protected", true);
            FAIL() << "IF EXISTS removed a built-in function";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "_LEGACY_ERROR_TEMP_1255");
            EXPECT_EQ(error.parameters.at("functionName"), "protected");
        }
        EXPECT_EQ(scalars->lookup_function(FunctionIdentifier("protected")), protected_info);
        EXPECT_TRUE(builtins->function_exists(FunctionIdentifier("protected")));
        session->drop_temporary_function("temporary", false);
        EXPECT_FALSE(scalars->function_exists(FunctionIdentifier("temporary")));
        EXPECT_NO_THROW(session->drop_temporary_function("temporary", true));
        try {
            session->drop_temporary_function("missing`name", false);
            FAIL() << "missing temporary function accepted without IF EXISTS";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "ROUTINE_NOT_FOUND");
            EXPECT_EQ(error.sql_state, "42883");
            EXPECT_EQ(error.parameters.at("routineName"), "`missing``name`");
        }
    });
}


TEST(CatalystFunctionResolutionMetadata, TableFunctionViewGateAndDescriptionFallbackUseActualRegistries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &access) {
        AnalysisContext::with_new_analysis_context([&] {
            const auto scalars = make_node<Registry>(), builtins = make_node<Registry>();
            const auto tables = make_node<SimpleTableFunctionRegistry>();
            const auto builtin_tables = make_node<SimpleTableFunctionRegistry>();
            const auto session = make_node<Session>(scalars, builtins, tables, builtin_tables);
            const auto plan = make_node<OneRowRelation>();
            using Build = PlanningClosure<LogicalPlan::Ptr(const Expression::Children &)>;
            const auto builder = make_node<TableFunctionRegistry::Builder>("TableMetadataFixture",
                Build::make(access, LogicalPlan::Ptr(plan),
                    [](PlanningOwnerAccess &, const LogicalPlan::Ptr &captured, const Expression::Children &args) {
                        if (!args.empty()) throw std::invalid_argument("table fixture takes no arguments");
                        return captured;
                    }));
            const auto info = make_node<ExpressionInfo>("TableMetadataFixture", "TvF");
            tables->register_function(FunctionIdentifier("TvF"), info, builder);
            const auto refs = AnalysisContext::get()->values().referred_temp_function_names;
            EXPECT_EQ(session->lookup_builtin_or_temp_table_function("TvF"), info);
            EXPECT_EQ(*refs, std::set<std::string>{"TvF"});
            EXPECT_EQ(session->resolve_builtin_or_temp_table_function("TvF", {}), plan);
            EXPECT_FALSE(session->lookup_builtin_or_temp_table_function("missing"));
            EXPECT_EQ(refs->count("missing"), 0U);
            const auto scalar_info = Fixture::add(*scalars, "TvF");
            EXPECT_EQ(session->lookup_registered_function_description("TvF"), scalar_info);
            scalars->drop_function(FunctionIdentifier("TvF"));
            EXPECT_EQ(session->lookup_registered_function_description("TvF"), info);
            AnalysisContext::ViewMetadata view;
            view.catalog_and_namespace = {"cat", "db"};
            view.referred_temp_function_names = {"TvF"};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                EXPECT_EQ(session->lookup_builtin_or_temp_table_function("TvF"), info);
                EXPECT_FALSE(session->lookup_builtin_or_temp_table_function("tvf"));
                EXPECT_FALSE(session->resolve_builtin_or_temp_table_function("tvf", {}));
                EXPECT_EQ(session->resolve_builtin_or_temp_table_function("TvF", {}), plan);
                builtin_tables->register_function(FunctionIdentifier("TvF"), info, builder);
                EXPECT_EQ(session->lookup_builtin_or_temp_table_function("tvf"), info);
                EXPECT_EQ(session->resolve_builtin_or_temp_table_function("tvf", {}), plan);
                EXPECT_EQ(*AnalysisContext::get()->values().referred_temp_function_names,
                          std::set<std::string>{"TvF"});
            });
            EXPECT_EQ(AnalysisContext::get()->values().referred_temp_function_names, refs);
            session->drop_temporary_function("TvF", false);
            EXPECT_FALSE(tables->function_exists(FunctionIdentifier("TvF")));
        });
    });
}


TEST(CatalystFunctionResolutionMetadata, UnconfiguredPersistentAndPartitionCapabilitiesRefuseExplicitly) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        const auto session = make_node<Session>();
        EXPECT_THROW(session->resolve_persistent_function(FunctionIdentifier("f", "db"), {}), UnsupportedAnalysisPath);
        EXPECT_THROW(session->resolve_persistent_table_function(FunctionIdentifier("f", "db"), {}), UnsupportedAnalysisPath);
        EXPECT_THROW(session->lookup_function(FunctionIdentifier("f", "db"), {}), UnsupportedAnalysisPath);
        EXPECT_THROW(session->get_raw_local_or_global_temp_view({"v"}), UnsupportedAnalysisPath);
        EXPECT_THROW(session->is_temp_view({"v"}), UnsupportedAnalysisPath);
        EXPECT_THROW(session->list_partitions(TableIdentifier("t", "db"), std::nullopt), UnsupportedAnalysisPath);
        EXPECT_THROW(session->list_partitions_by_filter(TableIdentifier("t", "db"), {}), UnsupportedAnalysisPath);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
