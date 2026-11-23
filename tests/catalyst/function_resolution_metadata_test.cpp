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
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Info = FunctionRegistry::Info;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
struct MetadataFailure : std::runtime_error { MetadataFailure() : std::runtime_error("metadata failed") {} };
class Registry : public SimpleFunctionRegistry {
public:
    using SimpleFunctionRegistry::lookup_function;
    mutable int reads = 0;
    bool fail = false;
    Info lookup_function(const FunctionIdentifier &id) const override {
        ++reads; if (fail) throw MetadataFailure(); return SimpleFunctionRegistry::lookup_function(id);
    }
};
class Session final : public SessionCatalog {
public:
    using SessionCatalog::SessionCatalog;
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &name, const std::function<void(const std::string &)> &f) override { f(name); }
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override { throw std::logic_error("metadata fixture must not load catalog"); }
    std::string name() const override { return "spark_catalog"; }
};
struct Fixture {
    std::shared_ptr<Registry> builtin = std::make_shared<Registry>(), registered = std::make_shared<Registry>(), internal = std::make_shared<Registry>();
    std::shared_ptr<Session> session = std::make_shared<Session>(registered, builtin);
    std::shared_ptr<CatalogManager> manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), session);
    std::shared_ptr<RelationResolution> relations = std::make_shared<RelationResolution>(manager, [](const std::string &a, const std::string &b) { return a == b; });
    FunctionResolution resolution{manager, relations, internal};
    static Info add(Registry &registry, const std::string &name) {
        auto info = std::make_shared<ExpressionInfo>("MetadataFixture", name);
        auto builder = std::make_shared<FunctionRegistry::Builder>("NeverBuild", [](const Expression::Children &) -> Expression::Ptr {
            throw std::runtime_error("metadata lookup invoked builder");
        });
        registry.register_function(FunctionIdentifier(name), info, builder); return info;
    }
};
auto unresolved(const std::string &name, bool internal) {
    return std::make_shared<UnresolvedFunction>(std::vector<std::string>{name}, Expression::Children{}, false,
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
        check(f.resolution.lookup_builtin_or_temp_function({"BuIlTiN"}) == session_builtin && refs->empty(), "builtin classification bypasses temp capture and reads session registry");
        check(f.resolution.lookup_builtin_or_temp_function({"TmP"}) == temp && refs->count("TmP") && !refs->count("tmp"), "successful temp lookup records raw spelling");
        check(!f.resolution.lookup_builtin_or_temp_function({"absent"}) && !refs->count("absent"), "missing temp not captured");
        Fixture::add(*f.builtin, "orphan");
        check(!f.resolution.lookup_builtin_or_temp_function({"orphan"}) && !refs->count("orphan"), "builtin metadata is classification, not fallback authority for missing session entry");
        const int reads = f.builtin->reads + f.registered->reads;
        const auto before = *refs;
        check(FunctionRegistry::builtin_operators().size() == 4, "exact source virtual operators");
        for (const auto &name : {"<>", "!=", "CASE", "||"}) {
            auto info = f.resolution.lookup_builtin_or_temp_function({name});
            check(info && !info->get_class_name() && !info->get_db() && info->get_source() == "built-in" && !info->get_usage().empty(), "virtual operator has source metadata and no builder identity");
        }
        check(f.builtin->reads + f.registered->reads == reads && *refs == before, "virtual operators precede registry/view bookkeeping");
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
            check(refs != original_refs && f.resolution.lookup_builtin_or_temp_function({"TmP"}) == temp, "view uses recorded temporary names in its own context");
            const int prior = f.registered->reads;
            check(!f.resolution.lookup_builtin_or_temp_function({"tmp"}) && !f.resolution.lookup_builtin_or_temp_function({"late_shadow"}) &&
                  f.registered->reads == prior, "raw membership blocks unrecorded/case-changed temp before registry access");
            check(f.resolution.lookup_builtin_or_temp_function({"BuIlTiN"}) == b && *refs == std::set<std::string>{"TmP"}, "builtin visible in view without altering recorded temp references");
            AnalysisContext::ViewMetadata nested; nested.catalog_and_namespace = {"cat", "ns"};
            AnalysisContext::with_analysis_context(nested, 100, [&] {
                check(!f.resolution.lookup_builtin_or_temp_function({"TmP"}), "empty nested view metadata does not inherit temp permission");
            });
            check(AnalysisContext::get()->values().referred_temp_function_names == refs, "nested view restores exact parent references");
        });
        check(AnalysisContext::get() == original && original_refs->empty(), "view lookup does not leak references into outer query");
        f.registered->fail = true;
        try {
            AnalysisContext::with_analysis_context(view, 100, [&] { f.resolution.lookup_builtin_or_temp_function({"TmP"}); });
            throw std::runtime_error("metadata failure swallowed");
        } catch (const MetadataFailure &) {}
        check(AnalysisContext::get() == original && original_refs->empty(), "lookup failure restores context and records no successful temp");
        f.registered->fail = false;
        check(f.resolution.lookup_builtin_or_temp_function({"tmp"}) == temp, "catalog lock is usable after lookup failure");
    });
}
void dispatch_and_rejection() {
    AnalysisContext::with_new_analysis_context([] {
        Fixture f; auto temp = Fixture::add(*f.registered, "tmp"); auto internal = Fixture::add(*f.internal, "secret");
        check(f.resolution.lookup_builtin_or_temp_function({"secret"}, unresolved("secret", true)) == internal, "internal metadata uses separate real registry");
        const int session_reads = f.registered->reads, builtin_reads = f.builtin->reads;
        check(!f.resolution.lookup_builtin_or_temp_function({"tmp"}, unresolved("tmp", true)) && f.registered->reads == session_reads &&
            f.builtin->reads == builtin_reads && !AnalysisContext::get()->values().referred_temp_function_names->count("tmp"), "internal miss never falls back or captures temp");
        check(f.resolution.lookup_builtin_or_temp_function({"tmp"}, unresolved("tmp", false)) == temp, "ordinary unresolved function takes session path");
        const int internal_reads = f.internal->reads;
        check(!f.resolution.lookup_builtin_or_temp_function({"db", "secret"}, unresolved("secret", true)) &&
              !f.resolution.lookup_builtin_or_temp_function({}) && f.internal->reads == internal_reads, "non-single-part names bypass metadata registries");
        check(!f.resolution.lookup_builtin_or_temp_table_function({"db", "tvf"}), "qualified table function not local lookup");
        unsupported([&] { f.resolution.lookup_builtin_or_temp_table_function({"tvf"}); });
        FunctionResolution missing_internal(f.manager, f.relations);
        unsupported([&] { missing_internal.lookup_builtin_or_temp_function({"secret"}, unresolved("secret", true)); });
        check(missing_internal.lookup_builtin_or_temp_function({"tmp"}) == temp, "missing internal does not block ordinary configured session path");
        Session unconfigured;
        check(bool(unconfigured.lookup_builtin_or_temp_function("CASE")), "virtual operators need no builder registry configuration");
        unsupported([&] { unconfigured.lookup_builtin_or_temp_function("f"); });
        unsupported([&] { f.resolution.lookup_builtin_or_temp_function({u8"Ü"}); });
        f.builtin->fail = true;
        try { f.resolution.lookup_builtin_or_temp_function({"tmp"}); throw std::runtime_error("builtin classification failure swallowed"); }
        catch (const MetadataFailure &) {}
    });
    auto literal = std::make_shared<Literal>(duckdb::Value::INTEGER(1));
    auto unresolved_body = unresolved("body", false);
    auto lambda = std::make_shared<LambdaFunction>(unresolved_body, LambdaFunction::Arguments{});
    check(!FunctionResolution::has_lambda_and_resolved_arguments({}) && !FunctionResolution::has_lambda_and_resolved_arguments({literal}), "helper requires an actual lambda");
    check(FunctionResolution::has_lambda_and_resolved_arguments({lambda, literal}) && !FunctionResolution::has_lambda_and_resolved_arguments({lambda, unresolved_body}),
          "helper accepts lambda shape but requires all non-lambda arguments resolved; it is not a binding certificate");
}
}
int main() {
    try { ordinary_and_operators(); view_context(); dispatch_and_rejection(); std::cout << "Function metadata contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
