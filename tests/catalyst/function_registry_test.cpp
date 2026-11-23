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
#include "cspark/catalyst/analysis/function_registry.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <atomic>
#include <chrono>
#include <future>
namespace {
using namespace cspark::catalyst;
using Expr = Expression::Ptr;
using Base = FunctionRegistryBase<Expr>;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
auto integer(int n = 1) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
template<class E, class F> void rejects(F f) {
    bool caught = false; try { f(); } catch (const E &) { caught = true; }
    check(caught, "expected rejection missing");
}
void identifier_and_node_contract() {
    check(FunctionIdentifier("", std::string{}, std::string{}).to_string() == "..", "empty owned identifier parts retain source separators");
    FunctionIdentifier qualified("f`n", "d.b", "cat");
    check(qualified.quoted_string() == "`cat`.`d.b`.`f``n`" && qualified.to_string() == "cat.d.b.f`n" && qualified.name_parts().size() == 3, "source function identity and quoting");
    check(!(FunctionIdentifier("db.f") == FunctionIdentifier("f", "db")), "one-part dotted name is not database-qualified identity");
    rejects<std::invalid_argument>([] { FunctionIdentifier invalid("f", {}, "catalog"); });
    auto argument = integer(1), filter = integer(2);
    auto ordering = std::make_shared<SortOrder>(integer(3), SortDirection::descending());
    for (bool with_filter : {false, true}) for (bool with_order : {false, true}) {
        auto function = std::make_shared<UnresolvedFunction>(std::vector<std::string>{"db", "f"}, Expression::Children{argument}, true,
            with_filter ? std::optional<Expr>(filter) : std::nullopt, true, with_order ? SortOrder::Ordering{ordering} : SortOrder::Ordering{}, true);
        check(!function->resolved() && !function->foldable() && function->pretty_name() == "`db`.`f`" &&
              function->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_FUNCTION), "permanent unresolved descriptor");
        check(function->children().size() == size_t(1 + with_filter + with_order) && function->children()[0] == argument, "source argument/filter/order child layout");
        if (with_filter) check(function->children()[1] == filter, "filter follows arguments");
        auto children = function->children(); children[0] = integer(4);
        if (with_filter) children[1] = integer(5);
        if (with_order) children.back() = std::make_shared<SortOrder>(integer(6), SortDirection::ascending());
        auto copy = std::dynamic_pointer_cast<const UnresolvedFunction>(function->with_new_children(children));
        check(copy && copy->arguments()[0] == children[0] && copy->name_parts() == function->name_parts() &&
              copy->is_distinct() && copy->ignore_nulls() && copy->is_internal() && bool(copy->filter()) == with_filter &&
              copy->ordering_within_group().size() == size_t(with_order), "seven source fields survive rebuilding each child-layout variant");
        if (with_filter) check(*copy->filter() == children[1], "filter rebuilt at original offset");
        if (with_order) {
            check(copy->ordering_within_group()[0] == children.back(), "ordering rebuilt at original offset");
            children.back() = integer(); rejects<std::invalid_argument>([&] { function->with_new_children(children); });
        }
        rejects<std::logic_error>([&] { function->data_type(); }); rejects<std::logic_error>([&] { function->nullable(); });
        auto clone = function->clone(); check(clone->fast_equals(*function) && clone->hash_code() == function->hash_code(), "descriptor clone equality/hash");
    }
}
void info_contract() {
    ExpressionInfo simple("NativeAdapter", "f");
    check(simple.get_name() == "f" && simple.get_usage() == "N/A." && !simple.get_db() && simple.get_extended().find("for f") != std::string::npos, "source missing metadata defaults and placeholder");
    ExpressionInfo full("Adapter", "db", "f", "_FUNC_(x)", "args", "    Examples: _FUNC_()", "    note  ",
                        "math_funcs", "4.0.1", "    old  ", "built-in");
    check(full.get_usage() == "f(x)" && full.get_original_examples().find("_FUNC_") != std::string::npos && full.get_examples().find("f()") != std::string::npos &&
          full.get_extended().find("Note:\n      note") != std::string::npos && full.get_extended().find("Since: 4.0.1") != std::string::npos &&
          full.get_extended().find("Deprecated:\n      old") != std::string::npos && full.get_db() == "db", "complete owned documentation fields");
    ExpressionInfo legacy({}, {}, "f", "_FUNC_", "legacy extended"); check(legacy.get_extended() == "legacy extended", "old extended constructor uses arguments");
    auto make = [](std::string note, std::string group, std::string since, std::string deprecated, std::string source) {
        return ExpressionInfo("Adapter", {}, "f", {}, "", "", std::move(note), std::move(group), std::move(since), std::move(deprecated), std::move(source));
    };
    for (const auto &source : {"built-in", "hive", "python_udf", "scala_udf", "sql_udf", "java_udf", "python_udtf", "internal"})
        check(make("", "", "", "", source).get_source() == source, "source labels retained without claiming these execution engines");
    for (const auto &condition : {"_LEGACY_ERROR_TEMP_3201", "_LEGACY_ERROR_TEMP_3202", "_LEGACY_ERROR_TEMP_3203", "_LEGACY_ERROR_TEMP_3204", "_LEGACY_ERROR_TEMP_3205"}) {
        try {
            const std::string c = condition;
            make(c.back() == '1' ? "bad" : "", c.back() == '2' ? "bad" : "", c.back() == '4' ? "-3.0.0" : "", c.back() == '5' ? "bad" : "", c.back() == '3' ? "bad" : "");
            throw std::runtime_error("invalid metadata accepted");
        } catch (const ExpressionInfoError &e) { check(e.condition == condition && e.parameters.at("exprName") == "f", "source metadata error identity"); }
    }
    check(make("", "", "3.anything", "", "").get_since() == "3.anything", "constructor validates major version only, not full x.y.z");
    rejects<std::invalid_argument>([&] { make("", "", "not-a-number", "", ""); });
    rejects<std::logic_error>([] { ExpressionInfo("Adapter", {}, "f$", "_FUNC_", "").get_usage(); });
}
struct BuilderFailure : std::runtime_error { BuilderFailure() : std::runtime_error("builder failed") {} };
class CountingRegistry : public SimpleFunctionRegistry {
public:
    using SimpleFunctionRegistry::lookup_function;
    mutable std::atomic<int> lookups{0};
    Info lookup_function(const FunctionIdentifier &name) const override { ++lookups; return SimpleFunctionRegistry::lookup_function(name); }
};
class NonCloneRegistry : public SimpleFunctionRegistryBase<Expr>, public FunctionRegistry {};
void registry_contract() {
    int warnings = 0, builds = 0;
    SimpleFunctionRegistry registry([&](const FunctionIdentifier &) { ++warnings; });
    auto builder = std::make_shared<Base::Builder>("NativeBuilderAdapter", [&](const Expression::Children &args) -> Expr { ++builds; return args.at(0); });
    auto info = std::make_shared<ExpressionInfo>("Metadata", "MiXeD");
    registry.register_function(FunctionIdentifier("MiXeD", "DB", "first"), info, builder);
    check(registry.lookup_function(FunctionIdentifier("mixed", "DB", "other")) == info && !registry.lookup_function(FunctionIdentifier("mixed", "db")) && builds == 0,
          "local registry folds function name, retains database spelling, drops catalog, metadata never builds");
    registry.register_function(FunctionIdentifier("mixed", "DB"), info, builder); check(warnings == 0, "same info/builder identity does not warn");
    auto replacement = std::make_shared<ExpressionInfo>("Other", "mixed");
    registry.register_function(FunctionIdentifier("mixed", "DB"), replacement, builder); check(warnings == 1, "replacement updates pair and warns");
    auto argument = integer(); check(registry.lookup_function(FunctionIdentifier("MIXED", "DB"), {argument}) == argument && builds == 1, "builder dispatch returns description");
    check(registry.lookup_function_builder(FunctionIdentifier("mixed", "DB")) == builder, "lookup builder does not invoke it");
    auto cloned = registry.clone();
    check(cloned->lookup_function(FunctionIdentifier("mixed", "DB")) == replacement && cloned->lookup_function_builder(FunctionIdentifier("mixed", "DB")) == builder, "clone shares info/builder identities");
    check(cloned->drop_function(FunctionIdentifier("mixed", "DB")) && !cloned->drop_function(FunctionIdentifier("mixed", "DB")) && registry.function_exists(FunctionIdentifier("mixed", "DB")), "clone map and drop lifecycle independent");
    registry.create_or_replace_temp_function("TeMp", builder, "built-in");
    auto temp_info = registry.lookup_function(FunctionIdentifier("temp"));
    check(temp_info && temp_info->get_class_name() == "NativeBuilderAdapter" && temp_info->get_source() == "built-in" && !temp_info->get_db() && !cloned->function_exists(FunctionIdentifier("temp")), "auto metadata uses adapter class and clone excludes later registrations");
    registry.internal_register_function(FunctionIdentifier("RAW"), info, builder);
    check(!registry.lookup_function(FunctionIdentifier("RAW")) && registry.list_function().size() == 3, "internal registration skips normalization");
    try { registry.lookup_function(FunctionIdentifier("missing", "db"), {}); throw std::runtime_error("missing function accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "UNRESOLVED_ROUTINE" && e.sql_state == "42883" && e.parameters.at("routineName") == "`missing`" && e.parameters.at("searchPath") == "[`system`.`builtin`]", "source registry missing-function factory"); }
    rejects<UnsupportedAnalysisPath>([&] { registry.register_function(FunctionIdentifier(u8"Ü"), info, builder); });
    CountingRegistry counting; counting.register_function(FunctionIdentifier("f"), info, builder);
    check(counting.function_exists(FunctionIdentifier("F")) && counting.lookups == 1, "exists delegates virtual metadata lookup");
    auto failed = std::make_shared<Base::Builder>("ThrowingBuilder", [](const Expression::Children &) -> Expr { throw BuilderFailure(); });
    registry.register_function(FunctionIdentifier("failed"), info, failed);
    rejects<BuilderFailure>([&] { registry.lookup_function(FunctionIdentifier("failed"), {}); });
    check(registry.function_exists(FunctionIdentifier("failed")), "builder failure propagates without deleting registration");
    std::future<bool> other_thread;
    auto unlocked = std::make_shared<Base::Builder>("LockProbe", [&](const Expression::Children &) -> Expr {
        other_thread = std::async(std::launch::async, [&] { return registry.function_exists(FunctionIdentifier("temp")); });
        return other_thread.wait_for(std::chrono::seconds(2)) == std::future_status::ready ? Literal::true_literal() : Literal::false_literal();
    });
    registry.register_function(FunctionIdentifier("lock_probe"), info, unlocked);
    auto result = registry.lookup_function(FunctionIdentifier("lock_probe"), {});
    check(other_thread.get() && result == Literal::true_literal(), "lookup releases registry lock before invoking builder");
    registry.clear(); check(registry.list_function().empty(), "clear registry state");
    rejects<std::logic_error>([] { NonCloneRegistry().clone(); });
    auto empty = EmptyFunctionRegistry::instance(); check(empty->clone() == empty, "empty singleton clone is itself");
    rejects<UnsupportedAnalysisPath>([&] { empty->lookup_function(FunctionIdentifier("f")); });
    rejects<UnsupportedAnalysisPath>([&] { empty->lookup_function(FunctionIdentifier("f"), {}); });
    rejects<UnsupportedAnalysisPath>([&] { empty->list_function(); });
    rejects<UnsupportedAnalysisPath>([&] { empty->lookup_function_builder(FunctionIdentifier("f")); });
    rejects<UnsupportedAnalysisPath>([&] { empty->function_exists(FunctionIdentifier("f")); });
    rejects<UnsupportedAnalysisPath>([&] { empty->drop_function(FunctionIdentifier("f")); });
    rejects<UnsupportedAnalysisPath>([&] { empty->register_function(FunctionIdentifier("f"), info, builder); });
    rejects<UnsupportedAnalysisPath>([&] { empty->clear(); });
}
}
int main() {
    try { identifier_and_node_contract(); info_contract(); registry_contract(); std::cout << "Function registry contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
