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
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/native_planning/compilation_identity.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/common/cancellation.hpp"
#include "cspark/cli/query_planning.hpp"
#include <thread>
#include "../native_query_fixture.hpp"
#include <iostream>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace p = physical;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("native read entry expected failure was not preserved");
}
void unsupported(const std::function<void()> &action) {
    try { action(); } catch (const ClusterQueryError &error) {
        check(error.sqlstate == "0A000", "new read chain changed unsupported SQLSTATE"); return;
    }
    throw std::runtime_error("unsupported new-chain query silently succeeded or fell back");
}
// Explicit diagnostic fixture only. Fully bound read has no hint producer;
// these callbacks reject any accidental hint resolution instead of succeeding.
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) override { fail(); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { fail(); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) override { fail(); }
    void hint_overridden(const c::HintInfo &) override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("entry fixture does not resolve hints"); }
};
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string exclusions;
    for (const auto *name : {"OptimizeRand", "ReorderAssociativeOperator", "EliminateSerialization", "UnwrapCastInBinaryComparison",
            "OptimizeCsvJsonExprs", "NullPropagation", "PushFoldableIntoBranches"}) {
        if (!exclusions.empty()) exclusions += ',';
        exclusions += std::string("org.apache.spark.sql.catalyst.optimizer.") + name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules", exclusions);
}
p::PlanIdentity identity() { return {p::PlanId(native_physical::compilation_identity()), 0}; }
p::SessionId session_identity() { return p::SessionId(native_physical::compilation_identity()); }
void contracts() {
    auto conf = std::make_shared<sql::internal::SQLConf>(); configure(conf);
    auto runtime = std::make_shared<NativePlanningRuntime>();
    auto context = std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture());
    auto catalog = make_bound_native_read_catalog();
    auto diagnostics = make_native_read_log_diagnostics();
    auto extensions = std::make_shared<sql::ExperimentalMethods>();
    NativeReadPlanningApplication application(runtime, context, catalog, std::make_shared<Hints>(), extensions, diagnostics);
    rejects<c::UnsupportedMetadataOperation>([&] { catalog->current_namespace(); });
    rejects<c::UnsupportedMetadataOperation>([&] { catalog->v1_session_catalog->get_current_database(); });
    rejects<c::UnsupportedMetadataOperation>([&] { catalog->v1_session_catalog->lookup_builtin_or_temp_function("abs"); });
    const auto site = native_read_stack_call_site_capture()();
    check(!site.short_form.empty() && !site.long_form.empty(), "actual native stack is captured without a fabricated label");
    Schema schema{{7,"key",{TypeKind::BigInt},false}, {31,"value",{TypeKind::BigInt},true}};
    TableDefinition fixed({"entry-must-not-read.parquet"}, schema);
    fixed.snapshot = SourceSnapshot{"entry-source",2,"hdfs://metadata-2.json",13};
    auto query = test::scan_query_fixture("orders", fixed);
    query.native_blocks[0].filter = comparison_expression(">", test::query_column(query,1,"key"), integer_expression(2));
    auto checks = std::make_shared<std::vector<int>>();
    int split_count = 0;
    auto split = [&](p::SourcePartitionDomain domain) { ++split_count; return p::fixed_source_domain_partitions(domain); };
    CancellationSource cancellation;
    const auto token = cancellation.token();
    PlanningCheck check_cancelled = [&] {
        checks->push_back(split_count);
        if (token.cancelled()) throw Cancelled();
    };
    NativeReadSessionOptions options;
    check(!util::ThreadContext::is_bound(), "foreign request starts unbound");
    auto result = application.compile(query, {{"orders",fixed}}, conf, options, split,
        identity(), session_identity(), check_cancelled, query.native_blocks[0].output_schema);
    check(!util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
        "new request restores its foreign thread binding and Session state");
    check(result.query.validation && !result.query.lifecycle && result.public_schema.fields.size() == 2 &&
        result.output_expr_ids.size() == 2 && !result.query.stages.empty(),
        "entry returns complete EP/public metadata without inventing a read-pin lifecycle");
    check(checks->size() == 4 && checks->at(0) == 0 && checks->at(1) == 0 &&
        checks->at(2) == 1 && checks->at(3) == 1, "fixed source is split only by actual toRDD consumption");
    auto outside = std::make_shared<sql::internal::SQLConf>();
    {
        auto root = util::ThreadContext::bind_root();
        util::DynamicVariable<int> marker(0); marker.set_value(19);
        sql::internal::SQLConf::ExistingScope previous(outside);
        context->set_local_property("entry-parent", "kept");
        auto again = application.compile(query, {{"orders",fixed}}, conf, options, split,
            identity(), session_identity(), check_cancelled, query.native_blocks[0].output_schema);
        check(again.query.validation && marker.value() == 19 && util::ThreadContext::is_bound() &&
            sql::internal::SQLConf::get() == outside && context->get_local_property("entry-parent") == "kept",
            "existing application/request Context is neither rebound nor cleared by compilation");
    }
    std::exception_ptr foreign_failure;
    std::thread foreign([&] {
        try {
            check(!util::ThreadContext::is_bound(), "actual foreign std::thread starts unbound");
            auto planned = application.compile(query, {{"orders",fixed}}, conf, options, split,
                identity(), session_identity(), check_cancelled, query.native_blocks[0].output_schema);
            check(planned.query.validation && !util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
                "actual foreign request gets scoped bootstrap and restores unbound state");
        } catch (...) { foreign_failure = std::current_exception(); }
    });
    foreign.join();
    if (foreign_failure) std::rethrow_exception(foreign_failure);
    auto bad = query; bad.native_blocks[0].distinct = true;
    unsupported([&] { application.compile(bad, {{"orders",fixed}}, conf, options, split,
        identity(), session_identity(), check_cancelled); });
    check(!util::ThreadContext::is_bound(), "failed unsupported request restores thread binding");
    cancellation.cancel();
    const auto before = split_count;
    rejects<Cancelled>([&] { application.compile(query, {{"orders",fixed}}, conf, options, split,
        identity(), session_identity(), check_cancelled); });
    check(split_count == before && !util::ThreadContext::is_bound(), "cancellation identity survives without planning or scope leaks");
}
} // namespace
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        contracts(); std::cout << "Actual native read entry composition contracts passed\n";
    }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
