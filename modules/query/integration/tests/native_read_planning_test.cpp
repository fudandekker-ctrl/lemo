#include "lemo/executor/executor.hpp"
#include "lemo/duckdb/binding_environment.hpp"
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
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "../src/native_result_recipe.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/catalyst/query_planning_tracker.hpp"
#include "lemo/cli/native_read_application.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include "lemo/duckdb/types.hpp"
#include <algorithm>
#include <cstdlib>
#include <unistd.h>
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include <thread>
#include <future>
#include <limits>
#include <optional>
#include <mutex>
#include <chrono>
#include "../../../../tests/native_query_fixture.hpp"
#include <iostream>
#include <sstream>
#include "lemo/common/query_trace.h"
#if defined(__APPLE__)
#include <dlfcn.h>
#include <mach-o/loader.h>
#include <uuid/uuid.h>
#endif
namespace {
using namespace lemo;
namespace c = catalyst;
namespace p = physical;
namespace e = execution;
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
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) const override { fail(); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { fail(); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) const override { fail(); }
    void hint_overridden(const c::HintInfo &) const override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("entry fixture does not resolve hints"); }
};
class SplitCounter final : public e::PlanningHeapObject {
    friend struct c::NodeFactory<SplitCounter>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    SplitCounter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    mutable int value = 0;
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
// Ordinary planning cases use named diagnostic origins; contracts() retains
// the explicit real-stack capture check and concurrent request overrides.
util::CallSite fixture_call_site() {
    return {"native_read_planning fixture", __FILE__};
}
util::CallSite native_provenance_call_site() { return {"native provenance", "native provenance"}; }
void actual_native_owner_provenance() {
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto *database = &runtime->database();
    auto same_runtime = std::shared_ptr<NativePlanningRuntime>(runtime, runtime.get());
    auto wrong_runtime = std::shared_ptr<NativePlanningRuntime>(runtime.get(), [keep = runtime](NativePlanningRuntime *) {});
    check(NativePlanningRuntime::is_native_safe(runtime) && NativePlanningRuntime::is_native_safe(same_runtime) &&
        !NativePlanningRuntime::is_native_safe(wrong_runtime) && &same_runtime->database() == database,
        "native runtime provenance retains the real database and rejects a substituted control block");
    auto context = NativeSparkContext::create_native_safe(&native_provenance_call_site,
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    auto same_context = std::shared_ptr<NativeSparkContext>(context, context.get());
    auto wrong_context = std::shared_ptr<NativeSparkContext>(context.get(), [keep = context](NativeSparkContext *) {});
    check(NativeSparkContext::is_native_safe(context) && NativeSparkContext::is_native_safe(same_context) &&
        !NativeSparkContext::is_native_safe(wrong_context),
        "native Context provenance checks both the actual pointer and its original factory control block");
    check(context->new_rdd_id() == 0 && same_context->new_rdd_id() == 1 && context->new_shuffle_id() == 0,
        "qualification does not clone Context counters or create replacement source identities");
    auto services = NativePlanningServicesAttachment::create_runtime(same_runtime, same_context);
    auto prepared = c::qualify_native(services);
    check(prepared.get().context() == context && prepared.get().get()->spark_context() == context &&
        context->new_rdd_id() == 2,
        "the actual native services source preserves Context identity without allocating an RDD");
    duckdb::Connection original(runtime->database());
    auto created = original.Query("CREATE TABLE native_services_same_database(i INTEGER)");
    check(created && !created->HasError(), "native services fixture must create its table in the actual Runtime");
    auto compile_session = services.get()->open_compile_session();
    auto observed = compile_session->connection().Query("SELECT * FROM native_services_same_database");
    check(observed && !observed->HasError(), "compile services must use the original Runtime database");
    auto configured=original.Query("SET SESSION dialect_compatibility_mode='SPARK'");
    check(configured && !configured->HasError(),"compile environment fixture configuration failed");
    configured = original.Query("SET SESSION default_order='ASC'");
    check(configured && !configured->HasError(), "compile environment fixture order setup failed");
    configured=original.Query("SET SESSION error_on_division_by_zero=false");
    check(configured && !configured->HasError(), "compile environment division setup failed");
    const auto expected_environment=capture_native_binding_environment(original);
    const auto bound_services=services.with_environment(original);
    auto inherited=bound_services.get()->open_compile_session();
    auto later=bound_services.get()->open_compile_session();
    check(capture_native_binding_environment(inherited->connection())==expected_environment &&
        capture_native_binding_environment(later->connection())==expected_environment,
        "later RDD/AQE compile sessions changed the query environment");
    check(capture_native_binding_environment(compile_session->connection())!=expected_environment,
        "query-scoped compile services changed an unrelated session");
    auto &held = inherited->connection();
    auto changed = held.Query("SET SESSION default_order='DESC'");
    check(changed && !changed->HasError(), "compile session order change failed");
    rejects<std::invalid_argument>([&] { (void)inherited->connection(); });
    check(capture_native_binding_environment(later->connection()) == expected_environment,
        "a changed compile session affected an independent session");
    auto restored = held.Query("SET SESSION default_order='ASC'");
    check(restored && !restored->HasError() && &inherited->connection() == &held,
        "restored compile session lost its original connection");
    rejects<std::invalid_argument>([&] { NativePlanningServicesAttachment::create_runtime(wrong_runtime, context); });
    rejects<std::invalid_argument>([&] { NativePlanningServicesAttachment::create_runtime(runtime, wrong_context); });
    auto ordinary_context = std::make_shared<NativeSparkContext>(&native_provenance_call_site);
    check(!NativeSparkContext::is_native_safe(ordinary_context),
        "ordinary native constructors do not automatically qualify managed-field backing");
    bool hidden_cleaner_rejected = false;
    try {
        auto hidden = std::shared_ptr<ContextCleaner>(nullptr, [](ContextCleaner *) {});
        (void)NativeSparkContext::create_native_safe(&native_provenance_call_site,
            NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, std::move(hidden)));
    } catch (const std::invalid_argument &) { hidden_cleaner_rejected = true; }
    check(hidden_cleaner_rejected, "a null-looking external cleaner control block is not an empty native callback");
}
void sql_job_stage_identity_contract() {
    NativeJobStageIds ids;
    PlanStage producer;producer.id=17;
    producer.exchanges={{ids.exchange(7),0,ExchangeKind::Hash,2,1}};
    const auto original=ids.producer({7},producer);
    check(ids.producer({7},producer)==original,"same actual dependency and definition retain the SQL Stage identity");
    check(ids.producer({8},producer)!=original,"equal bytes from another Shuffle cannot alias its selected outputs");
    auto changed=producer;changed.exchanges[0].buckets=3;
    check(ids.producer({7},changed)!=original,"changed partition layout needs another Stage identity");
    check(ids.producer({},producer)!=ids.producer({},producer),"independent Result actions never share task identities");
    auto another_id=producer;another_id.id=99;
    check(ids.producer({7},another_id)==original,"outer Stage ID is not producer definition");
    check(!plan_comparison_detail::Comparison::same(producer,another_id),
        "full Stage comparison must retain the outer identity");
    PlanStage detailed=producer;
    detailed.tasks.emplace_back();
    detailed.tasks.front().inputs.emplace_back();
    detailed.tasks.front().inputs.front().producer=ProducerPartition{31,0,0,0};
    // Comparison-only values; these bytes are not submitted as executable fragments.
    detailed.native_fragment=NativeTaskFragment{};
    detailed.native_fragment->payload="identity-contract-primary";
    detailed.native_variants.push_back(*detailed.native_fragment);
    detailed.shuffle_reads.emplace_back();
    const auto definition=ids.producer({7},detailed);
    const auto retained=detailed;
    const auto distinct=[&](const PlanStage &different) {
        check(ids.producer({7},different)!=definition,"changed producer contract must not reuse selected outputs");
        check(ids.producer({7},retained)==definition,"earlier producer version remains independently owned");
    };
    detailed.native_fragment->payload+="-changed";distinct(detailed);
    detailed=retained;detailed.native_variants.front().payload+="-changed";distinct(detailed);
    detailed=retained;detailed.tasks.front().inputs.front().producer->stage_id=32;distinct(detailed);
    detailed=retained;detailed.tasks.front().native_variant=1;distinct(detailed);
    detailed=retained;detailed.tasks.front().partition_id=2;distinct(detailed);
    detailed=retained;detailed.tasks.front().inputs.front().producer->port=1;distinct(detailed);
    detailed=retained;detailed.shuffle_reads.front().revision=1;distinct(detailed);
    check(ids.producer({},retained,{41})!=ids.producer({},retained,{42}),
        "Broadcast producer identity must remain distinct");
    check(ids.exchange(7)==producer.exchanges[0].id && ids.exchange(8)!=ids.exchange(7),
        "Exchange routing follows actual source Shuffle identity");
}
void product_read_environment_ownership() {
    rejects<std::invalid_argument>([] { (void)make_native_read_application({}); });
    auto runtime = NativePlanningRuntime::create_native_safe();
    std::weak_ptr<NativePlanningRuntime> owner = runtime;
    auto application = make_native_read_application(runtime);
    check(bool(application), "product creation returns the actual native read application");
    runtime.reset();
    check(!owner.expired(), "product facade retains the supplied runtime through the original application");
    application.reset();
    check(owner.expired(), "product creation adds no runtime owner after the application is released");
}
// Spark 4.0.1 QueryExecution.scala:194-248 runs each query's lazy planning
// independently; AdaptiveSparkPlanExec.scala:77,274-380 protects one instance.
// Hold one real owner callback open: overlapping caller lifetimes alone would
// also pass with a single serialized application heap.
void independent_query_planning_owners() {
    auto runtime = NativePlanningRuntime::create_native_safe();
    std::weak_ptr<NativePlanningRuntime> runtime_owner = runtime;
    auto application = make_native_read_application(runtime);
    LogicalSchema schema{{1, "key", {LogicalTypeId::BigInt}, false}};
    TableDefinition fixed({"independent-query-must-not-read.parquet"}, schema);
    auto query = test::scan_query_fixture("orders", fixed);
    auto configuration = [](e::PlanningOwnerAccess &access) {
        return NativeReadPlanningConfiguration{{}, NativeFixedSplitProvider::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            })};
    };
    auto compile = [&](NativeReadPlanningApplication::Configure configure_request,
                       const PlanningCheck &check_cancelled, bool table_write = false) {
        auto conf = sql::internal::SQLConf::create_native_safe(); configure(conf);
        conf->set_conf_string("spark.sql.adaptive.enabled", "false");
        return application->compile(query, {{"orders", fixed}}, conf,
            [conf, configure_request = std::move(configure_request)](e::PlanningOwnerAccess &access) {
                check(sql::internal::SQLConf::get() == conf,
                    "independent owner activates the exact query configuration");
                return configure_request(access);
            },
            identity(), session_identity(), check_cancelled, scalar_storage_schema(schema), nullptr, table_write);
    };
    CancellationSource early;early.cancel();bool configured=false;
    // An already cancelled request must win even over an invalid template.
    for (bool analysis_only : {false, true}) {
        query.native_analysis_only = analysis_only;
        rejects<Cancelled>([&] {
            compile([&](e::PlanningOwnerAccess &access) {
                configured = true;
                return configuration(access);
            }, CancellationContext{}.with(early.token()));
        });
    }
    query.native_analysis_only = false;
    check(!configured,"pre-cancelled native compilation entered configuration/binding");
    CancellationSource interrupted;
    rejects<Cancelled>([&] {
        compile([&](e::PlanningOwnerAccess &) -> NativeReadPlanningConfiguration {
            interrupted.cancel();
            throw duckdb::InterruptException();
        }, CancellationContext{}.with(interrupted.token()));
    });
    rejects<duckdb::InterruptException>([&] {
        compile([](e::PlanningOwnerAccess &) -> NativeReadPlanningConfiguration {
            throw duckdb::InterruptException();
        }, [] {});
    });
    check(!util::ThreadContext::is_bound(),
        "native interruption preserves cancellation/error identity and restores the owner scope");
    std::optional<NativeReadCompilationResult> retained{compile(configuration, [] {})};
    check(bool(retained->query.result_action_factory), "default query retains its actual Result factory");

    // Inspect the actual serialized Task, not just the frontend descriptor.
    // All compilations share an application, including two profiles using NONE.
    const auto check_dialect = [&](const NativeReadCompilationResult &planned, SqlDialect profile, const std::string &expected) {
        duckdb::Connection target(runtime->database());
        size_t checked = 0;
        std::function<void(const NativeTaskFragment &)> inspect = [&](const NativeTaskFragment &fragment) {
            if (is_native_region(fragment)) {
                for (const auto &node : decode_native_region(fragment).nodes) inspect(node.fragment);
                return;
            }
            (void)native_fragment_layout(target, fragment.payload);
            check(binding_dialect(target) == profile, "Task lost its SQL profile");
            check_native_binding_environment(target, query.division_policy());
            ++checked;
        };
        for (const auto &stage : planned.query.stages) {
            if (stage.native_fragment) inspect(*stage.native_fragment);
            for (const auto &fragment : stage.native_variants) inspect(fragment);
        }
        auto mode = target.Query("SELECT current_setting('dialect_compatibility_mode')");
        check(checked && !mode->HasError() && mode->Fetch()->GetValue(0, 0).ToString() == expected,
            "frontend dialect did not survive native Task compilation");
    };
    query.dialect = NativeQueryDialect::Spark401V1;
    check_dialect(compile(configuration, [] {}, true), SqlDialect::Spark, "SPARK");
    query.spark_ansi = false;
    check_dialect(compile(configuration, [] {}, true), SqlDialect::Spark, "SPARK");
    query.spark_ansi.reset();
    query.dialect = NativeQueryDialect::Postgres174V1;
    check_dialect(compile(configuration, [] {}, true), SqlDialect::Postgres, "NONE");
    query.dialect = NativeQueryDialect::Unspecified;
    check_dialect(compile(configuration, [] {}, true), SqlDialect::Default, "NONE");

    CancellationSource cancellation;
    std::promise<std::thread::id> entered;
    auto first_entered = entered.get_future();
    std::promise<void> release;
    const auto released = release.get_future().share();
    // Declare joinable futures before the release guard, so every exceptional
    // exit releases the blocked callback before a future destructor joins it.
    std::future<NativeReadCompilationResult> second;
    std::future<void> factory_progress;
    auto first = std::async(std::launch::async, [&] {
        rejects<Cancelled>([&] {
            compile([&](e::PlanningOwnerAccess &access) {
                entered.set_value(std::this_thread::get_id());
                released.wait();
                return configuration(access);
            }, CancellationContext{}.with(cancellation.token()));
        });
    });
    struct Release {
        std::promise<void> &signal;
        CancellationSource &cancellation;
        ~Release() {
            cancellation.cancel();
            try { signal.set_value(); } catch (const std::future_error &) {}
        }
    } release_on_exit{release, cancellation};
    const auto timeout = std::chrono::seconds(10);
    check(first_entered.wait_for(timeout) == std::future_status::ready,
        "first query enters its actual planning owner");
    const auto first_owner = first_entered.get();
    std::thread::id second_owner;
    second = std::async(std::launch::async, [&] {
        // Writes use the same default query-domain boundary as reads.
        return compile([&](e::PlanningOwnerAccess &access) {
            second_owner = std::this_thread::get_id();
            return configuration(access);
        }, [] {}, true);
    });
    factory_progress = std::async(std::launch::async, [&] {
        auto action = retained->query.result_action_factory->create();
        check(bool(action), "earlier query factory still enters its original planning owner");
    });
    const bool second_finished = second.wait_for(timeout) == std::future_status::ready;
    const bool factory_finished = factory_progress.wait_for(timeout) == std::future_status::ready;
    cancellation.cancel();
    release.set_value();
    first.get();
    std::optional<NativeReadCompilationResult> independent{second.get()};
    factory_progress.get();
    check(second_finished && factory_finished && first_owner != second_owner,
        "blocked query neither serializes another query's planning nor an earlier query's factory");
    check(independent->query.validation && !independent->query.stages.empty() &&
        !independent->query.result_action_factory,
        "cancelling another domain preserves the independent table-input artifact");

    // A failed fresh domain cannot poison the reusable application services.
    bool failed = false;
    try {
        compile([](e::PlanningOwnerAccess &) -> NativeReadPlanningConfiguration {
            throw ClusterQueryError("42501", "isolated planning failure");
        }, [] {});
    } catch (const ClusterQueryError &error) {
        check(error.sqlstate == "42501" && std::string(error.what()) == "isolated planning failure",
            "query-domain failure preserves its actual SQLSTATE and message");
        failed = true;
    }
    check(failed, "fresh query-domain failure reaches its caller");
    std::optional<NativeReadCompilationResult> next{compile(configuration, [] {})};
    check(bool(next->query.validation), "fresh compilation succeeds after another domain fails");
    next.reset(); independent.reset();
    application.reset(); runtime.reset();
    check(!runtime_owner.expired(), "retained Result factory outlives its application and local heap facade");
    auto action = retained->query.result_action_factory->create();
    check(bool(action), "retained Result factory remains usable after application release");
    action.reset(); retained.reset();
    check(runtime_owner.expired(), "last query artifact release frees its planning runtime");
    check(!util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
        "independent query domains leave the original caller context unchanged");
}
void application_release_keeps_actual_observer_owner() {
    std::weak_ptr<NativePlanningRuntime> expired_runtime;
    {
        auto conf = sql::internal::SQLConf::create_native_safe(); configure(conf);
        conf->set_conf_string("spark.sql.shuffle.partitions", "4");
        conf->set_conf_string("spark.sql.adaptive.enabled", "true");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled", "true");
        conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "true");
        auto runtime = NativePlanningRuntime::create_native_safe();
        auto context = NativeSparkContext::create_native_safe(&fixture_call_site,
            NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
        expired_runtime = runtime;
        auto application = std::make_unique<NativeReadPlanningApplication>(runtime, context);
        LogicalSchema schema{{1, "key", {LogicalTypeId::BigInt}, false}, {2, "value", {LogicalTypeId::BigInt}, true}};
        TableDefinition fixed({"observer-entry-a.parquet", "observer-entry-b.parquet"}, schema);
        auto query = test::scan_query_fixture("orders", fixed);
        auto &block = query.native_blocks.front();
        const auto key = test::query_column(query, 1, "key");
        block.aggregation = true;
        block.groups = {key};
        block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
        test::query_outputs(query, {{"key", key}, {"rows", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
        NativeReadSessionOptions options;
        options.planner.join_selection.join_selection.num_shuffle_partitions = 4;
        options.preparations.requirements.num_shuffle_partitions = 4;
        options.preparations.requirements.default_num_shuffle_partitions = 4;
        auto artifact = application->compile(query, {{"orders", fixed}}, conf,
            [options](e::PlanningOwnerAccess &access) { return NativeReadPlanningConfiguration{options,
                NativeFixedSplitProvider::make(access, std::tuple<>{},
                    [](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                        return p::fixed_source_domain_partitions(domain); })}; },
            identity(), session_identity(), [] {}, scalar_storage_schema(block.output_schema));
        check(artifact.query.adaptive && artifact.query.adaptive->materialization_observer,
            "actual application compile registers its qualified Shuffle observer");
        check(bool(artifact.query.result_action_factory), "default read compilation installs its actual Result factory");
        auto first_action = artifact.query.result_action_factory->create();
        auto second_action = artifact.query.result_action_factory->create();
        check(first_action && second_action && first_action.get() != second_action.get(),
            "repeated actions must create independent unconsumed Result stages");
        first_action.reset(); second_action.reset();
        // Preserve the original standalone observer lifetime contract separately.
        artifact.query.result_action_factory.reset();
        auto factory = artifact.query.adaptive->materialization_observer;
        const auto definition = make_plan_snapshot_from_validation(artifact.query, "native-entry-owner-lease",
            artifact.query.validation);
        auto observer = factory(definition, {});
        application.reset();
        runtime.reset();
        context.reset();
        check(!expired_runtime.expired(), "in-flight actual observer retains its original native runtime after App release");
        // Production artifact replay may create another observer after its original
        // application facade has gone. Both use the original host Control owner.
        auto survivor = factory(definition, {});
        observer->close({});
        observer.reset();
        artifact.query.adaptive.reset();
        factory = {};
        survivor->close({});
        survivor.reset();
    }
    check(expired_runtime.expired(), "last actual artifact/factory/observer release frees the original runtime");
}
void query_policy_configuration() {
    const LogicalSchema schema{{1, "key", {LogicalTypeId::BigInt}, false}};
    const TableDefinition fixed({"complete-a.parquet", "complete-b.parquet"}, schema);
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto application = make_native_read_application(runtime);
    e::PlanningHeapHost host;
    const auto scan_query = test::scan_query_fixture("orders", fixed);
    const std::vector<p::SourceRange> ranges{
        {"file:///a.parquet", {}, {{{0,2},6}, {{2,4},6}}, 12},
        {"file:///b.parquet", {}, {}, 4}, {"file:///c.parquet", {}, {}, 5},
        {"file:///unknown.parquet", {}}};
    for (bool split : {false, true}) for (bool pack : {false, true}) for (bool single : {false, true}) {
        NativePlanningOptions options;
        options.source_row_group_splitting = split;
        options.source_small_file_packing = pack;
        options.source_partition_bytes = 10;
        options.source_file_open_cost_bytes = 1;
        options.single_source_partition = single;
        const auto prepared = prepare_native_read_query(scan_query, 1, options, false, false, false);
        host.invoke([&](e::PlanningOwnerAccess &access) {
            const auto configuration = prepared.configure(access);
            const p::SourcePartitionDomain domain(ranges, false);
            const auto parts = configuration.split(domain);
            p::validate_source_domain_partitions(domain, parts);
            check(parts.size() == (single ? 1u : 4u + split - pack), "independent source partition policies");
            if (single) {
                check(parts.front().slices.size() == ranges.size() && !parts.front().slices.front().rows,
                    "preserved imports and rewrites retain a single complete partition");
            } else {
                check(parts.front().slices.front().rows.has_value() == split,
                    "only splitting may divide the large file");
                check(parts.back().slices.size() == (pack ? 2u : 1u),
                    "packing combines only known-size whole files");
            }
        });
    }
    for (const auto strategy : {JoinStrategy::Auto, JoinStrategy::Shuffle, JoinStrategy::BroadcastRight})
        for (const bool enabled : {false, true}) {
        NativePlanningOptions options;
        options.join_strategy = strategy;
        options.state_aggregates = enabled;
        options.reuse_hash_partitioning = enabled;
        options.non_equi_broadcast_max_rows = 17;
        auto query = test::scan_query_fixture("orders", fixed);
        const auto prepared = prepare_native_read_query(query, 4, options, false, false, false);
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto configuration = prepared.configure(access);
            const auto expected = strategy == JoinStrategy::Auto ? e::RequestedJoinStrategy::Auto :
                strategy == JoinStrategy::Shuffle ? e::RequestedJoinStrategy::Shuffle : e::RequestedJoinStrategy::BroadcastRight;
            check(configuration.session.planner.join_selection.requested_strategy == expected &&
                configuration.session.planner.join_selection.non_equi_broadcast_max_rows == 17 &&
                configuration.session.planner.state_aggregates == enabled &&
                configuration.session.preparations.requirements.reuse_hash_partitioning == enabled,
                "production configuration must capture all four query policies");
        });
        for (const bool grouped : {false, true}) {
            auto &block = query.native_blocks.front();
            block.aggregation = true;
            const auto key = test::query_column(query, 1, "key");
            block.groups.clear();
            if (grouped) block.groups.push_back(key);
            block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
            if (grouped) test::query_outputs(query, {{"key", key}, {"rows", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
            else test::query_outputs(query, {{"rows", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
            // Compile through the production adapter and actual native RDD binding.
            // These named files must not be opened during planning.
            auto compile = [&] {
                return application->compile(query, {{"orders", fixed}}, prepared.conf, prepared.configure,
                    identity(), session_identity(), [] {});
            };
            if (!enabled && !grouped) {
                bool refused_gather = false;
                try {
                    (void)compile();
                } catch (const ClusterQueryError &error) {
                    refused_gather = error.sqlstate == "0A000" && std::string(error.what()).find(
                        "native global Complete aggregate would gather input rows into one task") != std::string::npos;
                    if (!refused_gather) throw;
                }
                check(refused_gather, "disabled state aggregation must refuse gathering raw rows from multiple partitions");
            } else {
                auto artifact = compile();
                check(bool(artifact.query.result_action_factory), "ordinary aggregation must retain a legal native Result action");
            }
        }
    }
    host.collect(); host.close();
}
void optimizer_rule_configuration() {
    const TableDefinition fixed({"rules.parquet"}, {{1, "key", {LogicalTypeId::BigInt}, false}});
    const auto query = test::scan_query_fixture("source", fixed);
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(&fixture_call_site);
    auto services = NativePlanningServicesAttachment::create_runtime(runtime, context);
    e::PlanningHeapHost host;
    const std::vector<std::pair<std::string, std::string>> rules{
        {"filter-pushdown", "PushDownPredicates"}, {"unused-columns", "ColumnPruning"},
        {"join-order", "ReorderJoin"}, {"join-order", "CostBasedJoinReorder"},
        {"window-group-limit", "InferWindowGroupLimit"}, {"merge-count-branches", "lemo.native.MergeCountBranches"},
        {"merge-cte-aggregates", "lemo.native.MergeCTEAggregates"}};
    for (bool cbo : {false, true}) for (bool reorder : {false, true}) {
        NativePlanningOptions options;
        options.optimizer.cbo_enabled = cbo;
        options.optimizer.cbo_join_reorder_enabled = reorder;
        const auto conf = prepare_native_read_query(query, 4, options, false, false, false).conf;
        check(conf->cbo_enabled() == cbo && conf->join_reorder_enabled() == reorder,
            "Master CBO settings must reach the query independently");
    }
    for (const std::string disabled : {"filter-pushdown", "unused-columns", "join-order", "window-group-limit", "merge-count-branches", "merge-cte-aggregates", "all", "none"}) {
        NativePlanningOptions options;
        options.optimizer.cbo_enabled = true;
        options.optimizer.cbo_join_reorder_enabled = true;
        for (const auto &[name, rule] : rules)
            set_native_optimizer_rule(options.optimizer, name, disabled != name && disabled != "all");
        const auto prepared = prepare_native_read_query(query, 4, options, false, false, false);
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread = util::ThreadContext::bind_root();
            auto configuration = prepared.configure(access);
            auto connection = NativeReadConnectionAttachment::create(std::make_unique<duckdb::Connection>(runtime->database()));
            auto session = NativeReadSession::create(access, connection, make_bound_native_read_catalog(access),
                c::NodeFactory<Hints>::make(access), NativeReadSQLConfAttachment::acquire(prepared.conf),
                c::NodeFactory<sql::ExperimentalMethods>::make(access),
                c::NodeFactory<NativeSparkPlanRDDBackend>::make(access, services), make_native_read_log_diagnostics(access),
                NativeReadCachePolicy::DisabledRegistration, std::move(configuration.session));
            auto active = session->activate_query();
            auto tracker = c::NodeFactory<c::QueryPlanningTracker>::make(access);
            auto row = c::NodeFactory<c::OneRowRelation>::make(access);
            auto result = session->optimizer()->execute_and_track(row, *tracker);
            check(result->fast_equals(*row), "optimizer changed the one-row relation");
            const auto calls = tracker->rules();
            const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
            for (const auto &[name, rule] : rules) {
                const auto full_name = rule.rfind("lemo.native.", 0) == 0 ? rule : prefix + rule;
                if (bool(calls.count(full_name)) != (disabled != name && disabled != "all"))
                    throw std::runtime_error("unexpected optimizer invocation for " + rule + " with disabled=" + disabled);
            }
            check(calls.count(prefix + "RewritePredicateSubquery"), "required predicate lowering must still run");
        });
    }
    host.collect(); host.close();
}
void projected_scalar_join_selection(e::PlanningOwnerAccess &access, const e::SparkPlanner &planner,
        bool expect_broadcast) {
    // JoinSelection is the first stats reader. A fresh projection must retain
    // the global aggregate's row count only under CBO. The other side has no
    // row-count statistics and cannot pass the non-equi row cap.
    auto left = c::NodeFactory<c::OneRowRelation>::make(access);
    auto aggregate = c::NodeFactory<c::Aggregate>::make(access, c::LogicalPlan::Expressions{},
        c::Aggregate::AggregateList{}, c::NodeFactory<c::OneRowRelation>::make(access));
    auto right = c::NodeFactory<c::Project>::make(access, c::Project::ProjectList{}, aggregate);
    auto join = c::NodeFactory<c::Join>::make(access, left, right, c::NodeFactory<c::Cross>::make(access),
        std::nullopt, c::JoinHint::NONE);
    for (const auto &strategy : planner.strategies()) {
        auto selection = access.cast<const e::JoinSelection>(strategy);
        if (!selection) continue;
        const auto plans = selection->apply(join);
        check(plans.size() == 1, "scalar cross join must have one physical candidate");
        if (expect_broadcast) {
            auto broadcast = access.cast<const e::joins::BroadcastNestedLoopJoinExec>(plans.front());
            check(broadcast && broadcast->build_side() == c::BuildRight,
                "CBO must preserve the projected scalar row count for broadcast selection");
        } else {
            check(bool(access.cast<const e::joins::CartesianProductExec>(plans.front())),
                "unknown row count or disabled broadcast must preserve partition pairs");
        }
        return;
    }
    throw std::runtime_error("missing native join selection strategy");
}
void initial_broadcast_configuration() {
    const LogicalSchema schema{{1, "key", {LogicalTypeId::BigInt}, false}};
    const TableDefinition fixed({"broadcast-configuration.parquet"}, schema);
    const auto query = test::scan_query_fixture("source", fixed);
    for (const auto count : {1u, 4096u}) {
        const auto prepared = prepare_native_read_query(query, count, NativePlanningOptions{}, true, true, false);
        check(prepared.conf->num_shuffle_partitions() == static_cast<int32_t>(count),
            "valid query_partitions boundary did not reach the shuffle planner");
    }
    for (const auto count : {0u, 4097u, 10000u, 10001u}) {
        bool rejected = false;
        try { (void)prepare_native_read_query(query, count, NativePlanningOptions{}, true, true, false); }
        catch (const std::invalid_argument &error) {
            rejected = std::string(error.what()) == "query_partitions must be in 1..4096";
        }
        check(rejected, "invalid query_partitions reached planning");
    }
    const auto defaults = prepare_native_read_query(query, 4, NativePlanningOptions{}, true, true, false);
    check(defaults.conf->auto_broadcast_join_threshold() == 10 * 1024 * 1024 &&
        defaults.conf->adaptive_auto_broadcast_join_threshold() == std::optional<int64_t>(10 * 1024 * 1024),
        "production broadcast defaults differ from the documented initial/runtime policy");
    check(defaults.conf->advisory_partition_size_in_bytes() == (64LL << 20) &&
        defaults.conf->skew_join_skewed_partition_threshold() == (256LL << 20) &&
        defaults.conf->skew_join_skewed_partition_factor() == 5,
        "production AQE must keep the advisory target separate from skew detection");
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(&fixture_call_site);
    auto services = NativePlanningServicesAttachment::create_runtime(runtime, context);
    e::PlanningHeapHost host;
    for (const bool broadcast : {false, true}) for (const bool skew : {false, true}) {
        NativePlanningOptions options;
        options.adaptive_broadcast = broadcast;
        options.adaptive_skew = skew;
        options.auto_broadcast_threshold_bytes = 4096;
        const auto prepared = prepare_native_read_query(query, 4, options, true, false, true);
        const auto expected = broadcast ? int64_t(10 * 1024 * 1024) : int64_t(-1);
        check(prepared.conf->adaptive_auto_broadcast_join_threshold() == expected &&
            prepared.conf->skew_join_enabled() == skew &&
            prepared.conf->auto_broadcast_join_threshold() == 4096 &&
            prepared.conf->adaptive_execution_enabled() && !prepared.conf->coalesce_shuffle_partitions_enabled(),
            "AQE Join rules must independently control runtime decisions without changing initial planning or coalescing");
    }
    check(defaults.conf->skew_join_enabled() && defaults.conf->dynamic_partition_pruning_reuse_broadcast_only(),
        "independent DPP must be opt-in");
    for (const bool reuse : {false, true}) for (const bool broadcast_only : {false, true}) {
        const auto prepared = prepare_native_read_query(query, 4, NativePlanningOptions{}, true, true, reuse, broadcast_only);
        check(prepared.conf->dynamic_partition_pruning_reuse_broadcast_only() == broadcast_only,
            "DPP must use the configured broadcast reuse policy");
        host.invoke([&](e::PlanningOwnerAccess &access) {
            const auto configuration = prepared.configure(access);
            check(configuration.session.preparations.exchange_reuse == reuse &&
                prepared.conf->exchange_reuse_enabled() == reuse,
                "physical and adaptive Exchange reuse must use the same entry setting");
        });
    }
    using Bound = std::numeric_limits<int64_t>;
    for (const bool enabled : {false, true}) for (const int64_t threshold :
            {Bound::min(), Bound::min()+1, int64_t(-7), int64_t(0), int64_t(4096), Bound::max()})
        for (const bool aqe : {false, true}) for (const bool cbo : {false, true}) {
        NativePlanningOptions options; options.auto_broadcast = enabled;
        options.optimizer.cbo_enabled = cbo;
        options.auto_broadcast_threshold_bytes = threshold;
        const auto prepared = prepare_native_read_query(query, 4, options, aqe, true, false);
        const auto expected = !enabled || threshold == Bound::min() ? int64_t(-1) : threshold;
        check(prepared.conf->auto_broadcast_join_threshold() == expected &&
            prepared.conf->adaptive_auto_broadcast_join_threshold() == defaults.conf->adaptive_auto_broadcast_join_threshold() &&
            prepared.conf->adaptive_execution_enabled() == aqe,
            "initial broadcast policy did not reach query SQLConf or altered adaptive policy");
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread = util::ThreadContext::bind_root();
            auto configuration = prepared.configure(access);
            auto connection = NativeReadConnectionAttachment::create(std::make_unique<duckdb::Connection>(runtime->database()));
            auto session = NativeReadSession::create(access, connection, make_bound_native_read_catalog(access),
                c::NodeFactory<Hints>::make(access), NativeReadSQLConfAttachment::acquire(prepared.conf),
                c::NodeFactory<sql::ExperimentalMethods>::make(access),
                c::NodeFactory<NativeSparkPlanRDDBackend>::make(access, services), make_native_read_log_diagnostics(access),
                NativeReadCachePolicy::DisabledRegistration, std::move(configuration.session));
            const auto settings = session->planner()->settings().join_selection.join_selection;
            check(settings.auto_broadcast_join_threshold == expected &&
                settings.adaptive_auto_broadcast_join_threshold == defaults.conf->adaptive_auto_broadcast_join_threshold(),
                "production NativeReadSession did not capture the exact initial/runtime planner thresholds");
            projected_scalar_join_selection(access, *session->planner(), cbo && expected > 0);
        });
        check(defaults.conf->auto_broadcast_join_threshold() == 10 * 1024 * 1024,
            "one query's disabled/custom broadcast policy changed another query");
    }
    host.collect(); host.close();
}
void default_batch_assembly() {
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(&fixture_call_site);
    auto services=NativePlanningServicesAttachment::create_runtime(runtime,context);
    auto conf=sql::internal::SQLConf::create_native_safe();
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread=util::ThreadContext::bind_root();
        auto connection=NativeReadConnectionAttachment::create(std::make_unique<duckdb::Connection>(runtime->database()));
        auto catalog=make_bound_native_read_catalog(access);
        auto hints=c::NodeFactory<Hints>::make(access);
        auto methods=c::NodeFactory<sql::ExperimentalMethods>::make(access);
        auto backend=c::NodeFactory<NativeSparkPlanRDDBackend>::make(access,services);
        auto diagnostics=make_native_read_log_diagnostics(access);
        auto session=NativeReadSession::create(access,connection,catalog,hints,NativeReadSQLConfAttachment::acquire(conf),
            methods,backend,diagnostics,NativeReadCachePolicy::DisabledRegistration,{});
        auto active=session->activate_query();
        check(!session->runtime_filter_backend(),
            "installing a runtime Bloom provider requires validating native hash, aggregate and lookup together");
        auto optimizer=session->optimizer();
        const auto batches=optimizer->default_batches();
        // Fixed Optimizer.scala:173-275 and SparkOptimizer.scala:52-100,
        // plus the read adapter's native preparation and optional branch merges at
        // the start and end of the source optimizer sequence.
        const std::vector<std::string> expected{
            "Native Window frame constants","Native Round scales","Merge native count branches","Merge native CTE aggregates",
            "Finish Analysis","Rewrite With expression","Eliminate Distinct","Inline CTE","Union",
            "LocalRelation early","Pullup Correlated Expressions","Subquery","Replace Operators","Aggregate",
            "Operator Optimization before Inferring Filters","Infer Filters","Operator Optimization after Inferring Filters",
            "Push extra predicate through join","Clean Up Temporary CTE Info","Pre CBO Rules",
            "Early Filter and Projection Push-Down","Update CTE Relation Stats","Join Reorder","Eliminate Sorts",
            "Decimal Optimizations","Distinct Aggregate Rewrite","Object Expressions Optimization","LocalRelation",
            "Optimize One Row Plan","Check Cartesian Products","RewriteSubquery","NormalizeFloatingNumbers",
            "ReplaceUpdateFieldsExpression","Optimize Metadata Only Query","PartitionPruning","InjectRuntimeFilter",
            "MergeScalarSubqueries","Pushdown Filters from PartitionPruning","Cleanup filters that cannot be pushed down",
            "Extract Native Scalar UDFs","Infer window group limit","Replace CTE with Repartition",
            "Native Window frame constants","Native Window keys"};
        check(batches.size()==expected.size(),"query-owned default optimizer must assemble every nonempty source batch");
        std::vector<std::string> before,after;
        for (size_t i=0;i<expected.size();++i) {
            check(batches[i].name==expected[i] && !batches[i].rules.empty(),"default source batch order/empty filtering changed");
            if (batches[i].name=="Subquery" || batches[i].name=="Finish Analysis" || batches[i].name=="Join Reorder" ||
                    batches[i].name=="InjectRuntimeFilter")
                check(batches[i].strategy.kind==c::Optimizer::Strategy::Kind::FixedPoint && batches[i].strategy.max_iterations==1,
                    "source recursive/non-idempotent batches retain FixedPoint(1)");
            if (batches[i].name=="Operator Optimization before Inferring Filters" ||
                    batches[i].name=="Operator Optimization after Inferring Filters") {
                check(batches[i].strategy.max_iterations==conf->optimizer_max_iterations() &&
                    batches[i].strategy.max_iterations_setting==std::optional<std::string>("spark.sql.optimizer.maxIterations"),
                    "operator batches retain actual SQLConf fixed-point termination");
                auto &names=batches[i].name=="Operator Optimization before Inferring Filters"?before:after;
                for (const auto &rule:batches[i].rules)names.push_back(rule->rule_name());
            }
        }
        check(before==after && std::find(before.begin(),before.end(),"org.apache.spark.sql.catalyst.optimizer.OptimizeRand")!=before.end(),
            "operator passes preserve identical ordered rules and the existing Rand qualification gate");
        const auto protected_rules=optimizer->non_excludable_rules();
        check(std::find(protected_rules.begin(),protected_rules.end(),
            "org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery")!=protected_rules.end(),
            "ordinary predicate lowering remains non-excludable");
    });
    host.close();
}
// Fixture preparation executor returns native completed artifacts. It checks
// the real production action proof but deliberately does not certify Worker
// execution or replace the production QueryService executor.
class ScalarPreparationFixture final : public PlanningJobExecutor {
public:
    enum class Failure { None, Cancel, Execution };
    ScalarPreparationFixture(std::shared_ptr<NativePlanningRuntime> runtime,std::vector<int> rows,
            Failure failure=Failure::None,std::string native_type="BIGINT")
        : runtime_(std::move(runtime)),rows_(std::move(rows)),failure_(failure),native_type_(std::move(native_type)) {
        auto text=(std::filesystem::temp_directory_path()/"lemo-scalar-prepare-XXXXXX").string();
        if (!mkdtemp(text.data())) throw std::runtime_error("scalar preparation fixture directory");
        directory_=text;
    }
    ~ScalarPreparationFixture() override { std::error_code ignored;std::filesystem::remove_all(directory_,ignored); }
    size_t calls=0;
    DeliveredQueryResult run_job(CompiledQuery job) override {
        bool owner=false;try { (void)e::CurrentAccess::get();owner=true; } catch(const std::logic_error &) {}
        check(!owner,"scalar preparation must leave the planning owner before invoking the Job executor");
        check(job.validation && job.native_job && job.result_action_factory && job.subquery_preparation &&
            job.subquery_preparation->matches(job.validation,job.result_stage),
            "formal scalar preparation carries a native Result factory and exact Job proof");
        check(calls<rows_.size(),"scalar preparation submitted an unexpected extra Job");
        for (const auto &stage:job.stages)check(!stage.table_output,"scalar action acquired write responsibilities");
        const auto count=rows_[calls++];
        if (failure_==Failure::Cancel)throw Cancelled();
        if (failure_==Failure::Execution)throw ClusterQueryError("22012","fixture preparation execution failed");
        auto path=directory_/("result-"+std::to_string(calls)+".parquet");
        auto body="SELECT 7::"+native_type_+" AS scalar_value";
        if(count==0)body+=" WHERE FALSE";
        else if(count>1)body+=" UNION ALL SELECT 8::"+native_type_;
        duckdb::DuckDB writer;
        duckdb::Connection connection(writer);
        auto result=connection.Query("COPY ("+std::string(body)+") TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        if(result->HasError())result->ThrowError();
        DeliveredQueryResult delivered;delivered.artifact=path;return delivered;
    }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::vector<int> rows_;
    const Failure failure_;
    const std::string native_type_;
    std::filesystem::path directory_;
};
class RangeMetadataFixture final : public PlanningJobExecutor {
public:
    RangeMetadataFixture() {
        auto text = (std::filesystem::temp_directory_path()/"lemo-range-metadata-XXXXXX").string();
        if (!mkdtemp(text.data())) throw std::runtime_error("range metadata fixture directory");
        directory_ = text;
    }
    ~RangeMetadataFixture() override {
        std::error_code ignored;
        std::filesystem::remove_all(directory_, ignored);
    }
    DeliveredQueryResult run_job(CompiledQuery job) override {
        const auto stage = std::find_if(job.stages.begin(), job.stages.end(), [&](const auto &candidate) {
            return candidate.id == job.result_stage;
        });
        check(!called_ && job.validation && job.native_job && stage != job.stages.end() && stage->native_fragment &&
            is_native_range_sample(*stage->native_fragment),
            "planning-only Window fixture received an unexpected preparation Job");
        called_ = true;
        // Model an empty sample with the exact result types. The fixture's
        // named files remain unopened and the real Range lowerer resumes.
        const auto path = directory_/"sketch.parquet";
        duckdb::DuckDB database;
        duckdb::Connection connection(database);
        auto result = connection.Query("COPY (SELECT NULL::INTEGER AS partition, NULL::BLOB AS key, "
            "NULL::BIGINT AS rows WHERE FALSE) TO " + sql_string(path.string()) + " (FORMAT PARQUET)");
        if (result->HasError()) result->ThrowError();
        DeliveredQueryResult delivered;
        delivered.artifact = path;
        return delivered;
    }
private:
    std::filesystem::path directory_;
    bool called_ = false;
};
void default_pipeline_composition() {
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(&fixture_call_site,
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication application(runtime,context);
    const LogicalSchema schema{{1,"key",{LogicalTypeId::BigInt},true}};
    TableDefinition fixed({"default-source-must-not-open.parquet"},schema);
    auto query=test::scan_query_fixture("default_source",fixed);
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")}});
    query.native_blocks[0].parent=2;
    NativeQueryBlock outer;outer.parent=0;
    outer.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    auto scalar=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true,
        0,0,{},"__lemo_native_subquery",1,{}});
    outer.projections={{"scalar",scalar}};outer.output_schema={{1,"scalar",{LogicalTypeId::BigInt},true}};
    query.native_blocks.push_back(outer);query.native_root=2;
    const auto configuration_for=[](bool disable_cleanup) {
        return [disable_cleanup](e::PlanningOwnerAccess &access) {
        NativeReadSessionOptions options;
        options.planner.leaf_node_default_parallelism = 2;
        if(disable_cleanup) {
            options.preparations.remove_redundant_projects=false;
            options.preparations.ordering_aware_limit_offset=false;
            options.preparations.remove_redundant_sorts=false;
            options.preparations.remove_redundant_window_group_limits=false;
            options.preparations.optimize_out_repartition=false;
        }
        return NativeReadPlanningConfiguration{std::move(options),NativeFixedSplitProvider::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            })};
        };
    };
    const auto run_profile = [&](bool exclude_optional) {
        const auto configuration=configuration_for(exclude_optional);
        auto conf=sql::internal::SQLConf::create_native_safe();
        if (exclude_optional)conf->set_conf_string("spark.sql.optimizer.excludedRules",
            "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
            "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches,"
            "org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery");
        for(auto kind:{NativeQuerySubqueryKind::Any,NativeQuerySubqueryKind::Exists})
        for(bool correlated:{false,true})for(bool value_position:{false,true})for(bool negate:{false,true}) {
            auto predicate_query=test::scan_query_fixture("default_source",fixed);

            auto &blocks=predicate_query.native_blocks;
            auto root=blocks[0];blocks[0].parent=2;
            const auto key=test::query_column(predicate_query,1,"key");
            if(correlated) {
                auto outer_key=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Scalar,
                    {LogicalTypeId::BigInt},true,0,0,{},"__lemo_native_outer_ref",1,{key}});
                blocks[0].filter=comparison_expression("=",key,outer_key);
            }
            auto rhs=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Scalar,
                {LogicalTypeId::BigInt},true,0,0,{},"__lemo_native_subquery_column",1,{}});
            root.subqueries={{kind,1,kind==NativeQuerySubqueryKind::Any?comparison_expression("=",key,rhs):Expression{}}};
            Expression marker=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Scalar,
                {LogicalTypeId::Boolean},kind==NativeQuerySubqueryKind::Any,0,0,{},"__lemo_native_subquery",1,{}});
            if(negate)marker=scalar_expression("not",{marker});
            if(value_position) {
                root.projections={{"membership",marker}};
                root.output_schema={{1,"membership",{LogicalTypeId::Boolean},marker->nullable}};
            } else root.filter=marker;
            blocks.push_back(root);predicate_query.native_root=2;
            // Fixed FinishAnalysis rewrites non-correlated EXISTS to an
            // INTEGER scalar limited to one row; it needs real preparation too.
            const bool collected_exists=!correlated && kind==NativeQuerySubqueryKind::Exists;
            for(int count:collected_exists?std::vector<int>{0,1}:std::vector<int>{0}) {
                ScalarPreparationFixture jobs(runtime,{count},ScalarPreparationFixture::Failure::None,"INTEGER");
                auto planned=application.compile(predicate_query,{{"default_source",fixed}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(root.output_schema),&jobs);
                check(planned.query.validation && planned.query.result_action_factory && planned.output_expr_ids.size()==1 &&
                    jobs.calls==size_t(collected_exists),
                    "default and optional-off IN/NOT IN/EXISTS retain validated artifacts and actual preparation");
            }
        }
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
        for (auto kind : {NativeJoinKind::Right, NativeJoinKind::Full}) {
            const TableDefinition join_source({"outer-join-must-not-open.parquet"},
                {{1,"k",{LogicalTypeId::BigInt},true}});
            const TableCatalog inputs{{"outer_left",join_source},{"outer_right",join_source}};
            auto join_query = test::join_query_fixture(inputs,"outer_left","outer_right",kind);
            auto planned = application.compile(join_query,inputs,conf,configuration,
                identity(),session_identity(),[]{},scalar_storage_schema(join_query.native_blocks[0].output_schema));
            std::function<bool(const NativeTaskFragment &)> qualified;
            qualified = [&](const NativeTaskFragment &fragment) {
                if (fragment.format_version == (kind == NativeJoinKind::Right ? 92u : 93u))
                    return native_task_validation_class(fragment) == 104;
                if (is_native_region(fragment))
                    for (const auto &node : decode_native_region(fragment).nodes)
                        if (qualified(node.fragment)) return true;
                return false;
            };
            bool actual_consumer = false;
            for (const auto &stage : planned.query.stages)
                if (stage.native_fragment && qualified(*stage.native_fragment)) actual_consumer = true;
            check(planned.query.validation && planned.query.result_action_factory && actual_consumer,
                "default and optional-off Right/Full SMJ must pass formal RDD-to-EP validation");
        }
        {
            const TableDefinition source({"full-bnlj-must-not-open.parquet"},{{1,"k",{LogicalTypeId::BigInt},true}});
            const TableCatalog inputs{{"full_left",source},{"full_right",source}};
            auto full=test::join_query_fixture(inputs,"full_left","full_right",NativeJoinKind::Full);
            full.native_blocks[0].joins.back().condition=comparison_expression("<",
                test::query_column(full,1,"k"),test::query_column(full,2,"k"));
            auto planned=application.compile(full,inputs,conf,configuration,identity(),session_identity(),[]{},
                scalar_storage_schema(full.native_blocks[0].output_schema));
            unsigned numbered=0,matches=0;
            std::function<void(const NativeTaskFragment &)> phases=[&](const NativeTaskFragment &fragment) {
                if(fragment.format_version==95){++numbered;check(native_task_validation_class(fragment)==106,"numbering Task gate");}
                if(fragment.format_version==96){++matches;check(native_task_validation_class(fragment)==106,"match-set Task gate");}
                if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)phases(node.fragment);
            };
            for(const auto &stage:planned.query.stages)if(stage.native_fragment)phases(*stage.native_fragment);
            check(planned.query.validation && planned.query.result_action_factory && numbered==1 && matches==1,
                "default and optional-off non-equi Full BNLJ require one shared numbering producer and complete match set");
            auto unsafe=full;
            unsafe.native_blocks[0].joins.back().condition=comparison_expression("<",
                arithmetic_expression(ExpressionKind::Add,test::query_column(unsafe,1,"k"),integer_expression(1)),
                test::query_column(unsafe,2,"k"));
            bool rejected=false;
            try{(void)application.compile(unsafe,inputs,conf,configuration,identity(),session_identity(),[]{},
                scalar_storage_schema(unsafe.native_blocks[0].output_schema));}catch(const std::exception &){rejected=true;}
            check(rejected,"Full BNLJ must retain the potentially throwing ON safety gate");
        }
        {
            const TableDefinition source({"aggregate-window-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            for(bool partitioned:{false,true})for(unsigned profile:{0u,1u,2u}) {
                auto window=test::basic_aggregate_window_query(source,partitioned,profile);
                auto planned=application.compile(window,{{"window_source",source}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(window.native_blocks[0].output_schema));
                bool native_window=false;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    native_window|=fragment.window;
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                };
                for(const auto &stage:planned.query.stages)if(stage.native_fragment)inspect(*stage.native_fragment);
                check(planned.query.validation && planned.query.result_action_factory && native_window &&
                    planned.public_schema.fields.size()==9 && !planned.public_schema.fields[3].nullable &&
                    !planned.public_schema.fields[4].nullable && planned.public_schema.fields[5].nullable &&
                    planned.public_schema.fields[6].nullable,
                    "default/optional-off six aggregate windows require formal complete Single/Hash consumers and native nullable/type facts");
                auto mixed=window;mixed.native_blocks[0].windows[0].end=profile?NativeWindowBoundary::UnboundedFollowing:NativeWindowBoundary::CurrentRow;
                auto split=application.compile(mixed,{{"window_source",source}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(mixed.native_blocks[0].output_schema));
                check(bool(split.query.validation),"mixed frames must use the existing mandatory frame preparation");
                auto bounded=window;bounded.native_blocks[0].windows[0].start=NativeWindowBoundary::Preceding;
                bounded.native_blocks[0].windows[0].start_offset=1;
                auto compile_bounded = [&] {
                    return application.compile(bounded, {{"window_source", source}}, conf, configuration,
                        identity(), session_identity(), [] {}, scalar_storage_schema(bounded.native_blocks[0].output_schema));
                };
                if (bounded.native_blocks[0].windows[0].frame_unit == NativeWindowFrameUnit::Range) {
                    bool refused = false;
                    try { (void)compile_bounded(); }
                    catch (const ClusterQueryError &error) {
                        refused = error.sqlstate == "0A000" && std::string(error.what()).find(
                            "native RANGE integer offsets forbidden") != std::string::npos;
                        if (!refused) throw;
                    }
                    check(refused, "integer ROWS offset must be refused in a RANGE frame");
                } else {
                    auto bounded_plan = compile_bounded();
                    native_window = false;
                    for (const auto &stage : bounded_plan.query.stages)
                        if (stage.native_fragment) inspect(*stage.native_fragment);
                    check(bounded_plan.query.validation && native_window,
                        "qualified bounded ROWS frame must compile to the native Window path");
                }
            }
        }
        {
            const TableDefinition source({"group-a-must-not-open.parquet","group-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            for(unsigned profile=0;profile<5;++profile)for(bool require_all:{false,true})for(bool grouped_optional_off:{false,true}) {
                auto grouped=test::grouped_window_query(source,profile);
                auto selected=sql::internal::SQLConf::create_native_safe();
                selected->set_conf_string("spark.sql.adaptive.enabled","false");
                selected->set_conf_string("spark.sql.requireAllClusterKeysForDistribution",require_all?"true":"false");
                if(grouped_optional_off)selected->set_conf_string("spark.sql.optimizer.excludedRules",
                    "org.apache.spark.sql.catalyst.optimizer.CollapseWindow,org.apache.spark.sql.catalyst.optimizer.TransposeWindow");
                auto planned=application.compile(grouped,{{"window_source",source}},selected,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(grouped.native_blocks[0].output_schema));
                size_t hashes=0;bool composite=false;
                for(const auto &stage:planned.query.stages) {
                    for(const auto &exchange:stage.exchanges)if(exchange.kind==ExchangeKind::Hash)++hashes;
                    std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                        composite|=fragment.window && fragment.partitioning.keys.size()==2;
                        if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                    };
                    if(stage.native_fragment)inspect(*stage.native_fragment);
                }
                check(planned.query.validation && planned.public_schema.fields.size()==9,
                    "grouped windows lost formal compile/public slot consumers");
                if(profile==0 && grouped_optional_off)check(composite && hashes==(require_all?2u:1u),
                    "captured clustered requirement must preserve Hash(grp) subset or add only its real required Exchange");
                if(profile==0 && !require_all && grouped_optional_off) {
                    auto wrong_route=planned.query;wrong_route.validation.reset();bool changed=false;
                    for(auto &stage:wrong_route.stages)for(auto &exchange:stage.exchanges)
                        if(exchange.kind==ExchangeKind::Hash) {
                            exchange.key_fields={3};changed=true;
                            // Keep a legal actual Hash(value) writer/read
                            // contract; the Window G omits value.
                            for(auto &task:stage.tasks)for(auto &output:task.output_ports)
                                if(output.port==exchange.port)output.key_fields=exchange.key_fields;
                        }
                    bool rejected=false;try{validate_plan(wrong_route);}catch(const std::exception &error) {
                        rejected=std::string(error.what()).find("Hash Window has no complete co-located grouping/bucket proof")!=std::string::npos;
                    }
                    check(changed && rejected,"Window must reject an otherwise legal real Hash route outside its logical group");
                }
            }
        }
        {
            const TableDefinition source({"outer-agg-a-must-not-open.parquet","outer-agg-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            for(unsigned profile=0;profile<9;++profile)for(bool replace:{false,true})for(bool require_all:{false,true}) {
                auto query=test::window_aggregate_consumer_query(source,profile);
                auto selected=sql::internal::SQLConf::create_native_safe();selected->set_conf_string("spark.sql.adaptive.enabled","false");
                selected->set_conf_string("spark.sql.execution.replaceHashWithSortAgg",replace?"true":"false");
                selected->set_conf_string("spark.sql.requireAllClusterKeysForDistribution",require_all?"true":"false");
                const auto configured=[configuration,replace](e::PlanningOwnerAccess &access) {
                    auto result=configuration(access);result.session.preparations.replace_hash_with_sort_aggregate=replace;
                    result.session.preparations.requirements.num_shuffle_partitions=2;
                    result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
                };
                auto planned=application.compile(query,{{"window_aggregate",source}},selected,configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
                size_t hashes=0,partials=0;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    partials+=fragment.partitioning.scope==NativePartitionScope::PartialAggregate;
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                };
                for(const auto &stage:planned.query.stages) {
                    for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                    if(stage.native_fragment)inspect(*stage.native_fragment);
                }
                check(planned.query.validation && planned.public_schema.fields.size()==query.native_blocks.back().output_schema.size(),
                    "derived Window to Aggregate/HAVING lost its actual formal artifact");
                if(profile==1)check(hashes==(require_all?2u:1u),"outer aggregate must preserve the captured subset/full grouping branch");
                if(profile==2)check(hashes==0 && (replace?partials==0:partials>0),
                    "Single grouped Complete must keep the actual replacement phase and avoid Hash Shuffle");
                if(profile==3)check(hashes==2,"unrelated aggregate groups require the source's actual new Hash domain");
            }
        }
        {
            const TableDefinition source({"union-join-a-must-not-open.parquet","union-join-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            for(bool hash:{false,true}) {
                const auto selected=[&] {
                    auto result=sql::internal::SQLConf::create_native_safe();
                    result->set_conf_string("spark.sql.adaptive.enabled","false");
                    result->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");
                    if(exclude_optional)result->set_conf_string("spark.sql.optimizer.excludedRules",
                        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
                        "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches");
                    return result;
                };
                const auto configured=[configuration,hash](e::PlanningOwnerAccess &access) {
                    auto result=configuration(access);auto &join=result.session.planner.join_selection.join_selection;
                    join.auto_broadcast_join_threshold=-1;join.num_shuffle_partitions=2;
                    join.testing=hash;join.force_apply_shuffled_hash_join=hash?"true":"false";
                    result.session.preparations.exchange_reuse=false;
                    result.session.preparations.requirements.num_shuffle_partitions=2;
                    result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
                };
                for(unsigned profile=0;profile<12;++profile)
                for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
                    if(profile!=0 && profile!=6 && profile!=7 && profile!=11 && kind!=NativeJoinKind::Inner)continue;
                    const auto query=test::union_join_consumer_query(source,profile,kind);
                    auto planned=application.compile(query,{{"union_bridge",source}},selected(),configured,
                        identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
                    size_t hashes=0,joins=0,restored_joins=0;
                    duckdb::DuckDB database(nullptr);
                    std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                        if(is_native_region(fragment)) {
                            for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                            return;
                        }
                        if(fragment.partitioning.scope!=NativePartitionScope::HashJoin)return;
                        ++joins;
                        const auto ordered=fragment.format_version==65 || fragment.format_version==72 ||
                            fragment.format_version==76 || fragment.format_version==77 || fragment.format_version==92 || fragment.format_version==93;
                        check(ordered==!hash,"UNION Join must keep the selected SHJ/SMJ native qualification");
                        const std::vector<NativeHashKey> expected=profile==9?std::vector<NativeHashKey>{{1,1},{1,3},{2,1},{2,3}}:
                            profile==10?std::vector<NativeHashKey>{{1,3},{1,2},{2,1},{2,3}}:
                                std::vector<NativeHashKey>{{1,1},{2,1}};
                        check(fragment.partitioning.keys==expected,"UNION Join must preserve its exact ordered native key positions");
                        duckdb::Connection receiver(database);
                        auto restored=restore_native_task_plan(receiver,fragment);
                        std::function<void(duckdb::LogicalOperator &)> visit=[&](duckdb::LogicalOperator &node) {
                            if(node.type==duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
                                ++restored_joins;
                                const auto &join=node.Cast<duckdb::LogicalComparisonJoin>();
                                check(join.join_type==(kind==NativeJoinKind::Left?duckdb::JoinType::LEFT:
                                    kind==NativeJoinKind::Right?duckdb::JoinType::RIGHT:kind==NativeJoinKind::Full?duckdb::JoinType::OUTER:duckdb::JoinType::INNER),
                                    "native UNION Join changed outer/inner semantics");
                                for(size_t side=0;side<2;++side) {
                                    const auto &schema=query.native_blocks.back().inputs[side].schema;
                                    check(node.children[side]->types.size()==schema.size(),"Join receiver lost the actual Union input layout");
                                    for(size_t i=0;i<schema.size();++i)check(node.children[side]->types[i]==
                                        (schema[i].name=="w" && !((profile==1 && side==1) || (profile==2 && side==0))?
                                            duckdb::LogicalType::HUGEINT:decode_duckdb_type(schema[i].type)),
                                        "Join receiver must decode native UNION payloads before local computation");
                                }
                            }
                            for(auto &child:node.children)visit(*child);
                        };
                        visit(*restored.root);
                    };
                    for(const auto &stage:planned.query.stages) {
                        for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                        if(stage.native_fragment)inspect(*stage.native_fragment);
                    }
                    const size_t expected_hashes=profile==1 || profile==2?4u:profile==3 || profile==5?5u:profile==4?7u:profile==8?2u:6u;
                    check(planned.query.validation && planned.query.result_action_factory && joins==1 && restored_joins==1 && hashes==expected_hashes,
                        "UNION Join must consume real Shuffle parents and cannot inherit branch Hash/Single proofs");
                    const auto &schema=query.native_blocks.back().output_schema;
                    check(planned.public_schema.fields.size()==schema.size(),"UNION Join changed public output width");
                    for(size_t i=0;i<schema.size();++i)check(planned.public_schema.fields[i].data_type.EqualsIncludingCollation(decode_duckdb_type(schema[i].type)),
                        "UNION Join changed its final public output type");
                }
                auto invalid=test::union_join_consumer_query(source,0,NativeJoinKind::Inner);
                auto &outer=invalid.native_blocks.back();
                outer.joins.back().condition=comparison_expression("=",bind_column(1,"l",outer.inputs[0].schema,"w"),
                    bind_column(2,"r",outer.inputs[1].schema,"w"));
                try {
                    const auto non_hash=application.compile(invalid,{{"union_bridge",source}},selected(),configured,
                        identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema));
                    std::function<void(const NativeTaskFragment &)> reject_hash=[&](const NativeTaskFragment &fragment) {
                        check(fragment.partitioning.scope!=NativePartitionScope::HashJoin &&
                            fragment.format_version!=65 && fragment.format_version!=72 && fragment.format_version!=76 &&
                            fragment.format_version!=77 && fragment.format_version!=92 && fragment.format_version!=93,
                            "HUGEINT payload must not acquire distributed SHJ/SMJ key qualification");
                        if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)reject_hash(node.fragment);
                    };
                    for(const auto &stage:non_hash.query.stages) {
                        if(stage.native_fragment)reject_hash(*stage.native_fragment);
                        for(const auto &variant:stage.native_variants)reject_hash(variant);
                    }
                } catch(const ClusterQueryError &error) {
                    check(error.sqlstate=="0A000","unqualified HUGEINT Join key changed the unsupported SQLSTATE");
                }
                const auto valid=test::union_join_consumer_query(source,0,NativeJoinKind::Inner);
                check(application.compile(valid,{{"union_bridge",source}},selected(),configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(valid.native_blocks.back().output_schema)).query.validation!=nullptr,
                    "unqualified HUGEINT Join key must not poison later legal UNION payload compilation");
            }
        }
        {
            const TableDefinition source({"union-window-a-must-not-open.parquet","union-window-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            const auto configured=[configuration](e::PlanningOwnerAccess &access) {
                auto result=configuration(access);result.session.preparations.exchange_reuse=false;
                result.session.preparations.requirements.num_shuffle_partitions=2;
                result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
            };
            const auto selected=[&] {
                auto result=sql::internal::SQLConf::create_native_safe();
                if(exclude_optional)result->set_conf_string("spark.sql.optimizer.excludedRules",
                    "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
                    "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches,"
                    "org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery");
                result->set_conf_string("spark.sql.adaptive.enabled","false");return result;
            };
            for(unsigned profile=0;profile<12;++profile) {
                const auto query=test::union_window_consumer_query(source,profile);
                auto planned=application.compile(query,{{"union_bridge",source}},selected(),configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
                size_t hashes=0,windows=0,wide_arguments=0;
                duckdb::DuckDB database(nullptr);
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    if(is_native_region(fragment)) {
                        for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                        return;
                    }
                    if(!fragment.window)return;
                    ++windows;
                    // Source-port registration belongs to this fragment only.
                    duckdb::Connection receiver(database);
                    auto restored=restore_native_task_plan(receiver,fragment);
                    std::function<void(duckdb::LogicalOperator &)> visit=[&](duckdb::LogicalOperator &node) {
                        if(node.type==duckdb::LogicalOperatorType::LOGICAL_WINDOW)
                            for(const auto &expression:node.expressions)
                                for(const auto &argument:expression->Cast<duckdb::BoundWindowExpression>().GetChildren())
                                    wide_arguments+=argument->GetReturnType()==duckdb::LogicalType::HUGEINT;
                        for(auto &child:node.children)visit(*child);
                    };
                    visit(*restored.root);
                };
                for(const auto &stage:planned.query.stages) {
                    for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                    if(stage.native_fragment)inspect(*stage.native_fragment);
                }
                const auto &schema=query.native_blocks.back().output_schema;
                check(planned.query.validation && planned.query.result_action_factory && planned.public_schema.fields.size()==schema.size(),
                    "UNION ALL to upper Window lost its full formal artifact");
                for(size_t i=0;i<schema.size();++i)check(planned.public_schema.fields[i].data_type.EqualsIncludingCollation(decode_duckdb_type(schema[i].type)),
                    "upper Window must retain the declared final public schema");
                if(profile!=6 && profile!=7) {
                    const size_t expected_hashes=(profile==1 || (profile>=8 && profile!=9))?2u:
                        profile==9?1u:profile==2 || profile==4?2u:profile==3?4u:3u;
                    check(hashes==expected_hashes && windows>0,
                        "upper Window must prepare Union's complete domain without inheriting a branch Hash/Single proof");
                    if(profile!=10)check(wide_arguments==(profile==11?1u:3u),
                        "restored upper Window must consume its exact native HUGEINT argument occurrences");
                }
            }
            auto invalid=test::union_window_consumer_query(source,0);
            auto &outer=invalid.native_blocks.back();
            const auto w=bind_column(1,"united",outer.inputs[0].schema,"w");
            for(auto &window:outer.windows)window.partitions={w};
            unsupported([&]{application.compile(invalid,{{"union_bridge",source}},selected(),configured,
                identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema));});
            const auto valid=test::union_window_consumer_query(source,0);
            check(application.compile(valid,{{"union_bridge",source}},selected(),configured,
                identity(),session_identity(),[]{},scalar_storage_schema(valid.native_blocks.back().output_schema)).query.validation!=nullptr,
                "refused HUGEINT partition key must not poison legal Window payload consumption");
        }
        {
            const TableDefinition source({"union-aggregate-a-must-not-open.parquet","union-aggregate-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            const auto configured=[configuration](e::PlanningOwnerAccess &access) {
                auto result=configuration(access);result.session.preparations.exchange_reuse=false;
                result.session.preparations.replace_hash_with_sort_aggregate=false;
                result.session.preparations.requirements.num_shuffle_partitions=2;
                result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
            };
            const auto selected=[&] {
                auto result=sql::internal::SQLConf::create_native_safe();
                if(exclude_optional)result->set_conf_string("spark.sql.optimizer.excludedRules",
                    "org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.CollapseProject,"
                    "org.apache.spark.sql.catalyst.optimizer.NullPropagation,org.apache.spark.sql.catalyst.optimizer.PushFoldableIntoBranches,"
                    "org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery");
                result->set_conf_string("spark.sql.adaptive.enabled","false");
                result->set_conf_string("spark.sql.execution.replaceHashWithSortAgg","false");return result;
            };
            for(unsigned profile=0;profile<11;++profile) {
                const auto query=test::union_aggregate_consumer_query(source,profile);
                auto planned=application.compile(query,{{"union_bridge",source}},selected(),configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks.back().output_schema));
                size_t hashes=0,partials=0;
                std::vector<duckdb::LogicalType> exported,merged;
                duckdb::DuckDB database(nullptr);
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    if(is_native_region(fragment)) {
                        for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                        return;
                    }
                    const bool partial=fragment.partitioning.scope==NativePartitionScope::PartialAggregate;
                    const bool state_codec = fragment.format_version == 3 || fragment.state_codec;
                    if(partial) check(state_codec,"native Partial must retain its state carrier capability");
                    if(!partial && fragment.partitioning.scope!=NativePartitionScope::HashAggregate &&
                            (fragment.partitioning.scope!=NativePartitionScope::Single || !state_codec ||
                             fragment.window || fragment.composition))return;
                    // Source ports are fragment-local; their native registration
                    // must not leak between the Partial and Final receivers.
                    duckdb::Connection receiver(database);
                    auto restored=restore_native_task_plan(receiver,fragment);
                    std::function<void(duckdb::LogicalOperator &)> visit=[&](duckdb::LogicalOperator &node) {
                        if(node.type==duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)
                            for(const auto &expression:node.expressions) {
                                if(expression->GetExpressionClass()!=duckdb::ExpressionClass::BOUND_AGGREGATE)continue;
                                const auto &call=expression->Cast<duckdb::BoundAggregateExpression>();
                                if (call.StateExportMode() == duckdb::AggregateStateExportMode::STATE_EXPORT) {
                                    check(partial && call.GetReturnType().IsAggregateState(),
                                        "Partial must export the original typed native state");
                                    ++partials;
                                    exported.push_back(call.GetReturnType());
                                } else if(call.Function().GetName().GetIdentifierName()=="combine_aggr") {
                                    check(call.GetChildren().size()==1 && call.GetChildren()[0]->GetReturnType().IsAggregateState() &&
                                        call.GetReturnType().EqualsIncludingCollation(call.GetChildren()[0]->GetReturnType()),
                                        "Final must merge its actual typed input state without changing its identity");
                                    merged.push_back(call.GetReturnType());
                                }
                            }
                        for(auto &child:node.children)visit(*child);
                    };
                    visit(*restored.root);
                };
                for(const auto &stage:planned.query.stages) {
                    for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                    if(stage.native_fragment)inspect(*stage.native_fragment);
                }
                const auto &schema=query.native_blocks.back().output_schema;
                check(planned.query.validation && planned.query.result_action_factory && planned.public_schema.fields.size()==schema.size(),
                    "UNION ALL to Aggregate/HAVING lost its complete formal artifact");
                for(size_t i=0;i<schema.size();++i)check(planned.public_schema.fields[i].data_type.EqualsIncludingCollation(decode_duckdb_type(schema[i].type)),
                    "UNION aggregate must export only its declared final public types");
                // Union combines real branch domains, including two Single
                // Windows. It cannot claim either branch's Hash/Single proof.
                if(profile==0 || profile==1 || profile==2 || profile==3 || profile==4 || profile==5 || profile==9) {
                    check(hashes==(profile==1?2u:profile==9?1u:profile==2 || profile==4?2u:profile==3?4u:3u) && partials>0 &&
                        exported.size()==4 && merged.size()==4,
                        "UNION aggregate must retain four native Partial/Final states and its actual required distribution");
                    for(size_t i=0;i<exported.size();++i)check(exported[i].EqualsIncludingCollation(merged[i]),
                        "Final must restore exactly the actual Partial's ordered function/state identities");
                }
            }
            for(bool distinct:{false,true}) {
                auto query=test::union_aggregate_consumer_query(source,0);
                auto &outer=query.native_blocks.back();
                const auto w=bind_column(1,"united",outer.inputs[0].schema,"w");
                if(distinct)outer.aggregates[2].distinct=true;
                else {
                    outer.groups={w};outer.projections[0].expression=w;
                    outer.output_schema[0].type={LogicalTypeId::Decimal,38,0};
                }
                unsupported([&]{application.compile(query,{{"union_bridge",source}},selected(),configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema));});
            }
            const auto valid=test::union_aggregate_consumer_query(source,0);
            check(application.compile(valid,{{"union_bridge",source}},selected(),configured,
                identity(),session_identity(),[]{},scalar_storage_schema(valid.native_blocks.back().output_schema)).query.validation!=nullptr,
                "refused HUGEINT grouping must not poison subsequent legal payload aggregation");
        }
        {
            const TableDefinition source({"union-bridge-a-must-not-open.parquet","union-bridge-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            const auto configured=[configuration](e::PlanningOwnerAccess &access) {
                auto result=configuration(access);result.session.preparations.exchange_reuse=false;
                result.session.preparations.requirements.num_shuffle_partitions=2;
                result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
            };
            for(unsigned profile=0;profile<10;++profile) {
                auto query=test::union_native_bridge_query(source,profile);
                auto selected=sql::internal::SQLConf::create_native_safe();selected->set_conf_string("spark.sql.adaptive.enabled","false");
                const auto &schema=query.native_blocks[query.native_root-1].output_schema;
                auto planned=application.compile(query,{{"union_bridge",source}},selected,configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(schema));
                size_t hashes=0,windows=0;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    windows+=fragment.window;
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                };
                for(const auto &stage:planned.query.stages) {
                    for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                    std::set<uint32_t> inspected;
                    for (const auto &task : stage.tasks) {
                        if (inspected.insert(task.native_variant).second)
                            inspect(plan_native_fragment(stage, task));
                    }
                }
                const size_t expected=profile==4?3:profile==1 || profile==2 || profile==3 || profile==6?1:2;
                if (!(planned.query.validation && planned.query.result_action_factory && windows>0 &&
                    planned.public_schema.fields.size()==schema.size()))
                    throw std::runtime_error("UNION ALL native bridge lost its formal output or real Window consumer: profile=" +
                        std::to_string(profile) + " windows=" + std::to_string(windows) +
                        " hash_exchanges=" + std::to_string(hashes) + " schema_width=" +
                        std::to_string(planned.public_schema.fields.size()));
                check(hashes==(profile==9?0:expected),"UNION ALL native bridge must not add Hash materialization to actual Window branches");
                for(size_t i=0;i<schema.size();++i)check(planned.public_schema.fields[i].data_type.EqualsIncludingCollation(decode_duckdb_type(schema[i].type)),
                    "UNION ALL native bridge changed its declared final public type");
            }
        }
        {
            const TableDefinition source({"window-set-a-must-not-open.parquet","window-set-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            for(bool replace:{false,true})for(bool require_all:{false,true}) {
                auto selected=sql::internal::SQLConf::create_native_safe();selected->set_conf_string("spark.sql.adaptive.enabled","false");
                selected->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");
                selected->set_conf_string("spark.sql.execution.replaceHashWithSortAgg",replace?"true":"false");
                selected->set_conf_string("spark.sql.requireAllClusterKeysForDistribution",require_all?"true":"false");
                const auto configured=[configuration,replace](e::PlanningOwnerAccess &access) {
                    auto result=configuration(access);result.session.preparations.replace_hash_with_sort_aggregate=replace;
                    result.session.planner.join_selection.join_selection.auto_broadcast_join_threshold=-1;
                    result.session.preparations.requirements.num_shuffle_partitions=2;
                    result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
                };
                for(unsigned profile=0;profile<6;++profile) {
                    auto query=test::window_distinct_consumer_query(source,profile);
                    auto planned=application.compile(query,{{"window_set",source}},selected,configured,
                        identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
                    size_t hashes=0,inherited=0;std::optional<NativeTaskFragment> certified;
                    std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                        if(fragment.partitioning.scope==NativePartitionScope::PartialGroups && !fragment.output_lineage.empty()) {
                            ++inherited;certified=fragment;
                            check(fragment.format_version==62 && fragment.partitioning.keys.size()==2 && fragment.output_lineage.size()==2,
                                "inherited grouping-only Partial must retain full G and direct native lineage with its existing composite codec");
                        }
                        if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                    };
                    for(const auto &stage:planned.query.stages) {
                        for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                        if(stage.native_fragment)inspect(*stage.native_fragment);
                    }
                    check(planned.query.validation && planned.public_schema.fields.size()==2,"Window DISTINCT lost its formal result");
                    if(profile==2)check(hashes==0,"Single Window DISTINCT must retain Complete input without synthetic Hash");
                    else if(profile==3)check(hashes==2,"Window DISTINCT with hidden route requires its actual new Hash Exchange");
                    else check(hashes==(require_all?2u:1u),"Window DISTINCT must preserve the captured subset/full grouping branch");
                    if(!replace && !require_all && profile!=2 && profile!=3)
                        check(inherited>0,"co-located Window DISTINCT must authenticate its grouping-only Partial before local Final");
                    if(profile==4 && !replace && !require_all && !exclude_optional) {
                        check(certified.has_value(),"lineage negative requires an actual inherited grouping-only Partial");
                        duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
                        (void)restore_native_task_plan(receiver,*certified);
                        auto forged=*certified;
                        check(forged.output_lineage.front().source.field!=forged.output_lineage.back().source.field,
                            "lineage negative must start from distinct same-type nullable input slots");
                        forged.output_lineage.front().source.field=forged.output_lineage.back().source.field;
                        bool rejected=false;try{(void)restore_native_task_plan(receiver,forged);}catch(const std::exception &error) {
                            rejected=std::string(error.what()).find("native output lineage differs from actual computation")!=std::string::npos;
                        }
                        check(rejected,"Worker must re-prove grouping lineage against its native body, not trust same-type metadata");
                    }
                }
                for(auto kind:{NativeQueryKind::UnionAll,NativeQueryKind::UnionDistinct,NativeQueryKind::IntersectDistinct,
                        NativeQueryKind::ExceptDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptAll})
                for(unsigned profile=0;profile<6;++profile) {
                    // UNION ALL adds no HashAggregate, and these Windows have
                    // one partition key or Single input. Neither switch changes
                    // this path; retain every input profile in the base pair.
                    if(kind==NativeQueryKind::UnionAll && (replace || require_all))continue;
                    if((replace || require_all) && profile>1)continue;
                    auto query=test::window_set_consumer_query(source,kind,profile);
                    auto planned=application.compile(query,{{"window_set",source}},selected,configured,
                        identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks[2].output_schema));
                    size_t hashes=0,windows=0,replications=0;
                    std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                        windows+=fragment.window;replications+=fragment.format_version==94;
                        if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                    };
                    for(const auto &stage:planned.query.stages) {
                        for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                        if(stage.native_fragment)inspect(*stage.native_fragment);
                    }
                    check(planned.query.validation && windows>0 && planned.public_schema.fields.size()==2,
                        "set operation must consume actual computed Window branches through the formal entry");
                    if(kind==NativeQueryKind::UnionAll)check(hashes==(profile==1?0u:2u),
                        "UnionAll must preserve each Window occurrence without adding Hash materialization");
                    if(kind==NativeQueryKind::IntersectAll || kind==NativeQueryKind::ExceptAll)
                        check(replications>0,"ALL multiplicities must reach the existing ReplicateRows Task consumer");
                }
            }
        }
        {
            const TableDefinition source({"window-join-a-must-not-open.parquet","window-join-b-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            for(bool hash:{false,true})for(unsigned profile=0;profile<11;++profile)
            for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
                if(profile>3 && kind!=NativeJoinKind::Inner)continue;
                auto query=test::window_join_consumer_query(source,profile,kind);
                auto selected=sql::internal::SQLConf::create_native_safe();selected->set_conf_string("spark.sql.adaptive.enabled","false");
                selected->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");
                selected->set_conf_string("spark.sql.shuffle.partitions","2");
                selected->set_conf_string("spark.sql.optimizer.excludedRules","org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
                // Supply a small source estimate for the fixture's unopened paths.
                // The Window adds a column, so its estimate can exceed the default
                // unknown source estimate before EnsureRequirements compares it.
                if (profile == 2) selected->set_conf_string("spark.sql.defaultSizeInBytes", "1024");
                const auto configured=[configuration,hash,profile](e::PlanningOwnerAccess &access) {
                    auto result=configuration(access);auto &join=result.session.planner.join_selection.join_selection;
                    if (profile == 2) {
                        join.statistics.default_size_in_bytes = 1024;
                        result.session.preparations.requirements.statistics.default_size_in_bytes = 1024;
                    }
                    join.auto_broadcast_join_threshold=-1;join.num_shuffle_partitions=2;
                    // Existing upstream testing-only selection; production
                    // has no new switch or algorithm fallback.
                    join.testing=hash;join.force_apply_shuffled_hash_join=hash?"true":"false";
                    result.session.preparations.requirements.num_shuffle_partitions=2;
                    result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
                };
                auto planned = [&] {
                    try {
                        return application.compile(query, {{"window_join", source}}, selected, configured,
                            identity(), session_identity(), [] {}, scalar_storage_schema(query.native_blocks.back().output_schema));
                    } catch (const std::exception &error) {
                        throw std::runtime_error("Window Join hash=" + std::to_string(hash) +
                            " profile=" + std::to_string(profile) + " kind=" + std::to_string(unsigned(kind)) +
                            ": " + error.what());
                    }
                }();
                size_t hashes=0,joins=0,narrow_joins=0;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    if(fragment.partitioning.scope==NativePartitionScope::HashJoin) {
                        ++joins;
                        check(hash?(fragment.format_version!=65 && fragment.format_version!=72 && fragment.format_version!=92 && fragment.format_version!=93):
                            (fragment.format_version==65 || fragment.format_version==72 || fragment.format_version==92 || fragment.format_version==93),
                            "Window consumer did not retain the selected SHJ/SMJ native qualification");
                    }
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes) {
                        if(node.fragment.partitioning.scope==NativePartitionScope::HashJoin)
                            for(const auto &input:node.inputs)narrow_joins+=input.node!=0 || !input.nodes.empty();
                        inspect(node.fragment);
                    }
                };
                for(const auto &stage:planned.query.stages) {
                    for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
                    if(stage.native_fragment) {
                        inspect(*stage.native_fragment);
                        if(stage.native_fragment->partitioning.scope==NativePartitionScope::HashJoin)
                            for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)narrow_joins+=port.kind==PartitionReadKind::Narrow;
                    }
                }
                check(planned.query.validation && joins>0 && planned.public_schema.fields.size()==query.native_blocks.back().output_schema.size(),
                    "Window to Join lost its formal result or selected Join computation");
                if (profile == 2 && hashes != 0)
                    throw std::runtime_error("complete Single Window pair synthesized " + std::to_string(hashes) +
                        " Hash exchanges: hash=" + std::to_string(hash) + " kind=" + std::to_string(unsigned(kind)) +
                        " stages=" + std::to_string(planned.query.stages.size()));
                else if(profile==0 || profile==3 || profile==6 || profile==7 || profile==9)
                    check(hashes>0 && hashes<=2 && narrow_joins>0,"compatible Window Join tuple must consume computed output without extra Shuffle");
                else if(profile==4)check(hashes>2,"unrelated Join keys require actual new prepared Exchanges");
                if(profile==3 && kind==NativeJoinKind::Inner && !exclude_optional) {
                    auto wrong=planned.query;wrong.validation.reset();bool changed=false;
                    for(auto &stage:wrong.stages)for(auto &exchange:stage.exchanges)
                        if(exchange.kind==ExchangeKind::Hash && exchange.hash_fields().size()==2) {
                            auto fields=exchange.hash_fields();std::reverse(fields.begin(),fields.end());exchange.key_fields=fields;changed=true;
                            for(auto &task:stage.tasks)for(auto &output:task.output_ports)if(output.port==exchange.port)output.key_fields=fields;
                        }
                    bool rejected=false;try{validate_plan(wrong);}catch(const std::exception &error) {
                        rejected=std::string(error.what()).find("native keyed operator hash key mismatch")!=std::string::npos;
                    }
                    check(changed && rejected,"Join must reject a reordered actual Hash tuple even though Window grouping remains co-located");
                }
            }
        }
        {
            const TableDefinition source({"child-a-must-not-open.parquet","child-b-must-not-open.parquet"},
                {{1,"k",{LogicalTypeId::BigInt},true},{2,"v",{LogicalTypeId::BigInt},true}});
            const auto configured=[configuration](e::PlanningOwnerAccess &access) {
                auto result=configuration(access);result.session.preparations.requirements.num_shuffle_partitions=4;
                result.session.preparations.requirements.default_num_shuffle_partitions=4;return result;
            };
            for(unsigned shape=0;shape<6;++shape) {
                auto child=test::window_child_query(source,shape);
                auto planned=application.compile(child,{{"window_child",source}},conf,configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(child.native_blocks[0].output_schema));
                bool window=false;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    window|=fragment.window;
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                };
                for(const auto &stage:planned.query.stages)if(stage.native_fragment)inspect(*stage.native_fragment);
                check(window && planned.query.validation && planned.query.result_action_factory &&
                    planned.public_schema.fields.size()==child.native_blocks[0].output_schema.size() &&
                    !planned.public_schema.fields.back().nullable,
                    "same-block Join/Aggregate/HAVING/VALUES Window must retain its formal artifact with cleanup enabled or disabled");
            }
        }
        {
            const TableDefinition source({"terminal-a-must-not-open.parquet","terminal-b-must-not-open.parquet"},
                {{1,"k",{LogicalTypeId::BigInt},true},{2,"v",{LogicalTypeId::BigInt},true}});
            for(unsigned profile=0;profile<8;++profile) {
                auto query=test::window_terminal_query(source,profile);
                NativePlanningOptions policy;
                set_native_optimizer_rule(policy.optimizer, "distributed-topn", profile != 7);
                const auto prepared = prepare_native_read_query(query, 2, policy, false, false, false);
                const auto configured=[configuration, &prepared](e::PlanningOwnerAccess &access) {
                    auto result=configuration(access);result.session.preparations.requirements.num_shuffle_partitions=2;
                    result.session.preparations.requirements.default_num_shuffle_partitions=2;
                    result.session.planner.top_k_sort_fallback_threshold =
                        prepared.configure(access).session.planner.top_k_sort_fallback_threshold;
                    return result;
                };
                auto planned = [&] {
                    try {
                        return application.compile(query,{{"window_terminal",source}},conf,configured,
                            identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks[0].output_schema));
                    } catch (const RangeSamplingRequired &required) {
                        throw std::runtime_error("Window terminal profile=" + std::to_string(profile) +
                            " optional_rules_disabled=" + std::to_string(exclude_optional) + ": " +
                            required.what() + "\n" + required.physical_plan);
                    }
                }();
                bool local=false,global=false;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    if(fragment.topn) {
                        const auto &topn=*fragment.topn;
                        if(topn.role==NativeTopNRole::Local){local=true;check(topn.limit==4 && topn.offset==0,"Window TopK Candidate applied offset too early");}
                        else {
                            global=true;
                            // Unordered LIMIT/OFFSET can retain the input
                            // ordering for its four-row prefix. The network
                            // fixture verifies the final three-row slice.
                            const bool unordered_prefix=profile==4 && topn.limit==4 && topn.offset==0;
                            if (!unordered_prefix && (topn.limit!=3 || topn.offset!=(profile==6?100u:1u)))
                                throw std::runtime_error("Window TopK Final lost its actual slice: profile=" + std::to_string(profile) +
                                    " optional_rules_disabled=" + std::to_string(exclude_optional) + " limit=" +
                                    std::to_string(topn.limit) + " offset=" + std::to_string(topn.offset));
                        }
                    }
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                };
                for(const auto &stage:planned.query.stages)if(stage.native_fragment)inspect(*stage.native_fragment);
                check(planned.query.validation && planned.query.result_action_factory &&
                    planned.public_schema.fields.size()==(profile==2?2u:3u),"Window terminal leaked hidden columns or lost formal output");
                if(profile==1)check(local && global,"partitioned Window terminal must retain both TopK phases");
                if(profile==2 || profile==6)check(global,"ordered Window terminal omitted its Global TopK");
                if(profile==7)check(!local && !global,"TopK threshold fallback was bypassed for Window terminal");
            }
        }
        {
            const TableDefinition source({"bridge-a-must-not-open.parquet","bridge-b-must-not-open.parquet"},
                {{1,"k",{LogicalTypeId::BigInt},true},{2,"v",{LogicalTypeId::BigInt},true}});
            for(unsigned mode=0;mode<4;++mode)for(bool push_projection:{false,true}) {
                auto query=test::window_terminal_bridge_query(source,mode);
                auto selected=sql::internal::SQLConf::create_native_safe();
                auto excluded=conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("");
                if(!push_projection){if(!excluded.empty())excluded+=',';excluded+="org.apache.spark.sql.catalyst.optimizer.PushProjectionThroughLimit";}
                if(!excluded.empty())selected->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
                const auto configured=[configuration](e::PlanningOwnerAccess &access) {
                    auto result=configuration(access);result.session.preparations.requirements.num_shuffle_partitions=2;
                    result.session.preparations.requirements.default_num_shuffle_partitions=2;return result;
                };
                RangeMetadataFixture jobs;
                auto planned=application.compile(query,{{"window_terminal",source}},selected,configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(query.native_blocks[0].output_schema),&jobs);
                check(planned.query.validation && planned.query.result_action_factory && planned.public_schema.fields.size()==2 &&
                    planned.public_schema.fields[1].data_type==duckdb::LogicalType::DECIMAL(38,0),
                    "Window SUM public bridge must remain legal with full, prefix or empty retained ordering and projection pushdown disabled");
            }
        }
        {
            const TableDefinition source({"wgl-source-a-must-not-open.parquet","wgl-source-b-must-not-open.parquet","wgl-source-c-must-not-open.parquet"},
                {{1,"grp",{LogicalTypeId::BigInt},true},{2,"key",{LogicalTypeId::BigInt},true},{3,"value",{LogicalTypeId::BigInt},true}});
            auto window = test::ranked_filter_query(source, 3);
            const auto schema = window.native_blocks[0].output_schema;
            const auto configured=[configuration](e::PlanningOwnerAccess &access) {
                auto result=configuration(access);result.session.preparations.requirements.num_shuffle_partitions=4;
                result.session.preparations.requirements.default_num_shuffle_partitions=4;return result;
            };
            for(bool enabled:{true,false}) {
                NativePlanningOptions policy;
                set_native_optimizer_rule(policy.optimizer, "window-group-limit", enabled);
                auto selected_conf = prepare_native_read_query(window, 4, policy, false, false, false).conf;
                auto excluded=conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("");
                if (const auto window_rules = selected_conf->optimizer_excluded_rules()) {
                    if (!excluded.empty()) excluded += ',';
                    excluded += *window_rules;
                }
                if(!excluded.empty())selected_conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
                auto planned=application.compile(window,{{"window_source",source}},selected_conf,configured,
                    identity(),session_identity(),[]{},scalar_storage_schema(schema));
                size_t candidates=0;bool full_window=false;
                std::function<void(const NativeTaskFragment &)> inspect=[&](const NativeTaskFragment &fragment) {
                    if(fragment.format_version==89 || fragment.format_version==97)++candidates;
                    else full_window|=fragment.window;
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)inspect(node.fragment);
                };
                for(const auto &stage:planned.query.stages)if(stage.native_fragment)inspect(*stage.native_fragment);
                check(planned.query.validation && planned.query.result_action_factory && full_window &&
                    (enabled ? candidates > 0 : candidates == 0) && planned.public_schema.fields.size()==4 &&
                    !planned.public_schema.fields.back().nullable,
                    "native BIGINT rank inference must honor rule exclusion and retain the full Window");
            }
        }
        for (auto kind : {NativeQueryKind::IntersectAll, NativeQueryKind::ExceptAll}) {
            auto set = test::scan_query_fixture("default_source", fixed);

            auto left = set.native_blocks[0], right = left;
            right.filter = comparison_expression(">", test::query_column(set,1,"key"), integer_expression(1));
            NativeQueryBlock operation; operation.kind = kind; operation.left = 1; operation.right = 2;
            operation.output_schema = left.output_schema;
            set.native_blocks = {left,right,operation}; set.native_root = 3;
            auto planned = application.compile(set, {{"default_source",fixed}}, conf, configuration,
                identity(),session_identity(),[]{},scalar_storage_schema(operation.output_schema));
            std::function<bool(const NativeTaskFragment &)> has_replication;
            has_replication = [&](const NativeTaskFragment &fragment) {
                if (fragment.format_version == 94) return native_task_validation_class(fragment) == 105;
                if (is_native_region(fragment))
                    for (const auto &node : decode_native_region(fragment).nodes)
                        if (has_replication(node.fragment)) return true;
                return false;
            };
            bool actual_consumer = false;
            for (const auto &stage : planned.query.stages)
                if (stage.native_fragment && has_replication(*stage.native_fragment)) actual_consumer = true;
            check(planned.query.validation && planned.query.result_action_factory && actual_consumer &&
                planned.public_schema.fields.size() == 1 && planned.query.stages.size() >= 2,
                "default and optional-off ALL lower through source rules, aggregate stages and qualified ReplicateRows Task");
        }
        for (int count : {0,1,2}) {
            ScalarPreparationFixture jobs(runtime,{count});
            if (count==2) {
                bool failed=false;
                try { (void)application.compile(query,{{"default_source",fixed}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&jobs); }
                catch(const ClusterQueryError &error) { failed=true;check(error.sqlstate=="21000","scalar cardinality preserves source SQLSTATE"); }
                check(failed && jobs.calls==1,"scalar second-row witness must fail after one actual preparation");
            } else {
                auto result=application.compile(query,{{"default_source",fixed}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&jobs);
                check(result.query.validation && result.query.result_action_factory && jobs.calls==1 &&
                    result.public_schema.fields.size()==1,"default and excluded-rule scalar paths reach validated final artifacts");
            }
            check(!util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
                "scalar completion and cardinality failure restore the caller context");
        }
        for (auto failure:{ScalarPreparationFixture::Failure::Cancel,ScalarPreparationFixture::Failure::Execution}) {
            ScalarPreparationFixture jobs(runtime,{1},failure);
            if (failure==ScalarPreparationFixture::Failure::Cancel)
                rejects<Cancelled>([&]{application.compile(query,{{"default_source",fixed}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&jobs);});
            else {
                bool failed=false;
                try { (void)application.compile(query,{{"default_source",fixed}},conf,configuration,
                    identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&jobs); }
                catch(const ClusterQueryError &error) { failed=true;check(error.sqlstate=="22012","preparation failure preserves original SQLSTATE"); }
                check(failed,"preparation execution failure reached caller");
            }
            check(jobs.calls==1 && !util::ThreadContext::is_bound(),"failed preparation must not publish or replay itself");
        }
        // A nested physical subquery must pass through the same native profile
        // and finish its preparation before the enclosing scalar action.
        auto nested=query;auto &middle=nested.native_blocks[1];middle.parent=3;
        // A real scan prevents default OptimizeOneRowRelationSubquery from
        // legally inlining this wrapper and removing the second preparation.
        middle.inputs=nested.native_blocks[0].inputs;
        middle.joins=nested.native_blocks[0].joins;middle.join_root=nested.native_blocks[0].join_root;
        NativeQueryBlock root=outer;root.subqueries={{NativeQuerySubqueryKind::Scalar,2,{}}};
        nested.native_blocks.push_back(root);nested.native_root=3;
        ScalarPreparationFixture jobs(runtime,{1,1});
        auto result=application.compile(nested,{{"default_source",fixed}},conf,configuration,
            identity(),session_identity(),[]{},scalar_storage_schema(root.output_schema),&jobs);
        check(result.query.validation && jobs.calls==2,"nested scalars use two dependency-ordered preparations");
    };
    auto defaults = std::async(std::launch::async, run_profile, false);
    run_profile(true);
    defaults.get();
}
void preparation_result_consumption_contract() {
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    NativeReadPlanningApplication application(runtime,context);
    auto conf=sql::internal::SQLConf::create_native_safe();
    const LogicalSchema schema{{1,"key",{LogicalTypeId::BigInt},true}};
    TableDefinition fixed({"scalar-preparation-must-not-open.parquet"},schema);
    auto query=test::scan_query_fixture("preparation_source",fixed);
    query.native_blocks[0].parent=2;
    NativeQueryBlock outer;outer.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    auto scalar=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Scalar,{LogicalTypeId::BigInt},true,
        0,0,{},"__lemo_native_subquery",1,{}});
    outer.projections={{"scalar",scalar}};outer.output_schema={{1,"scalar",{LogicalTypeId::BigInt},true}};
    query.native_blocks.push_back(outer);query.native_root=2;
    const auto configuration=[](e::PlanningOwnerAccess &access) {
        return NativeReadPlanningConfiguration{{},NativeFixedSplitProvider::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            })};
    };
    // Without a Job executor the unresolved scalar must remain visible.
    // The source file deliberately does not exist, so it cannot be sampled.
    try {
        (void)application.compile(query,{{"preparation_source",fixed}},conf,configuration,
            identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema));
        throw std::runtime_error("unresolved scalar returned an executable plan");
    } catch (const SubqueryPreparationRequired &pending) {
        check(pending.sqlstate == "0A000" &&
              pending.physical_plan.find("Project") != std::string::npos &&
              pending.physical_plan.find("Subquery scalar-subquery#") != std::string::npos &&
              pending.physical_plan.find("BatchScan preparation_source") != std::string::npos,
              ("pending scalar must describe both physical trees\n" + pending.physical_plan).c_str());
    }
    check(!util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
          "pending scalar leaked planning context");
    for(int count:{0,1,2}) {
        ScalarPreparationFixture jobs(runtime,{count});
        bool cardinality=false;
        try {
            auto result=application.compile(query,{{"preparation_source",fixed}},conf,configuration,
                identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&jobs);
            check(count<2 && result.query.validation,"scalar preparation must validate empty/one-row result");
        } catch(const ClusterQueryError &error) {
            check(count==2 && error.sqlstate=="21000","scalar preparation changed cardinality error");cardinality=true;
        }
        check(jobs.calls==1 && cardinality==(count==2),"scalar preparation must execute exactly one bounded Job");
        check(!util::ThreadContext::is_bound() && !NativeReadSession::active_session(),"scalar result read leaked caller context");
    }
    class Sealed final:public PlanningJobExecutor {
    public:
        size_t calls=0;
        DeliveredQueryResult run_job(CompiledQuery job) override {
            check(job.validation && job.native_job,"sealed result requires a validated native Job");
            ++calls;DeliveredQueryResult result;result.sealed_empty=true;return result;
        }
    } empty;
    auto result=application.compile(query,{{"preparation_source",fixed}},conf,configuration,
        identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&empty);
    check(result.query.validation && empty.calls==1,"sealed empty scalar must not require a result file");
    ScalarPreparationFixture cancelled(runtime,{1},ScalarPreparationFixture::Failure::Cancel);
    rejects<Cancelled>([&]{application.compile(query,{{"preparation_source",fixed}},conf,configuration,
        identity(),session_identity(),[]{},scalar_storage_schema(outer.output_schema),&cancelled);});
    check(cancelled.calls==1 && !util::ThreadContext::is_bound(),"cancelled preparation read changed cancellation identity");
}
void materialized_cte_execution_contract() {
    auto conf=sql::internal::SQLConf::create_native_safe();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto host=std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        roots.catalog=access.export_root(make_bound_native_read_catalog(access));
        roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(c::NodeFactory<Hints>::make(access)));
        roots.experimental=access.export_root(c::NodeFactory<sql::ExperimentalMethods>::make(access));
        roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
    });
    NativeReadPlanningApplication application(runtime,context,host,std::move(roots));
    auto counter=host->export_root([](e::PlanningOwnerAccess &access){return c::NodeFactory<SplitCounter>::make(access);});
    auto split_count=[&]{return host->invoke([&](e::PlanningOwnerAccess &access){return access.borrow(counter)->value;});};
    auto configuration=[&](e::PlanningOwnerAccess &access) {
        using Capture=std::tuple<e::PlanningBorrow<const SplitCounter>>;
        return NativeReadPlanningConfiguration{{},NativeFixedSplitProvider::make(access,Capture{access.borrow(counter)},
            [](e::PlanningOwnerAccess &,const Capture &capture,p::SourcePartitionDomain domain) {
                ++std::get<0>(capture)->value;return p::fixed_source_domain_partitions(domain);
            })};
    };
    LogicalSchema schema{{7,"key",{LogicalTypeId::BigInt},false},{31,"value",{LogicalTypeId::BigInt},true}};
    TableDefinition fixed({"cte-a-must-not-open.parquet","cte-b-must-not-open.parquet","cte-c-must-not-open.parquet"},schema);
    fixed.snapshot=SourceSnapshot{"cte-source",2,"hdfs://metadata-cte.json",13};
    auto query=test::scan_query_fixture("orders",fixed);
    CancellationSource cancellation;
    PlanningCheck check_cancelled=[&]{if(cancellation.token().cancelled())throw Cancelled();};
    // Materialized CTE references must seal one actual source/RDD producer,
    // independent of optional structural exchange reuse.
    auto cte_query=query;
    for(unsigned body_kind:{0U,1U,2U,3U}) {
    cte_query=query;
    if(body_kind==1) {
        auto &block=cte_query.native_blocks[0];
        const auto key=test::query_column(cte_query,1,"key");
        block.aggregation=true;block.groups={key};
        block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
        test::query_outputs(cte_query,{{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
    }
    if(body_kind==2) {
        auto left=query.native_blocks[0];left.parent=3;auto right=left;
        right.filter=comparison_expression(">",test::query_column(query,1,"key"),integer_expression(0));
        NativeQueryBlock united;united.kind=NativeQueryKind::UnionAll;united.left=1;united.right=2;
        united.output_schema=left.output_schema;united.parent=4;
        NativeQueryBlock aggregate;aggregate.inputs={{0,3,"u",united.output_schema}};
        aggregate.joins={{1,0,0,NativeJoinKind::Inner,{}}};aggregate.join_root=1;
        const auto key=bind_column(1,"u",united.output_schema,"key");
        aggregate.aggregation=true;aggregate.groups={key};
        aggregate.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
        aggregate.projections={{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}};
        aggregate.output_schema={{1,"key",{LogicalTypeId::BigInt},false},{2,"rows",{LogicalTypeId::BigInt},false}};
        cte_query.native_blocks={left,right,united,aggregate};cte_query.native_root=4;
    }
    const auto definition_id=cte_query.native_root;
    auto cte_body=cte_query.native_blocks.at(definition_id-1);cte_body.materialized=true;cte_body.parent=definition_id+1;
    NativeQueryBlock cte_root;
    cte_root.inputs={{0,definition_id,"a",cte_body.output_schema},{0,definition_id,"b",cte_body.output_schema}};
    cte_root.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,{}}};
    cte_root.join_root=3;
    const auto left_key=bind_column(1,"a",cte_body.output_schema,"key");
    const auto right_key=bind_column(2,"b",cte_body.output_schema,"key");
    cte_root.joins[2].condition=comparison_expression("=",left_key,right_key);
    cte_root.projections={{"a",left_key},{"b",right_key}};
    cte_root.output_schema={{1,"a",{LogicalTypeId::BigInt},false},{2,"b",{LogicalTypeId::BigInt},false}};
    cte_query.native_blocks.at(definition_id-1)=cte_body;cte_query.native_blocks.push_back(cte_root);cte_query.native_root=definition_id+1;
    if(body_kind==3) {
        cte_body.parent=4;
        NativeQueryBlock branch;branch.parent=4;branch.inputs={{0,1,"u",cte_body.output_schema}};
        branch.joins={{1,0,0,NativeJoinKind::Inner,{}}};branch.join_root=1;
        for(const auto &field:cte_body.output_schema)
            branch.projections.push_back({field.name,bind_column(1,"u",cte_body.output_schema,field.name)});
        branch.output_schema=cte_body.output_schema;
        auto second=branch;
        second.filter=comparison_expression(">",bind_column(1,"u",cte_body.output_schema,"key"),integer_expression(0));
        NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=2;combined.right=3;
        combined.output_schema=branch.output_schema;
        cte_query.native_blocks={cte_body,branch,second,combined};cte_query.native_root=4;
    }
    for(bool optional_reuse:{false,true}) {
        const auto before=split_count();
        auto cte_configuration=[&](e::PlanningOwnerAccess &access) {
            auto configured=configuration(access);configured.session.preparations.exchange_reuse=optional_reuse;return configured;
        };
        std::cerr<<"CTE body="<<body_kind<<" optional_reuse="<<optional_reuse<<'\n';
        const auto planned=application.compile(cte_query,{{"orders",fixed}},conf,cte_configuration,
            identity(),session_identity(),check_cancelled,scalar_storage_schema(cte_query.native_blocks.at(cte_query.native_root-1).output_schema));
        check(planned.query.validation && planned.query.stages.size()>=2 && split_count()>before && split_count()<=before+(body_kind==2?2:1),
            "materialized CTE lowers to one actual source producer plus shared Gather with optional reuse on or off");
    }
    if(body_kind==0) {
        // A Range action wraps a Cartesian input without changing its Gather
        // transport. Stop after the real validated action reaches the executor.
        class RangeAdmission final : public PlanningJobExecutor {
        public:
            size_t calls=0;
            DeliveredQueryResult run_job(CompiledQuery job) override {
                check(job.validation && job.native_job,"CTE Range sampling requires a validated native Job");
                auto invalid=copy_plan_header(job);invalid.stages=job.stages;
                bool changed=false;
                for(auto &stage:invalid.stages)if(stage.id==invalid.result_stage)
                    for(auto &task:stage.tasks)for(auto &port:task.input_ports)
                        if(port.kind==PartitionReadKind::PartitionPairs) {
                            port.kind=PartitionReadKind::Gather;changed=true;
                        }
                check(changed,"CTE Range fixture must retain Cartesian pair inputs");
                rejects<std::invalid_argument>([&]{validate_plan(invalid);});
                // Spark RangePartitioner re-samples only skewed original
                // partitions. Preserve their complete pair inputs while the
                // action IDs are compacted by PartitionPruningRDD.
                auto selected=copy_plan_header(job);selected.stages=job.stages;
                auto &action=*std::find_if(selected.stages.begin(),selected.stages.end(),
                    [&](const auto &stage){return stage.id==selected.result_stage;});
                check(action.tasks.size()>2,"CTE Range needs a nontrivial Cartesian partition domain");
                const auto first=action.tasks.front(),last=action.tasks.back();
                action.tasks={first,last};action.tasks[1].id=1;
                // Initial sketch must still prove the complete child domain.
                rejects<std::invalid_argument>([&]{validate_plan(selected);});
                const auto original_sample = checked_stage_computation(action, 0);
                auto program=decode_native_range_sample(*action.native_fragment);
                program.sample.resample=true;program.sample.sample_size=0;program.sample.fraction=0.5;
                action.native_fragment=make_native_range_sample(program.input,program.sample,true);
                for(auto &variant:action.native_variants) {
                    const auto input=decode_native_range_sample(variant).input;
                    variant=make_native_range_sample(input,program.sample,true);
                }
                // A stale sketch must not override the new resampling envelope.
                action.checked_computations = {original_sample};
                validate_plan(selected);
                action.checked_computations.clear();
                validate_plan(selected);
                auto duplicate=copy_plan_header(selected);duplicate.stages=selected.stages;
                auto &bad=*std::find_if(duplicate.stages.begin(),duplicate.stages.end(),
                    [&](const auto &stage){return stage.id==duplicate.result_stage;});
                bad.tasks[1].inputs=bad.tasks[0].inputs;
                bad.tasks[1].input_ports=bad.tasks[0].input_ports;
                rejects<std::invalid_argument>([&]{validate_plan(duplicate);});
                // The concrete representation obeys the same selected-domain
                // contract; only the transport description differs.
                for(auto &task:action.tasks)for(auto &input:task.inputs)input.shuffle.reset();
                validate_plan(selected);
                auto repeated=copy_plan_header(selected);repeated.stages=selected.stages;
                auto &repeat=*std::find_if(repeated.stages.begin(),repeated.stages.end(),
                    [&](const auto &stage){return stage.id==repeated.result_stage;});
                repeat.tasks[1].inputs=repeat.tasks[0].inputs;
                repeat.tasks[1].input_ports=repeat.tasks[0].input_ports;
                rejects<std::invalid_argument>([&]{validate_plan(repeated);});
                ++calls;
                throw Cancelled();
            }
        };
        auto ordered=cte_query;
        auto &root=ordered.native_blocks.back();
        BoundExpression truth{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false};truth.integer=1;
        const auto cross=std::make_shared<const BoundExpression>(std::move(truth));
        root.joins.back().condition=cross;
        root.inputs.push_back({1,0,"c",schema});
        root.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
        root.joins.push_back({0,3,4,NativeJoinKind::Inner,cross});root.join_root=5;
        const auto key=bind_column(3,"c",schema,"key");
        root.projections.push_back({"c",key});root.output_schema.push_back({3,"c",key->type,key->nullable});
        root.order={{key,false,true},{left_key,false,true}};
        RangeAdmission jobs;
        rejects<Cancelled>([&] { application.compile(ordered,{{"orders",fixed}},conf,configuration,
            identity(),session_identity(),check_cancelled,scalar_storage_schema(root.output_schema),&jobs); });
        check(jobs.calls==1,"shared CTE Cartesian Range sampling reaches the existing Job executor");
    }
    if(body_kind==3) {
        auto unmaterialized=cte_query;unmaterialized.native_blocks.front().materialized=false;
        const auto before=split_count();
        auto independent=[&](e::PlanningOwnerAccess &access) {
            auto configured=configuration(access);configured.session.preparations.exchange_reuse=false;return configured;
        };
        const auto planned=application.compile(unmaterialized,{{"orders",fixed}},conf,independent,
            identity(),session_identity(),check_cancelled,scalar_storage_schema(unmaterialized.native_blocks.back().output_schema));
        check(planned.query.validation && split_count()==before+2,
            "unmaterialized Union occurrences remain independent when optional reuse is off");
    }
    }
    cancellation.cancel();
    const auto before=split_count();
    rejects<Cancelled>([&] { application.compile(cte_query, {{"orders",fixed}}, conf, configuration,
        identity(), session_identity(), check_cancelled); });
    check(split_count()==before && !util::ThreadContext::is_bound(),
        "cancelled CTE request preserves cancellation identity and allocates no source/shuffle producer");
}
// Exercise the actual recipe binder after the outer read key has matched.
// The key is deliberately bypassed here so it cannot hide a missing second
// check on the new query's frozen environment.
void division_result_recipe_contract() {
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(native_read_stack_call_site_capture());
    auto services = NativePlanningServicesAttachment::create_runtime(runtime, context);
    NativeReadPlanningApplication application(runtime, context);
    TableDefinition input({"division-must-not-open.parquet"}, {{1, "n", {LogicalTypeId::Double}, true},
        {2, "d", {LogicalTypeId::Double}, true}});
    input.snapshot = SourceSnapshot{"division", 1, "hdfs://division.json", 1};
    auto query = test::scan_query_fixture("operands", input);
    query.dialect = NativeQueryDialect::Spark401V1;
    query.spark_ansi = false;
    test::query_outputs(query, {{"ratio", arithmetic_expression(ExpressionKind::Divide,
        test::query_column(query, 1, "n"), test::query_column(query, 1, "d"))}});
    auto conf = sql::internal::SQLConf::create_native_safe();
    auto compiled = application.compile(query, {{"operands", input}}, conf,
        [](e::PlanningOwnerAccess &) { return NativeReadPlanningConfiguration{}; },
        identity(), session_identity(), [] {}, scalar_storage_schema(query.native_blocks.front().output_schema));
    const auto recipe = capture_result_recipe(compiled, conf);
    check(recipe && compiled.query.udf_bindings.find("logical=DIVIDE physical=main./ kernel=GuardedFloatingNull") !=
        std::string::npos, "non-ANSI column division must produce a reusable result and binding summary");

    e::PlanningHeapHost owner;
    const auto restore = [&](NativeQueryDialect dialect, std::optional<bool> ansi, bool hit) {
        auto new_conf = sql::internal::SQLConf::create_native_safe();
        auto request = PlanningRequestContext::capture(context, new_conf);
        owner.invoke([&](e::PlanningOwnerAccess &access) {
            auto scope = request.activate_captured();
            auto next = query;
            next.dialect = dialect;
            next.spark_ansi = ansi;
            auto raw = std::make_unique<duckdb::Connection>(runtime->database());
            configure_native_query_dialect(*raw, next);
            auto connection = NativeReadConnectionAttachment::create(std::move(raw));
            auto session = NativeReadSession::create(access, connection, make_bound_native_read_catalog(access),
                c::NodeFactory<Hints>::make(access), NativeReadSQLConfAttachment::acquire(new_conf),
                c::NodeFactory<sql::ExperimentalMethods>::make(access),
                c::NodeFactory<NativeSparkPlanRDDBackend>::make(access, services.with_environment(*connection.get())),
                make_native_read_log_diagnostics(access), NativeReadCachePolicy::DisabledRegistration, {});
            auto restored = bind_result_recipe(*recipe, access, session, context, request);
            check(bool(restored) == hit, "result reuse did not enforce the new session's SQL environment");
            if (!restored) return;
            check(restored->query.udf_bindings == compiled.query.udf_bindings &&
                restored->query.native_job != compiled.query.native_job && restored->query.result_action_factory,
                "recipe hit must retain the original UDF and issue a fresh job and Result action");
            const auto &fragment = restored->query.stages.at(0).native_fragment;
            check(fragment && fragment->payload == compiled.query.stages.at(0).native_fragment->payload,
                "recipe hit changed the compiled Task payload");
        });
    };
    restore(NativeQueryDialect::Spark401V1, false, true);
    restore(NativeQueryDialect::Spark401RtrimV1, false, false);
    restore(NativeQueryDialect::Spark401V1, true, false);
    restore(NativeQueryDialect::Spark401V1, std::nullopt, false);
    restore(NativeQueryDialect::Postgres174V1, std::nullopt, false);
    restore(NativeQueryDialect::Unspecified, std::nullopt, false);
    restore(NativeQueryDialect::Spark401V1, false, true);
}
void mapped_required_read_contract() {
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(native_read_stack_call_site_capture());
    NativeReadPlanningApplication application(runtime, context);
    auto conf = sql::internal::SQLConf::create_native_safe();
    const LogicalSchema schema{{7, "key", {LogicalTypeId::BigInt}, false}};
    TableDefinition mapped({"mapped-source-must-not-open.parquet"}, schema);
    mapped.snapshot = SourceSnapshot{"mapped-source", 2, "hdfs://metadata-2.json", 13};
    auto mapped_query = test::scan_query_fixture("orders", mapped);
    check(application.is_fragment_candidate(mapped_query, {{"orders", mapped}}, 4, {}, {}),
        "unmapped required field has a non-null proof");
    const auto configuration = [](e::PlanningOwnerAccess &) { return NativeReadPlanningConfiguration{}; };
    const auto ordinary_plan = application.compile(mapped_query, {{"orders", mapped}}, conf, configuration,
        identity(), session_identity(), [] {}, scalar_storage_schema(schema));
    check(!ordinary_plan.public_schema.fields.front().nullable,
        "an actual non-null source proof must retain its result nullability");
    // Standalone standard compilation cannot inherit the previous call's
    // admission just because the query object and source are unchanged.
    mapped_query.native_analysis_only = true;
    rejects<ClusterQueryError>([&] {
        application.compile(mapped_query, {{"orders", mapped}}, conf, configuration,
            identity(), session_identity(), [] {}, scalar_storage_schema(schema));
    });
    mapped_query.native_analysis_only = false;
    mapped.parquet_read_schema = scalar_storage_schema(schema);
    check(mapped_query.relational->relations.front().definition.parquet_read_schema.empty(),
        "frontend descriptor should not carry the physical Parquet mapping");
    const auto required_key = test::query_column(mapped_query, 1, "key");
    mapped_query.native_blocks.front().filter = std::make_shared<BoundExpression>(BoundExpression{
        ExpressionKind::IsNull, {LogicalTypeId::Boolean}, false, 0, 0, {}, {}, 0, {required_key}});
    FragmentReadProof proof;
    check(!try_compile_fragment_read(mapped_query, {{"orders", mapped}}, *runtime, 4, proof,
        [](physical::SourcePartitionDomain) -> std::vector<physical::PhysicalSourcePartition> {
            throw std::logic_error("mapped projection requested splits without a non-null proof");
        }) && !proof.validation && proof.eliminated_scans.empty(), "mapped required field must retain standard nullable planning");
    const auto mapped_plan = application.compile(mapped_query, {{"orders", mapped}}, conf, configuration,
        identity(), session_identity(), [] {}, scalar_storage_schema(schema));
    bool has_mapped_input = false;
    for (const auto &stage : mapped_plan.query.stages)
        for (const auto &task : stage.tasks)
            for (const auto &input : task.inputs)
                has_mapped_input |= input.parquet_read_schema == mapped.parquet_read_schema;
    check(mapped_plan.public_schema.fields.front().nullable && has_mapped_input,
        "planning must preserve the IS NULL scan and its required field mapping");
    check(mapped_query.relational->relations.front().definition.parquet_read_schema.empty(),
        "the selected physical mapping must not be written back into the submitted query");

    // Reuse one descriptor in two independent branches. Each occurrence
    // needs its own attributes, but both must see this compilation's pin.
    auto repeated = test::scan_query_fixture("orders", mapped);
    auto branch = repeated.native_blocks.front();
    repeated.native_blocks.push_back(branch);
    NativeQueryBlock root;
    root.kind = NativeQueryKind::UnionAll;
    root.left = 1;
    root.right = 2;
    root.output_schema = branch.output_schema;
    repeated.native_blocks.push_back(root);
    repeated.native_root = 3;
    e::PlanningHeapHost owner;
    const auto repeat = [&](const TableDefinition &source) {
        // The union output alone cannot detect a missing mapping on one side.
        auto request = PlanningRequestContext::capture(context, sql::internal::SQLConf::create_native_safe());
        owner.invoke([&](e::PlanningOwnerAccess &access) {
            auto scope = request.activate_captured();
            auto raw = std::make_unique<duckdb::Connection>(runtime->database());
            configure_native_query_dialect(*raw, repeated);
            auto connection = NativeReadConnectionAttachment::create(std::move(raw));
            auto split = NativeFixedSplitProvider::make(access, std::tuple<>{},
                +[](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                    return p::fixed_source_domain_partitions(domain);
                });
            NativeFixedCatalogValue catalog(TableCatalog{{"orders", source}});
            auto plan = catalog.build_query(connection, native_query_detail::CheckedRead(repeated),
                std::move(split), false, {});
            const auto scan_column = [&](c::LogicalPlan::Ptr node) {
                while (node->children().size() == 1) node = node->children().front();
                const auto scan = access.cast<const c::DataSourceRelation>(node);
                check(bool(scan), "UNION ALL branch must read a fixed source");
                const auto table = access.cast<const NativeQueryTable>(scan->table());
                check(table && table->relation().definition.parquet_read_schema == source.parquet_read_schema,
                    "each branch must use the current mapping");
                return scan->output().at(0);
            };
            while (plan->children().size() == 1) plan = plan->children().front();
            const auto branches = plan->children();
            check(branches.size() == 2, "expected both UNION ALL inputs");
            const auto left = scan_column(branches[0]);
            const auto right = scan_column(branches[1]);
            check(left->expr_id() != right->expr_id(), "repeated scans must have independent attributes");
        });
        const auto result = application.compile(repeated, {{"orders", source}},
            sql::internal::SQLConf::create_native_safe(), configuration,
            identity(), session_identity(), [] {}, scalar_storage_schema(schema));
        check(result.public_schema.fields.front().nullable == !source.parquet_read_schema.empty(),
            "UNION ALL must derive nullability from the current fixed mapping");
        check(repeated.relational->relations.front().definition.parquet_read_schema.empty(),
            "a physical mapping must not leak into the next planning attempt");
    };
    repeat(mapped);
    auto strict = mapped;
    strict.parquet_read_schema.clear();
    repeat(strict);

    // The same one-column projection must stop qualifying when the actual
    // mapped read schema is duplicated across enough input files.
    TableDefinition wide = mapped;
    for (uint32_t id = 8; id < 39; ++id)
        wide.schema.push_back({id, "col_" + std::to_string(id), {LogicalTypeId::BigInt}, true});
    wide.parquet_read_schema = scalar_storage_schema(wide.schema);
    auto projection = test::scan_query_fixture("orders", wide);
    auto &block = projection.native_blocks.front();
    block.projections.resize(1);
    block.output_schema.resize(1);
    const auto eligible = [&] {
        auto request_conf = sql::internal::SQLConf::create_native_safe();
        auto result = application.compile(projection, {{"orders", wide}}, request_conf, configuration,
            identity(), session_identity(), [] {}, scalar_storage_schema(block.output_schema));
        size_t files = 0;
        for (const auto &task : result.query.stages.at(0).tasks)
            for (const auto &input : task.inputs) {
                check(input.parquet_read_schema == wide.parquet_read_schema, "full physical mapping required per input");
                ++files;
            }
        check(files == wide.files.size() && result.query.stages.size() == 1, "all mapped inputs in one stage");
        const auto recipe = capture_result_recipe(result, request_conf);
        if (recipe) {
            duckdb::Connection original(runtime->database());
            freeze_native_binding_environment(original);
            const auto initial = capture_native_binding_environment(original);
            check(result_recipe_matches_environment(*recipe, initial), "same environment should retain result eligibility");
            duckdb::Connection settings(runtime->database());
            check(!settings.Query("SET GLOBAL error_on_division_by_zero=false")->HasError(), "change global error policy");
            duckdb::Connection changed(runtime->database());
            freeze_native_binding_environment(changed);
            check(!result_recipe_matches_environment(*recipe, capture_native_binding_environment(changed)),
                "same query must miss the cached Result after a semantic default changes");
            check(result_recipe_matches_environment(*recipe, capture_native_binding_environment(original)),
                "global changes must not invalidate a query already frozen");
            check(!settings.Query("RESET GLOBAL error_on_division_by_zero")->HasError(), "reset global error policy");
        }
        return bool(recipe);
    };
    check(eligible(), "small mapped input should qualify for result reuse");
    for (int i = 1; i < 96; ++i)
        wide.files.emplace_back("mapped-source-" + std::to_string(i) + ".parquet");
    check(!eligible(), "expanded per-file schema must exceed result reuse budget");
    auto incompatible = schema;
    incompatible.front().type = {LogicalTypeId::Integer};
    rejects<ClusterQueryError>([&] {
        application.compile(mapped_query, {{"orders", mapped}}, conf, configuration,
            identity(), session_identity(), [] {}, scalar_storage_schema(incompatible));
    });
}
void contracts() {
    auto conf = sql::internal::SQLConf::create_native_safe();
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(&fixture_call_site,
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    auto host = std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        roots.catalog = access.export_root(make_bound_native_read_catalog(access));
        roots.hints = access.export_root(access.cast<const c::HintErrorHandler>(c::NodeFactory<Hints>::make(access)));
        roots.experimental = access.export_root(c::NodeFactory<sql::ExperimentalMethods>::make(access));
        roots.diagnostics = access.export_root(make_native_read_log_diagnostics(access));
        auto catalog = access.borrow(roots.catalog);
        rejects<c::UnsupportedMetadataOperation>([&] { catalog->current_namespace(); });
        rejects<c::UnsupportedMetadataOperation>([&] { catalog->v1_session_catalog()->get_current_database(); });
        rejects<c::UnsupportedMetadataOperation>([&] {
            catalog->v1_session_catalog()->resolve_builtin_or_temp_function("abs", {});
        });
        rejects<c::UnsupportedAnalysisPath>([&] {
            catalog->v1_session_catalog()->lookup_builtin_or_temp_function("abs");
        });
    });
    auto foreign_host = std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots foreign_roots{host->retain_root(roots.catalog), host->retain_root(roots.hints),
        host->retain_root(roots.experimental), host->retain_root(roots.diagnostics)};
    rejects<std::logic_error>([&] {
        NativeReadPlanningApplication foreign(runtime, context, foreign_host, std::move(foreign_roots));
    });
    foreign_host->close();
    host->collect();
    rejects<std::logic_error>([&] { host->close(); });
    NativeReadPlanningApplication application(runtime, context, host, std::move(roots));
    const auto site = native_read_stack_call_site_capture()();
    check(!site.short_form.empty() && !site.long_form.empty(), "actual native stack is captured without a fabricated label");
    LogicalSchema schema{{7,"key",{LogicalTypeId::BigInt},false}, {31,"value",{LogicalTypeId::BigInt},true}};
    TableDefinition fixed({"entry-must-not-read.parquet"}, schema);
    fixed.snapshot = SourceSnapshot{"entry-source",2,"hdfs://metadata-2.json",13};
    auto query = test::scan_query_fixture("orders", fixed);
    query.native_blocks[0].filter = comparison_expression(">", test::query_column(query,1,"key"), integer_expression(2));
    check(application.has_shared_planning_owner() &&
        !application.fragment_policy_allows(4, {}, {}) &&
        !application.is_fragment_candidate(query, {{"orders", fixed}}, 4, {}, {}),
        "shared application must retain its planning owner for pinned projections");
    std::thread::id owner_thread;
    host->invoke([&](e::PlanningOwnerAccess &) { owner_thread = std::this_thread::get_id(); });
    std::vector<int> checks;
    auto counter = host->export_root([](e::PlanningOwnerAccess &access) { return c::NodeFactory<SplitCounter>::make(access); });
    auto split_count = [&] { return host->invoke([&](e::PlanningOwnerAccess &access) { return access.borrow(counter)->value; }); };
    CancellationSource cancellation;
    const auto token = cancellation.token();
    PlanningCheck check_cancelled = [&] {
        if (token.cancelled()) throw Cancelled();
        if (std::this_thread::get_id() == owner_thread)
            checks.push_back(e::CurrentAccess::get().borrow(counter)->value);
    };
    int configurations = 0;
    auto configuration = [&](e::PlanningOwnerAccess &access) {
        ++configurations;
        using Capture = std::tuple<e::PlanningBorrow<const SplitCounter>>;
        return NativeReadPlanningConfiguration{{}, NativeFixedSplitProvider::make(access, Capture{access.borrow(counter)},
            [](e::PlanningOwnerAccess &, const Capture &capture, p::SourcePartitionDomain domain) {
                ++std::get<0>(capture)->value;
                return p::fixed_source_domain_partitions(domain);
            })};
    };
    check(!util::ThreadContext::is_bound(), "foreign request starts unbound");
    auto result = application.compile(query, {{"orders",fixed}}, conf, configuration,
        identity(), session_identity(), check_cancelled, scalar_storage_schema(query.native_blocks[0].output_schema));
    check(bool(result.query.result_action_factory), "actual NativeRead production compile attaches Result action ownership");
    auto copied_query = result.query;
    auto definition = std::move(copied_query).bind_execution("default-read-factory");
    check(definition.result_action_factory == result.query.result_action_factory && !copied_query.result_action_factory &&
        !definition.adaptive_controller, "binding transfers the factory without inventing a controller on master");
    auto snapshot = make_plan_snapshot_from_validation(result.query, "controller-source", result.query.validation);
    std::shared_ptr<const NativeAQEControllerContext> controller;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        controller = NativeAQEControllerContext::create(access, result.query.validation);
        check(controller->next_id(access) == 0 && controller->ids(access, *snapshot)->next_id() == 1 &&
            controller->next_id(access) == 2, "Result and observer roles consume the exact same controller sequence");
    });
    auto wrong_owner = std::make_shared<e::PlanningHeapHost>();
    rejects<std::logic_error>([&] {
        wrong_owner->invoke([&](e::PlanningOwnerAccess &access) { (void)controller->ids(access, *snapshot); });
    });
    wrong_owner->close();
    check(configurations == 1, "owner configuration executes exactly once per actual compile");
    check(!util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
        "new request restores its foreign thread binding and Session state");
    check(result.query.validation && !result.query.lifecycle && result.public_schema.fields.size() == 2 &&
        result.output_expr_ids.size() == 2 && !result.query.stages.empty(),
        "entry returns complete EP/public metadata without inventing a read-pin lifecycle");
    check(!checks.empty() && checks.front() == 0 && checks.back() == 1 &&
        std::is_sorted(checks.begin(), checks.end()) && split_count() == 1,
        "fixed source is split exactly once by actual toRDD consumption");
    auto outside = sql::internal::SQLConf::create_native_safe();
    {
        auto root = util::ThreadContext::bind_root();
        util::DynamicVariable<int> marker(0); marker.set_value(19);
        sql::internal::SQLConf::ExistingScope previous(outside);
        context->set_local_property("entry-parent", "kept");
        auto again = application.compile(query, {{"orders",fixed}}, conf, configuration,
            identity(), session_identity(), check_cancelled, scalar_storage_schema(query.native_blocks[0].output_schema));
        check(again.query.validation && marker.value() == 19 && util::ThreadContext::is_bound() &&
            sql::internal::SQLConf::get() == outside && context->get_local_property("entry-parent") == "kept",
            "existing application/request Context is neither rebound nor cleared by compilation");
    }
    std::exception_ptr foreign_failure;
    std::thread foreign([&] {
        try {
            check(!util::ThreadContext::is_bound(), "actual foreign std::thread starts unbound");
            auto planned = application.compile(query, {{"orders",fixed}}, conf, configuration,
                identity(), session_identity(), check_cancelled, scalar_storage_schema(query.native_blocks[0].output_schema));
            check(planned.query.validation && !util::ThreadContext::is_bound() && !NativeReadSession::active_session(),
                "actual foreign request gets scoped bootstrap and restores unbound state");
        } catch (...) { foreign_failure = std::current_exception(); }
    });
    foreign.join();
    if (foreign_failure) std::rethrow_exception(foreign_failure);
    // Exercise explicit same-Host composition with overlapping caller lifetimes.
    // Spark SQLExecution's captured local properties remain isolated even when
    // one request fails and the same owner subsequently compiles another query.
    util::DynamicVariable<int> request_marker(0);
    std::mutex owner_observation_lock;
    std::optional<std::thread::id> observed_owner;
    std::promise<void> caller_ready[2];
    auto first_ready = caller_ready[0].get_future();
    auto second_ready = caller_ready[1].get_future();
    std::promise<void> release_callers;
    const auto start_callers = release_callers.get_future().share();
    auto caller = [&](int ordinal) {
        auto caller_root = util::ThreadContext::bind_root();
        const auto caller_thread = std::this_thread::get_id();
        const auto label = std::string("concurrent-caller-") + std::to_string(ordinal);
        auto caller_conf = sql::internal::SQLConf::create_native_safe();
        auto request_conf = sql::internal::SQLConf::create_native_safe();
        // Full default optimizer; caller SQLConf remains query-owned.
        request_conf->set_conf_string("spark.sql.optimizer.maxIterations", std::to_string(100 + ordinal));
        sql::internal::SQLConf::ExistingScope caller_configuration(caller_conf);
        request_marker.set_value(50 + ordinal);
        context->set_local_property("request-label", label);
        context->set_call_site(util::CallSite{label, label + " stack"});
        const auto caller_properties = context->get_local_properties();
        caller_ready[ordinal].set_value();
        start_callers.wait();
        auto compile_request = [&](const NativeQuery &input, bool inject_failure, bool missing_source = false) {
            int observed_checks = 0, observed_request_checks = 0, observed_execution_checks = 0;
            sql::internal::SQLConf::Ptr execution_conf;
            PlanningCheck observe = [&] {
                if (std::this_thread::get_id() == caller_thread) return;
                ++observed_checks;
                check(util::ThreadContext::is_bound(), "owner binds actual caller snapshot");
                check(std::this_thread::get_id() != caller_thread,
                    "real application compiles on its dedicated owner rather than caller");
                {
                    std::lock_guard<std::mutex> guard(owner_observation_lock);
                    if (!observed_owner) observed_owner = std::this_thread::get_id();
                    check(*observed_owner == std::this_thread::get_id(), "explicit same-Host callers retain their supplied owner");
                }
                const auto active_conf = sql::internal::SQLConf::get();
                check(active_conf->get_all_confs() == request_conf->get_all_confs() &&
                    active_conf->optimizer_max_iterations() == 100 + ordinal,
                    "owner and execution snapshot retain every request SQLConf value");
                if (active_conf == request_conf) ++observed_request_checks;
                else {
                    // EP lowering activates the actual SQLExecutionRDD's captured
                    // executor conf, a distinct object with the same frozen values.
                    if (!execution_conf) execution_conf = active_conf;
                    check(active_conf == execution_conf, "one SQLExecutionRDD retains its exact executor snapshot");
                    ++observed_execution_checks;
                }
                check(request_marker.value() == 50 + ordinal && context->get_local_property("request-label") == label,
                    "actual application does not mix concurrent caller dynamic variables or properties");
                check(context->get_call_site() == util::CallSite{label, label + " stack"},
                    "actual application uses caller callsite overrides on owner");
                context->set_local_property("owner-only", label);
                if (inject_failure) throw ClusterQueryError("42501", "request callback denied");
            };
            auto planned = application.compile(input, missing_source ? TableCatalog{} : TableCatalog{{"orders", fixed}}, request_conf, [&](e::PlanningOwnerAccess &access) {
                    check(sql::internal::SQLConf::get() == request_conf,
                        "application configuration uses the exact captured request SQLConf");
                    return NativeReadPlanningConfiguration{{}, NativeFixedSplitProvider::make(access, std::tuple<>{},
                        [](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                            return p::fixed_source_domain_partitions(domain);
                        })}; },
                identity(), session_identity(), observe, scalar_storage_schema(input.native_blocks[0].output_schema));
            check(planned.query.validation && !planned.query.stages.empty() && observed_checks >= 5 &&
                observed_request_checks > 0 && observed_execution_checks > 0,
                "real compilation observes both request identity and captured RDD configuration");
        };
        auto check_caller_restored = [&] {
            check(util::ThreadContext::is_bound() && request_marker.value() == 50 + ordinal &&
                sql::internal::SQLConf::get() == caller_conf && context->get_local_properties() == caller_properties &&
                context->get_local_property("request-label") == label && !context->get_local_property("owner-only") &&
                !NativeReadSession::active_session(),
                "success and failure preserve caller configuration, original properties and Session state");
        };
        compile_request(query, false);
        check_caller_restored();
        if (ordinal == 0) {
            unsupported([&] { compile_request(query, false, true); });
        } else {
            bool preserved = false;
            try { compile_request(query, true); }
            catch (const ClusterQueryError &error) {
                check(error.sqlstate == "42501" && std::string(error.what()) == "request callback denied",
                    "owner future preserves actual ClusterQueryError SQLSTATE and message");
                preserved = true;
            }
            check(preserved, "injected owner failure must reach the caller");
        }
        check_caller_restored();
        compile_request(query, false);
        check_caller_restored();
    };
    auto run_caller = [&](int ordinal) {
        try { caller(ordinal); }
        catch (...) {
            // Bootstrap failure must also release the readiness wait. A promise
            // already fulfilled at the barrier simply rejects this second set.
            try { caller_ready[ordinal].set_exception(std::current_exception()); }
            catch (const std::future_error &) {}
            throw;
        }
    };
    auto first_caller = std::async(std::launch::async, [&] { run_caller(0); });
    auto second_caller = std::async(std::launch::async, [&] { run_caller(1); });
    std::exception_ptr concurrent_failure;
    for (auto *ready : {&first_ready, &second_ready}) {
        try { ready->get(); }
        catch (...) { if (!concurrent_failure) concurrent_failure = std::current_exception(); }
    }
    release_callers.set_value();
    // Join both callers before rethrowing so no failed caller leaves work alive.
    for (auto *completed : {&first_caller, &second_caller}) {
        try { completed->get(); }
        catch (...) { if (!concurrent_failure) concurrent_failure = std::current_exception(); }
    }
    if (concurrent_failure) std::rethrow_exception(concurrent_failure);
    check(observed_owner && !util::ThreadContext::is_bound(),
        "multiple actual callers finish without leaking a main-thread binding");
    // Complete application path, including source grouping extraction,
    // requirements, native Partial/Shuffle/Final and EP validation.
    for (bool filtered : {false,true}) {
        auto grouped=query;auto &block=grouped.native_blocks[0];
        const auto value=test::query_column(grouped,1,"value");
        auto key=std::make_shared<BoundExpression>(BoundExpression{
            ExpressionKind::IsNull,{LogicalTypeId::Boolean},false,0,0,{},{},0,{value}});
        block.aggregation=true;block.groups={key};
        block.aggregates={{"count_star",{LogicalTypeId::BigInt},{},false,filtered?block.filter:Expression{}}};
        const auto count=test::aggregate_reference({LogicalTypeId::BigInt},1,false);
        block.having=comparison_expression(">",count,integer_expression(0));
        test::query_outputs(grouped,{{"null_key",std::make_shared<BoundExpression>(*key)},{"rows",count}});
        auto grouped_result=application.compile(grouped,{{"orders",fixed}},conf,configuration,
            identity(),session_identity(),check_cancelled,scalar_storage_schema(block.output_schema));
        check(grouped_result.query.validation && grouped_result.query.stages.size()>=2 &&
            grouped_result.public_schema.fields.size()==2 && grouped_result.query.result_action_factory,
            "computed nullable-input grouping, FILTER and HAVING reach validated native aggregate stages");
    }
    for (unsigned distinct_mode : {0U,1U,2U}) {
        auto grouped=query;auto &block=grouped.native_blocks[0];
        const auto key=test::query_column(grouped,1,"key"),value=test::query_column(grouped,1,"value");
        auto null_key=std::make_shared<BoundExpression>(BoundExpression{
            ExpressionKind::IsNull,{LogicalTypeId::Boolean},false,0,0,{},{},0,{value}});
        block.aggregation=true;block.groups={null_key};
        block.aggregates.clear();
        std::vector<BoundProjection> outputs{{"null_key",null_key}};
        const std::vector<std::pair<std::string,LogicalType>> functions{{"count",{LogicalTypeId::BigInt}},
            {"sum",{LogicalTypeId::Decimal,38,0}},{"avg",{LogicalTypeId::Double}},
            {"min",{LogicalTypeId::BigInt}},{"max",{LogicalTypeId::BigInt}}};
        for (size_t i=0;i<functions.size();++i) {
            const auto &function=functions[i];
            const auto argument=distinct_mode==2 && i%2?key:value;
            block.aggregates.push_back({function.first,function.second,{argument},distinct_mode!=0,block.filter});
            outputs.push_back({function.first,test::aggregate_reference(function.second,uint32_t(i+1),i!=0)});
        }
        test::query_outputs(grouped,outputs);
        auto planned=application.compile(grouped,{{"orders",fixed}},conf,configuration,
            identity(),session_identity(),check_cancelled,scalar_storage_schema(block.output_schema));
        check(planned.query.validation && planned.query.stages.size()>=2 && planned.public_schema.fields.size()==6,
            "common aggregates and shared/multiple DISTINCT FILTER domains retain native states and public result types");
    }
    for (bool aggregate : {false,true}) {
        auto input=query;auto &block=input.native_blocks[0];
        const auto key=test::query_column(input,1,"key"),value=test::query_column(input,1,"value");
        const auto computed=arithmetic_expression(ExpressionKind::Multiply,
            arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)),value);
        block.filter=comparison_expression(">",computed,integer_expression(0));
        if (aggregate) {
            auto group=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Coalesce,{LogicalTypeId::BigInt},false,
                0,0,{},{},0,{value,integer_expression(0)}});
            block.aggregation=true;block.groups={group};
            block.aggregates={{"count",{LogicalTypeId::BigInt},{computed},false,{}}};
            const auto rows=test::aggregate_reference({LogicalTypeId::BigInt},1,false);
            block.having=comparison_expression(">",rows,integer_expression(0));
            test::query_outputs(input,{{"key",group},{"rows",rows}});
        } else {
            auto condition=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::IsNull,{LogicalTypeId::Boolean},false,
                0,0,{},{},0,{value}});
            auto branch=std::make_shared<BoundExpression>(BoundExpression{ExpressionKind::Case,{LogicalTypeId::BigInt},true,
                0,0,{},{},0,{condition,integer_expression(0),computed}});
            test::query_outputs(input,{{"result",branch}});
        }
        auto planned=application.compile(input,{{"orders",fixed}},conf,configuration,
            identity(),session_identity(),check_cancelled,scalar_storage_schema(block.output_schema));
        check(planned.query.validation && !planned.query.stages.empty() && planned.query.result_action_factory &&
            planned.public_schema.fields.size()==size_t(aggregate?2:1),
            "general arithmetic and conditional/grouped consumers reach the formal native application result");
    }
    auto distinct = query;
    distinct.native_blocks[0].distinct = true;
    auto distinct_result = application.compile(distinct, {{"orders", fixed}}, conf, configuration,
        identity(), session_identity(), check_cancelled, scalar_storage_schema(distinct.native_blocks[0].output_schema));
    check(distinct_result.query.validation && !distinct_result.query.stages.empty(),
        "supported DISTINCT returns a validated native plan");
    unsupported([&] { application.compile(query, {}, conf, configuration,
        identity(), session_identity(), check_cancelled); });
    check(!util::ThreadContext::is_bound(), "failed unsupported request restores thread binding");
    cancellation.cancel();
    const auto before = split_count();
    rejects<Cancelled>([&] { application.compile(query, {{"orders",fixed}}, conf, configuration,
        identity(), session_identity(), check_cancelled); });
    check(split_count() == before && !util::ThreadContext::is_bound(), "cancellation identity survives without planning or scope leaks");

}
void native_call_site_metadata() {
#if defined(__APPLE__)
    struct RestoreTrace {
        int previous = lemo_query_trace_exchange(0);
        ~RestoreTrace() { lemo_query_trace_exchange(previous); }
    } restore;
    const auto site = native_read_stack_call_site_capture()();
    std::istringstream lines(site.long_form);
    std::string line;
    unsigned checked = 0;
    while (std::getline(lines, line)) {
        if (line.find("image_uuid=") != 0) continue; // Unmapped frames retain the original fallback.
        std::istringstream frame(line);
        std::string uuid_text, offset_text, pc_text;
        frame >> uuid_text >> offset_text >> pc_text;
        const auto pc = std::stoull(pc_text, nullptr, 16);
        const auto offset = std::stoull(offset_text.substr(std::string("image_offset=").size()), nullptr, 16);
        Dl_info info{};
        check(::dladdr(reinterpret_cast<void *>(pc), &info) && info.dli_fbase,
            "captured frame belongs to an actual loaded image");
        check(pc - reinterpret_cast<uintptr_t>(info.dli_fbase) == offset,
            "compact offset retains the actual caller address independently of ASLR");
        const auto *header = static_cast<const mach_header_64 *>(info.dli_fbase);
        check(header->magic == MH_MAGIC_64, "test host has a native 64-bit image");
        const auto *command = reinterpret_cast<const load_command *>(header + 1);
        bool found = false;
        for (uint32_t i = 0; i < header->ncmds; ++i) {
            if (command->cmd == LC_UUID) {
                const auto *identity = reinterpret_cast<const uuid_command *>(command);
                uuid_string_t expected;
                ::uuid_unparse_lower(identity->uuid, expected);
                check(uuid_text == std::string("image_uuid=") + expected,
                    "compact identity matches the actual Mach-O UUID");
                found = true;
                break;
            }
            command = reinterpret_cast<const load_command *>(reinterpret_cast<const char *>(command) + command->cmdsize);
        }
        check(found, "captured image contains its durable UUID identity");
        ++checked;
    }
    check(checked > 0 && site.short_form == site.long_form.substr(0, site.long_form.find('\n')),
        "compact short form retains the first actual caller frame");
    lemo_query_trace_exchange(1);
    const auto detailed = native_read_stack_call_site_capture()();
    check(!detailed.short_form.empty() && !detailed.long_form.empty() &&
        detailed.long_form.find("image_uuid=") == std::string::npos,
        "explicit trace retains the original detailed native provenance");
#endif
}
} // namespace
int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        if (argc == 2 && std::string(argv[1]) == "--optimizer-rules") {
            optimizer_rule_configuration();
            return 0;
        }
        if(argc==2 && std::string(argv[1])=="--preparation-read") {
            preparation_result_consumption_contract();
            std::cout<<"Preparation result formal application contracts passed\n";return 0;
        }
        if(argc==2 && std::string(argv[1])=="--materialized-cte") {
            materialized_cte_execution_contract();
            std::cout<<"Materialized CTE formal application contracts passed\n";return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--mapped-required-read") {
            mapped_required_read_contract();
            division_result_recipe_contract();
            return 0;
        }
        if(argc!=1)throw std::invalid_argument("unknown native read test selection");
        native_call_site_metadata();
        std::cerr << "NATIVE_READ phase=provenance\n"; actual_native_owner_provenance();
        std::cerr << "NATIVE_READ phase=product_environment\n"; product_read_environment_ownership();
        sql_job_stage_identity_contract();
        std::cerr << "NATIVE_READ phase=independent_query_owners\n"; independent_query_planning_owners();
        std::cerr << "NATIVE_READ phase=contracts\n"; contracts();
        query_policy_configuration();
        initial_broadcast_configuration();
        std::cerr << "NATIVE_READ phase=default_batches\n"; default_batch_assembly();
        std::cerr << "NATIVE_READ phase=default_pipeline\n"; default_pipeline_composition();
        std::cerr << "NATIVE_READ phase=observer_owner_release\n"; application_release_keeps_actual_observer_owner(); std::cout << "Actual native read entry composition contracts passed\n";
    }
    catch (const RangeSamplingRequired &error) {
        std::cerr << error.what() << '\n' << error.physical_plan << '\n';
        return 1;
    }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
