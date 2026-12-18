#include "lemo/catalyst/optimizer/optimizer_assembly_trace.hpp"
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
#include "lemo/catalyst/rules/planning_rules_settings.hpp"
#include "lemo/catalyst/rules/rule_id_error.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include <iostream>
#include <atomic>
#include <limits>
#include <thread>
#include <type_traits>

namespace {
using namespace lemo::catalyst;
class Node : public TreeNode<Node> {
protected:
    Node(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : TreeNode(access,std::move(origin)) {}
};
using Ptr = Node::Ptr;
static_assert(std::is_base_of_v<SQLConfHelper, Rule<Node>>,
    "Spark Rule inherits SQLConfHelper");
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
// Test metadata only; no SQL expression evaluation in the planning framework.
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
class Number final : public LeafLike<Node> {
    friend struct lemo::catalyst::NodeFactory<Number>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<int> fields; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, int value) {
        auto origin = capture_origin();
        auto children = prepare_children(access, {});
        return {{std::move(origin), std::move(children), std::make_tuple(value)}};
    }
public:
    Number(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ~Number() noexcept override = default;
    int value() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "Number"; }
    std::string arg_string(int32_t) const override { return std::to_string(value()); }
    std::string code_arguments() const override { return std::to_string(value()); }
    JsonFields json_fields() const override { return {{"value", std::to_string(value())}}; }
protected:
    bool same_parameters(const Node &other) const override { return value() == dynamic_cast<const Number &>(other).value(); }
    size_t parameter_hash() const override { return std::hash<int>{}(value()); }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "Number cannot have children"); return make_node<Number>(value());
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LITERAL}; }
private:
    PlanningFields<int> fields_;
};
Ptr number(int value) { return make_node<Number>(value); }
int value(const Ptr &node) { return dynamic_cast<const Number &>(*node).value(); }
// These callbacks are synchronous test observations, owned by the current
// native call stack, never by managed objects or a permanent callback registry.
struct NativeObservations {
    inline static thread_local NativeObservations *current=nullptr;
    NativeObservations *previous=current;
    std::map<uint64_t,std::function<Ptr(const Ptr &)>> actions;
    uint64_t next=0;
    const uint64_t scope_id=allocate_scope_id();
    static uint64_t allocate_scope_id() {
        static std::atomic<uint64_t> next_scope{1};
        auto id=next_scope.load();
        do {
            if(id==std::numeric_limits<uint64_t>::max())throw std::overflow_error("rule observer scope exhausted");
        } while(!next_scope.compare_exchange_weak(id,id+1));
        return id;
    }
    NativeObservations() {current=this;}
    ~NativeObservations() {current=previous;}
};
class Change final : public Rule<Node> {
public:
    using Action=PlanningClosure<Ptr(const Ptr &)>;
    using Fields=PlanningFields<typename FieldCodec<Action>::Stored>;
    using SQLConfHelper::with_sql_conf;
    Change(PlanningOwnerAccess &access,std::string &&name,Fields &&fields) noexcept
        : Rule(access,std::move(name)),fields_(std::move(fields)) {}
    Ptr apply(const Ptr &node) const override {
        auto access=CurrentAccess::get();
        return FieldRead<typename FieldCodec<Action>::Stored>::read(access,fields_.get<0>())(node);
    }
    void Trace(cppgc::Visitor *v) const override {Rule::Trace(v);fields_.Trace(v);}
private:
    Fields fields_;
};
auto make_change(std::string name,std::function<Ptr(const Ptr &)> action) {
    auto *observations=NativeObservations::current;
    if(!observations)throw std::logic_error("missing synchronous rule test scope");
    const auto id=++observations->next;observations->actions.emplace(id,std::move(action));
    auto access=CurrentAccess::get();
    using Captures=std::tuple<uint64_t,uint64_t>;
    auto closed=Change::Action::make(access,Captures{observations->scope_id,id},
        +[](PlanningOwnerAccess &,const Captures &captures,const Ptr &input) -> Ptr {
            const auto *scope=NativeObservations::current;
            if(!scope || scope->scope_id!=std::get<0>(captures))
                throw std::logic_error("rule test observer escaped its invocation");
            return scope->actions.at(std::get<1>(captures))(input);
        });
    Change::Fields fields(std::make_tuple(FieldCodec<Change::Action>::store(access,closed)));
    return access.make_local<Change>(std::move(name),std::move(fields));
}
using Executor = RuleExecutor<Node>;
struct ResetMetrics {
    ResetMetrics() { Executor::reset_metrics(); }
    ~ResetMetrics() { Executor::reset_metrics(); }
};
auto decrement() { return make_change("Decrement", [](const Ptr &node) { return number(std::max(0, value(node) - 1)); }); }
auto zero() { return make_change("SetToZero", [](const Ptr &) { return number(0); }); }
struct NativeExecutorInvocation {
    inline static thread_local const NativeExecutorInvocation *current=nullptr;
    const NativeExecutorInvocation *previous=current;
    RuleExecutorSettings configuration;
    std::set<std::string> exclusions;
    std::function<std::optional<std::string>(const Ptr &,const Ptr &)> full,light;
    explicit NativeExecutorInvocation(RuleExecutorSettings settings) : configuration(std::move(settings)) {current=this;}
    ~NativeExecutorInvocation() {current=previous;}
    static const NativeExecutorInvocation &get() {
        if(!current)throw std::logic_error("test executor observation outside invocation");return *current;
    }
};
class ObservedExecutor final : public Executor {
public:
    using Fields=PlanningFields<StoredBatches,std::string>;
    ObservedExecutor(PlanningOwnerAccess &access,Fields &&fields) noexcept : Executor(access),fields_(std::move(fields)) {}
    void Trace(cppgc::Visitor *v) const override {Executor::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override {return fields_.get<1>();}
    std::vector<Batch> batches() const override {
        auto access=CurrentAccess::get();std::vector<Batch> result;
        for(const auto &stored:fields_.get<0>())result.push_back(Batch::load(access,stored));return result;
    }
    RuleExecutorSettings settings() const override {return NativeExecutorInvocation::get().configuration;}
    std::set<std::string> excluded_once_batches() const override {return NativeExecutorInvocation::get().exclusions;}
    std::optional<std::string> validate_plan_changes(const Ptr &a,const Ptr &b) const override {
        const auto &f=NativeExecutorInvocation::get().full;return f?f(a,b):std::nullopt;
    }
    std::optional<std::string> validate_plan_changes_lightweight(const Ptr &a,const Ptr &b) const override {
        const auto &f=NativeExecutorInvocation::get().light;return f?f(a,b):std::nullopt;
    }
private:
    Fields fields_;
};
class TestExecutor {
public:
    using Batch=Executor::Batch;
    std::vector<Batch> sequence;
    RuleExecutorSettings configuration;
    std::set<std::string> exclusions;
    std::function<std::optional<std::string>(const Ptr &,const Ptr &)> full,light;
    virtual ~TestExecutor()=default;
    Ptr execute(const Ptr &plan) const {return invoke(plan,nullptr);}
    Ptr execute_and_track(const Ptr &plan,const QueryPlanningTracker &tracker) const {return invoke(plan,&tracker);}
private:
    Ptr invoke(const Ptr &plan,const QueryPlanningTracker *tracker) const {
        NativeExecutorInvocation invocation(settings());
        invocation.exclusions=exclusions;invocation.full=full;invocation.light=light;
        auto access=CurrentAccess::get();Executor::StoredBatches batches;
        for(const auto &batch:sequence)batches.push_back(batch.store(access));
        ObservedExecutor::Fields fields(std::make_tuple(std::move(batches),executor_name()));
        auto executor=access.make_local<ObservedExecutor>(std::move(fields));
        return tracker?executor->execute_and_track(plan,*tracker):executor->execute(plan);
    }
protected:
    virtual RuleExecutorSettings settings() const {return configuration;}
    virtual std::string executor_name() const {return "TestExecutor";}
};
// Native host facts remain separate from the companion's captured default.
namespace sql = lemo::sql::internal;
class SettingsRuntime final : public sql::SQLConfRuntime {
public:
    bool testing = false;
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return testing; }
};
class CountingSQLConf final : public sql::SQLConf {
public:
    CountingSQLConf() : observed_(std::make_shared<lemo::internal::config::FunctionProvider>(
        [this](const std::string &key) {
            if (key == "spark.sql.lightweightPlanChangeValidation") {
                ++light_reads;
                if (reject_light_read) throw std::runtime_error("unexpected lightweight setting read");
            }
            return raw_get(key);
        })) {}
    mutable int light_reads = 0;
    bool reject_light_read = false;
protected:
    const lemo::internal::config::ConfigReader &config_reader() const override { return observed_; }
private:
    const lemo::internal::config::ConfigReader observed_;
};
// Exercise the real adapter on each execute, with the actual scoped SQLConf.
class SQLConfExecutor final : public TestExecutor {
public:
    std::function<void(PlanChangeLogLevel,const std::string &)> sink;
protected:
    std::string executor_name() const override {return "SQLConfExecutor";}
    RuleExecutorSettings settings() const override {return rule_executor_settings_from_sql_conf(sql::SQLConf::get(),sink);}
};
void sql_conf_settings_contracts() {
    rejects([] { rule_executor_settings_from_sql_conf(nullptr); }, "actual SQLConf");
    auto runtime = std::make_shared<SettingsRuntime>();
    sql::SQLConf::set_runtime(runtime);
    struct ResetTesting {
        SettingsRuntime &runtime;
        ~ResetTesting() { runtime.testing=false; }
    } reset_testing{*runtime};
    auto conf = std::make_shared<CountingSQLConf>();
    const auto &fields = sql::SQLConfModule::get();
    check(sql::SQLConf::testing_mode() == false && !conf->get_conf(*fields.plan_change_validation),
        "first companion load captures actual false testing fact");
    runtime->testing = true;
    auto snapshot = rule_executor_settings_from_sql_conf(conf);
    check(snapshot.testing && snapshot.full_validation == false && conf->light_reads == 0 &&
        !conf->get_conf(*fields.plan_change_validation), "runtime testing changes without recapturing full default or eagerly reading light");
    SQLConfExecutor executor;
    executor.sequence = {{"batch-a", Executor::fixed_point(1), {decrement(), zero()}},
        {"batch-b", Executor::fixed_point(1), {decrement()}}};
    std::vector<std::pair<PlanChangeLogLevel, std::string>> logs;
    executor.sink = [&](auto level, const auto &message) { logs.emplace_back(level, message); };
    sql::SQLConf::with_existing_conf(conf, [&] {
        check(conf->get_conf(*fields.plan_change_log_level) == "TRACE" &&
            !conf->get_conf(*fields.plan_change_log_rules) && !conf->get_conf(*fields.plan_change_log_batches),
            "source defaults preserve TRACE and absent optional filters");
        const std::vector<std::pair<std::string, PlanChangeLogLevel>> levels = {
            {"tRaCe", PlanChangeLogLevel::Trace}, {"dEbUg", PlanChangeLogLevel::Debug},
            {"iNfO", PlanChangeLogLevel::Info}, {"wArN", PlanChangeLogLevel::Warn}, {"eRrOr", PlanChangeLogLevel::Error}};
        for (const auto &entry : levels) {
            conf->set_conf_string(fields.plan_change_log_level->key, entry.first);
            logs.clear();
            check(value(executor.execute(number(3))) == 0 && logs.size() == 5 &&
                std::all_of(logs.begin(), logs.end(), [&](const auto &log) { return log.first == entry.second; }),
                "each SQLConf level reaches actual rule/batch/metrics logging");
        }
        check(conf->get_conf(*fields.plan_change_log_level) == "ERROR", "typed log level uses ROOT uppercase");
        rejects([&] { conf->set_conf_string(fields.plan_change_log_level->key, "fatal"); }, "Invalid value");
        check(conf->get_conf_string(fields.plan_change_log_level->key) == "eRrOr" &&
            conf->get_conf(*fields.plan_change_log_level) == "ERROR", "invalid level preserves previous explicit value");
        conf->set_conf_string(fields.plan_change_log_rules->key, "");
        conf->set_conf_string(fields.plan_change_log_batches->key, "");
        snapshot = rule_executor_settings_from_sql_conf(conf);
        check(snapshot.plan_change_log.rules && snapshot.plan_change_log.rules->empty() &&
            snapshot.plan_change_log.batches && snapshot.plan_change_log.batches->empty(), "Some(empty) is not an absent filter");
        logs.clear(); executor.execute(number(3));
        check(logs.size() == 1 && logs[0].second.find("Metrics") != std::string::npos,
            "explicit empty rule/batch filters suppress their logs but preserve metrics");
        conf->set_conf_string(fields.plan_change_log_rules->key, " , Decrement, missing, Decrement, ");
        conf->set_conf_string(fields.plan_change_log_batches->key, " , batch-b, absent, ");
        snapshot = rule_executor_settings_from_sql_conf(conf);
        check(snapshot.plan_change_log.rules && *snapshot.plan_change_log.rules == std::set<std::string>{"Decrement", "missing"} &&
            snapshot.plan_change_log.batches && *snapshot.plan_change_log.batches == std::set<std::string>{"batch-b", "absent"},
            "CSV filters trim whitespace, discard empty names and deduplicate");
        logs.clear(); executor.execute(number(3));
        check(logs.size() == 3 && logs[0].second.find("Applying Rule Decrement") != std::string::npos &&
            logs[1].second == "Batch batch-b has no effect." && logs[2].second.find("Metrics") != std::string::npos,
            "rule and batch filters select independently, including unchanged batches");
        conf->unset_conf(*fields.plan_change_log_rules);
        conf->unset_conf(*fields.plan_change_log_batches);
        snapshot = rule_executor_settings_from_sql_conf(conf);
        check(!snapshot.plan_change_log.rules && !snapshot.plan_change_log.batches, "RESET restores None for both optional filters");
        logs.clear(); executor.execute(number(3));
        check(logs.size() == 5, "absent filters select all rules and batches again");
    });
    // SQLConf-backed settings must drive the same full/light matrix as Spark's suite.
    executor.sequence = {{"validate", Executor::fixed_point(1), {decrement()}}};
    int full_calls = 0, light_calls = 0;
    executor.full = [&](const Ptr &before, const Ptr &after) -> std::optional<std::string> {
        ++full_calls;
        return before->fast_equals(*after) ? std::nullopt : std::optional<std::string>("full SQLConf failure");
    };
    executor.light = [&](const Ptr &, const Ptr &) -> std::optional<std::string> { ++light_calls; return "light SQLConf failure"; };
    sql::SQLConf::with_existing_conf(conf, [&] {
        for (bool full : {false, true}) for (bool light : {false, true}) {
            conf->set_conf(*fields.plan_change_validation, full);
            conf->set_conf(*fields.lightweight_plan_change_validation, light);
            conf->light_reads = full_calls = light_calls = 0;
            check(value(executor.execute(number(0))) == 0 && conf->light_reads == 0 &&
                full_calls == (full ? 1 : 0) && light_calls == 0, "no-op never reads lightweight or validates an equal replacement");
            conf->light_reads = full_calls = light_calls = 0;
            if (full || light) rejects([&] { executor.execute(number(1)); }, full ? "full SQLConf failure" : "light SQLConf failure");
            else check(value(executor.execute(number(1))) == 0, "both SQLConf validation settings disable checks");
            check(conf->light_reads == (full ? 0 : 1) && full_calls == (full ? 2 : 0) &&
                light_calls == (!full && light ? 1 : 0), "full validation takes precedence without evaluating lightweight");
        }
        conf->set_conf(*fields.plan_change_validation, true);
        conf->reject_light_read = true;
        executor.full = {};
        check(value(executor.execute(number(1))) == 0, "full validation short circuits even a failing lightweight reader");
        conf->set_conf(*fields.plan_change_validation, false);
        check(value(executor.execute(number(0))) == 0, "no-op short circuits even a failing lightweight reader");
        rejects([&] { executor.execute(number(1)); }, "unexpected lightweight setting read");
        conf->reject_light_read = false;
        conf->unset_conf(*fields.lightweight_plan_change_validation);
        conf->light_reads = light_calls = 0;
        rejects([&] { executor.execute(number(1)); }, "light SQLConf failure");
        check(conf->light_reads == 1 && light_calls == 1, "default lightweight=true reaches validation on effective rewrite");
    });
    // Eager fields are immutable snapshots; only the deferred lightweight read stays live.
    {
        auto eager = std::make_shared<sql::SQLConf>();
        eager->set_conf(*fields.plan_change_validation, false);
        eager->set_conf(*fields.lightweight_plan_change_validation, false);
        eager->set_conf_string(fields.plan_change_log_level->key, "debug");
        TestExecutor captured;
        logs.clear();
        captured.configuration = rule_executor_settings_from_sql_conf(eager, executor.sink);
        captured.sequence = {{"captured", Executor::fixed_point(1), {decrement()}}};
        captured.full = [](const Ptr &, const Ptr &) -> std::optional<std::string> { return "new full snapshot"; };
        eager->set_conf(*fields.plan_change_validation, true);
        eager->set_conf_string(fields.plan_change_log_level->key, "error");
        eager->set_conf_string(fields.plan_change_log_rules->key, "");
        eager->set_conf_string(fields.plan_change_log_batches->key, "");
        check(value(captured.execute(number(1))) == 0 && logs.size() == 3 &&
            std::all_of(logs.begin(), logs.end(), [](const auto &log) { return log.first == PlanChangeLogLevel::Debug; }),
            "full/log level/filters retain factory-time values despite later conf mutations");
        captured.configuration = rule_executor_settings_from_sql_conf(eager, executor.sink);
        try { captured.execute(number(1)); throw std::logic_error("missing configured initial validation failure"); }
        catch (const PlanValidationError &error) {
            check(error.error_class() == "PLAN_VALIDATION_FAILED_RULE_EXECUTOR" &&
                error.parameters().at("reason") == "new full snapshot", "next factory snapshot observes full and validates initial plan");
        }
    }
    // The source lazy val is evaluated after the first effective rewrite and cached only for that execute.
    executor.light = [&](const Ptr &, const Ptr &) -> std::optional<std::string> { ++light_calls; return {}; };
    bool change_to_true = true;
    int expected_reads = 0;
    auto no_op = make_change("before-change", [&](const Ptr &plan) {
        check(conf->light_reads == expected_reads, "lightweight remains unread before first effective rewrite"); return plan;
    });
    auto first = make_change("first-change", [&](const Ptr &plan) {
        check(conf->light_reads == expected_reads, "settings creation does not read lightweight");
        if (change_to_true) conf->set_conf(*fields.lightweight_plan_change_validation, true);
        return number(value(plan) - 1);
    });
    auto second = make_change("second-change", [&](const Ptr &plan) {
        check(conf->light_reads == expected_reads + 1, "first effective rewrite reads exactly once");
        conf->set_conf(*fields.lightweight_plan_change_validation, false);
        return number(value(plan) - 1);
    });
    executor.sequence = {{"lazy", Executor::fixed_point(1), {no_op, first, second}}};
    sql::SQLConf::with_existing_conf(conf, [&] {
        conf->set_conf(*fields.lightweight_plan_change_validation, false);
        conf->light_reads = light_calls = 0;
        check(value(executor.execute(number(3))) == 1 && conf->light_reads == 1 && light_calls == 2,
            "lazy read sees first rewrite mutation, then caches true across later mutation");
        expected_reads = 1; change_to_true = false; light_calls = 0;
        check(value(executor.execute(number(3))) == 1 && conf->light_reads == 2 && light_calls == 0,
            "new execute rereads false once rather than reusing the previous lazy value");
    });
    // A new settings snapshot observes the currently scoped conf, never a stale outer one.
    auto inner = std::make_shared<sql::SQLConf>();
    inner->set_conf(*fields.plan_change_validation, false);
    inner->set_conf(*fields.lightweight_plan_change_validation, true);
    conf->set_conf(*fields.lightweight_plan_change_validation, false);
    executor.sequence = {{"scoped", Executor::fixed_point(1), {decrement()}}};
    executor.light = [&](const Ptr &, const Ptr &) -> std::optional<std::string> { return "inner scoped validation"; };
    sql::SQLConf::with_existing_conf(conf, [&] {
        check(value(executor.execute(number(1))) == 0, "outer conf disables lightweight");
        sql::SQLConf::with_existing_conf(inner, [&] { rejects([&] { executor.execute(number(1)); }, "inner scoped validation"); });
        check(value(executor.execute(number(1))) == 0, "nested scope restores outer settings identity");
    });
    // The deferred typed reader owns its SQLConf until settings are released.
    std::weak_ptr<sql::SQLConf> weak;
    TestExecutor retained;
    {
        auto owned = std::make_shared<sql::SQLConf>(); weak = owned;
        owned->set_conf(*fields.plan_change_validation, false);
        retained.configuration = rule_executor_settings_from_sql_conf(owned);
    }
    retained.sequence = {{"owned", Executor::fixed_point(1), {decrement()}}};
    int retained_checks = 0;
    retained.light = [&](const Ptr &, const Ptr &) -> std::optional<std::string> { ++retained_checks; return {}; };
    check(!weak.expired() && value(retained.execute(number(1))) == 0 && retained_checks == 1,
        "deferred provider retains and reads SQLConf after caller releases it");
    retained.configuration = {};
    check(weak.expired(), "releasing settings releases captured SQLConf without a cycle");
    runtime->testing = false;
}
void rule_sql_conf_inheritance_contracts() {
    const auto previous = sql::SQLConf::get();
    const auto &field = *sql::SQLConfModule::get().case_sensitive_analysis;
    auto outer = std::make_shared<sql::SQLConf>();
    auto inner = std::make_shared<sql::SQLConf>();
    outer->set_conf(field, false);
    inner->set_conf(field, true);
    // Construct once before entering either scope; apply uses the inherited accessor.
    PlanningBorrow<Change> rule;
    rule=make_change("ScopedSQLConf", [&](const Ptr &plan) {
        return number(value(plan) + (rule->conf()->case_sensitive_analysis() ? 1 : 0));
    });
    check(rule->conf() == previous, "Rule initially resolves the current SQLConf");
    sql::SQLConf::with_existing_conf(outer, [&] {
        check(rule->conf() == outer && value(rule->apply(number(4))) == 4,
            "existing Rule uses outer conf rather than construction-time conf");
        sql::SQLConf::with_existing_conf(inner, [&] {
            check(rule->conf() == inner && value(rule->apply(number(4))) == 5,
                "same Rule follows nested SQLConf identity and typed setting");
            const auto result = rule->with_sql_conf({{field.key, "false"}}, [&] {
                check(rule->conf() == inner && !inner->case_sensitive_analysis() &&
                    !outer->case_sensitive_analysis(), "inherited with_sql_conf changes the active inner scope");
                return rule->apply(number(4));
            });
            check(value(result) == 4 && inner->case_sensitive_analysis() &&
                value(rule->apply(number(4))) == 5, "Rule helper restores its scoped setting after return");
            rejects([&] {
                rule->with_sql_conf({{field.key, "false"}}, [&] {
                    check(value(rule->apply(number(4))) == 4, "Rule reads temporary conf before failure");
                    throw std::runtime_error("rule scoped failure");
                });
            }, "rule scoped failure");
            check(rule->conf() == inner && inner->case_sensitive_analysis(),
                "inherited Rule helper restores the actual conf after failure");
        });
        check(rule->conf() == outer && value(rule->apply(number(4))) == 4,
            "nested SQLConf exit restores the Rule outer conf");
        outer->set_conf(field, true);
        check(rule->conf() == outer && value(rule->apply(number(4))) == 5,
            "same Rule observes later mutations without caching configuration");
    });
    check(rule->conf() == previous, "Rule restores the preexisting SQLConf after all scopes");
}
void strategy_contracts() {
    TestExecutor executor;
    executor.configuration.testing = true;
    executor.sequence = {{"idempotent", Executor::once, {zero()}}};
    check(value(executor.execute(number(10))) == 0 && value(executor.execute(number(0))) == 0, "Once idempotent result");
    executor.sequence = {{"single", Executor::fixed_point(1), {decrement()}}};
    check(value(executor.execute(number(10))) == 9, "FixedPoint(1) must not check idempotence");
    executor.sequence = {{"fixed", Executor::fixed_point(100), {decrement()}}};
    Executor::reset_metrics();
    check(value(executor.execute(number(10))) == 0, "fixed point result");
    auto metrics = Executor::get_current_metrics();
    check(metrics.num_runs == 11 && metrics.num_effective_runs == 10 && metrics.time >= metrics.time_effective, "fixed point metering");
    executor.sequence = {{"limit", Executor::fixed_point(10), {decrement()}}};
    rejects([&] { executor.execute(number(100)); }, "Max iterations (10) reached for batch limit");
    executor.sequence = {{"limit", Executor::fixed_point(2), {decrement()}}};
    // Second pass is unchanged, but the upstream limit check comes first.
    rejects([&] { executor.execute(number(1)); }, "Max iterations (2)");
    executor.sequence = {{"non-idempotent", Executor::once, {decrement()}}};
    rejects([&] { executor.execute(number(10)); }, "idempotence is broken");
    executor.exclusions = {"non-idempotent"};
    check(value(executor.execute(number(10))) == 9, "excluded Once batch");
    executor.configuration.testing = false;
    executor.sequence = {{"limit", Executor::fixed_point(2, true, "optimizer.maxIterations"), {decrement()}}};
    rejects([&] { executor.execute(number(100)); }, "optimizer.maxIterations");
    std::vector<std::pair<PlanChangeLogLevel, std::string>> logs;
    executor.configuration.plan_change_log.sink = [&](auto level, const auto &message) { logs.emplace_back(level, message); };
    int next_batch_input = -1;
    auto observe_next = make_change("observe next batch", [&](const Ptr &node) {
        next_batch_input = value(node);
        return node;
    });
    executor.sequence = {{"limit", Executor::fixed_point(2), {decrement()}},
        {"next", Executor::once, {observe_next}}};
    check(value(executor.execute(number(100))) == 98, "production max iteration returns last result");
    check(next_batch_input == 98, "production max iteration passes the last result to the next batch");
    check(std::count_if(logs.begin(), logs.end(), [](const auto &entry) {
        return entry.first == PlanChangeLogLevel::Warn &&
            entry.second.find("Max iterations (2) reached for batch limit") != std::string::npos;
    }) == 1, "iteration limit emits exactly one WARN with its original message");
    std::vector<std::string> order;
    auto record = [&](std::string name) {
        return make_change(name, [&, name](const Ptr &node) { order.push_back(name); return node; });
    };
    executor.sequence = {{"a", Executor::once, {record("r1"), record("r2")}}, {"b", Executor::once, {record("r3")}}};
    executor.execute(number(1));
    check(order == std::vector<std::string>{"r1", "r2", "r3"}, "serial batch/rule order");
    Executor::reset_metrics();
    check(!Executor::dump_time_spent().empty() && Executor::get_current_metrics().num_runs == 0, "empty dump/reset");
}
void validation_contracts() {
    TestExecutor executor;
    executor.configuration.testing = true;
    executor.sequence = {{"once", Executor::fixed_point(1), {decrement()}}};
    int initial = 0, changed = 0;
    executor.full = [&](const Ptr &a, const Ptr &b) -> std::optional<std::string> {
        if (a == b) ++initial; else ++changed;
        return value(b) > 0 ? std::nullopt : std::optional<std::string>("not positive");
    };
    rejects([&] { executor.execute(number(0)); }, "input plan");
    check(initial == 1 && changed == 0, "initial full validation missing");
    try { executor.execute(number(1)); throw std::runtime_error("validation did not fail"); }
    catch (const PlanValidationError &error) {
        check(error.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && error.parameters().at("batch") == "once" &&
            error.parameters().at("rule") == "Decrement", "structured rule validation error");
    }
    executor.full = [](const Ptr &a, const Ptr &b) -> std::optional<std::string> {
        return a->fast_equals(*b) ? std::nullopt : std::optional<std::string>("value changed");
    };
    executor.light = [](const Ptr &, const Ptr &) -> std::optional<std::string> { return "lightweight failure"; };
    for (bool full : {false, true}) for (bool light : {false, true}) {
        executor.configuration.full_validation = full;
        executor.configuration.lightweight_validation = light;
        // Structural equality, even a fresh object, skips per-rule validation.
        check(value(executor.execute(number(0))) == 0, "equal result validation");
        if (full || light) rejects([&] { executor.execute(number(1)); }, full ? "value changed" : "lightweight failure");
        else check(value(executor.execute(number(1))) == 0, "disabled checks");
    }
    executor.configuration.full_validation = false;
    executor.configuration.lightweight_validation = false;
    executor.sequence = {{"null", Executor::once, {make_change("Null", [](const Ptr &) -> Ptr { return {}; })}}};
    rejects([&] { executor.execute(number(1)); }, "null Catalyst rule plan");
    executor.sequence = {{"failure", Executor::once, {make_change("Fail", [](const Ptr &) -> Ptr { throw std::runtime_error("rule failed"); })}}};
    Executor::reset_metrics();
    auto tracker=make_node<QueryPlanningTracker>();
    rejects([&] { executor.execute_and_track(number(1), *tracker); }, "rule failed");
    check(!QueryPlanningTracker::get() && tracker->rules().empty() && Executor::get_current_metrics().num_runs == 0,
        "rule exception must propagate/restore tracker without counting success");
}
void failed_executor_can_retry() {
    TestExecutor executor;
    const auto failure = std::make_exception_ptr(std::logic_error("original rule failure"));
    bool fail = true;
    auto rule = make_change("RetryAfterFailure", [&](const Ptr &node) -> Ptr {
        if (fail) std::rethrow_exception(failure);
        return number(value(node) - 1);
    });
    executor.sequence = {{"retry", Executor::fixed_point(1), {rule}}};
    auto tracker = make_node<QueryPlanningTracker>();
    std::exception_ptr received;
    try { executor.execute_and_track(number(4), *tracker); }
    catch (...) { received = std::current_exception(); }
    check(received == failure && tracker->rules().empty() && !QueryPlanningTracker::get(),
        "failed execution changed exception identity or leaked tracker state");
    fail = false;
    check(value(executor.execute_and_track(number(4), *tracker)) == 3 &&
        tracker->rules().at("RetryAfterFailure").num_invocations == 1 &&
        !QueryPlanningTracker::get(), "same executor could not retry after rule failure");
}
void ordered_failure_and_success_contracts() {
    auto &meter = QueryExecutionMetering::global();
    TestExecutor executor;
    executor.configuration.full_validation = true;
    auto tracker=make_node<QueryPlanningTracker>();auto outer=make_node<QueryPlanningTracker>();
    std::vector<std::string> events;
    bool ran_later = false;
    executor.configuration.plan_change_log.sink = [&](auto, const std::string &message) {
        if (message.find("Applying Rule") == std::string::npos) return;
        events.push_back("log");
        check(meter.get_metrics().num_effective_runs == 1 && meter.get_metrics().num_runs == 0 && tracker->rules().empty(),
            "effective meter precedes logging, successful invocation and tracker follow validation");
    };
    executor.full = [&](const Ptr &before, const Ptr &after) -> std::optional<std::string> {
        if (before == after) { events.push_back("initial"); return {}; }
        events.push_back("validate");
        check(meter.get_metrics().num_effective_runs == 1 && meter.get_metrics().num_runs == 0 && tracker->rules().empty(),
            "failed validation sees effective-only counters");
        return "invalid replacement";
    };
    auto change = make_change("ordered", [&](const Ptr &) { events.push_back("apply"); return number(0); });
    auto later = make_change("later", [&](const Ptr &node) { ran_later = true; return node; });
    executor.sequence = {{"validation-failure", Executor::fixed_point(1), {change, later}}};
    meter.reset_metrics();
    QueryPlanningTracker::with_tracker(*outer, [&] {
        try { executor.execute_and_track(number(1), *tracker); throw std::logic_error("missing validation failure"); }
        catch (const PlanValidationError &error) {
            check(error.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && error.parameters().at("rule") == "ordered" &&
                error.parameters().at("batch") == "validation-failure" && error.parameters().at("reason") == "invalid replacement", "validation error retains source fields");
        }
        check(QueryPlanningTracker::get() == &*outer, "validation failure restores previous tracker");
    });
    check(events == std::vector<std::string>{"initial", "apply", "log", "validate"} && !ran_later &&
        meter.get_metrics().num_effective_runs == 1 && meter.get_metrics().num_runs == 0 && tracker->rules().empty() && outer->rules().empty(),
        "failed validation retains effective counters and aborts batch before success/next rule");
    meter.reset_metrics(); events.clear(); executor.configuration.full_validation = false;
    executor.light = [&](const Ptr &, const Ptr &) -> std::optional<std::string> { events.push_back("light"); return {}; };
    later = make_change("later", [&](const Ptr &node) {
        events.push_back("later");
        check(meter.get_metrics().num_runs == 1 && tracker->rules().at("ordered").num_invocations == 1 &&
            tracker->rules().at("ordered").num_effective_invocations == 1, "successful meter and tracker publish before next rule");
        return node;
    });
    executor.sequence = {{"success", Executor::fixed_point(1), {change, later}}};
    check(value(executor.execute_and_track(number(1), *tracker)) == 0 &&
        events == std::vector<std::string>{"apply", "log", "light", "later"} && meter.get_metrics().num_runs == 2, "success ordering and unchanged-result invocation");
}
void once_recheck_accounting() {
    TestExecutor executor; executor.configuration.testing = true;
    auto tracker=make_node<QueryPlanningTracker>();
    int calls = 0;
    auto rule = make_change("once-accounting", [&](const Ptr &) {
        ++calls;
        check(Executor::get_current_metrics().num_runs == (calls == 1 ? 0 : 1), "idempotence probe does not enter successful counters");
        check((calls == 1 && tracker->rules().empty()) || (calls == 2 && tracker->rules().at("once-accounting").num_invocations == 1),
            "idempotence probe observes only first official tracker call");
        return number(0);
    });
    executor.sequence = {{"checked", Executor::once, {rule}}}; Executor::reset_metrics();
    check(value(executor.execute_and_track(number(1), *tracker)) == 0 && calls == 2 &&
        Executor::get_current_metrics().num_runs == 1 && tracker->rules().at("once-accounting").num_invocations == 1, "successful Once replay is not an official invocation");
    int skipped = 0, checked = 0;
    auto excluded = make_change("excluded", [&](const Ptr &node) { ++skipped; return node; });
    auto changing = make_change("non-idempotent", [&](const Ptr &node) { ++checked; return number(value(node) - 1); });
    executor.exclusions = {"excluded"};
    executor.sequence = {{"excluded", Executor::once, {excluded}}, {"still-checked", Executor::once, {changing}}};
    Executor::reset_metrics(); auto failure_tracker=make_node<QueryPlanningTracker>();
    try { executor.execute_and_track(number(10), *failure_tracker); throw std::logic_error("missing Once failure"); }
    catch (const PlanValidationError &error) {
        const auto &plan = error.parameters().at("plan");
        check(error.error_class() == "_LEGACY_ERROR_TEMP_2172" && error.parameters().at("batchName") == "still-checked" &&
            plan.find("Number 9") != std::string::npos && plan.find("Number 8") != std::string::npos && plan.front() == '!', "source Once error includes batch and side-by-side plans");
    }
    check(skipped == 1 && checked == 2 && Executor::get_current_metrics().num_runs == 2 &&
        failure_tracker->rules().at("non-idempotent").num_invocations == 1 && !QueryPlanningTracker::get(), "Once exclusion is local and failed probe restores scope without counting replay");
}
class RuleIdProbe final : public Rule<Node> {
public:
    RuleIdProbe(PlanningOwnerAccess &access,std::string &&name, bool testing = false) noexcept : Rule(access,std::move(name), testing) {}
    Ptr apply(const Ptr &plan) const override { return plan; }
    RuleId id() const { return rule_id(); }
};
void rule_id_errors_and_laziness() {
    auto access=CurrentAccess::get();
    auto missing=access.make_local<RuleIdProbe>(std::string("unregistered-rule")); auto input = number(1);
    check(missing->apply(input) == input, "constructing and applying a rule need not read its ID");
    for (int attempt = 0; attempt < 2; ++attempt) {
        try { missing->id(); throw std::logic_error("missing RuleId error"); }
        catch (const RuleIdNotFoundError &error) {
            check(error.error_class() == "RULE_ID_NOT_FOUND" && error.parameters().at("ruleName") == "unregistered-rule" &&
                std::string(error.what()).find("RuleId not registered") != std::string::npos, "lazy missing rule identity and repeat failure");
        }
    }
    auto known=access.make_local<RuleIdProbe>(std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$AddMetadataColumns"));
    check(known->id().value() == 0 && known->id().value() == 0, "known rule uses stable pinned ID on repeat access");
    auto test_only=access.make_local<RuleIdProbe>(std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StringLiteralCoercion"));
    try { test_only->id(); throw std::logic_error("production accepted test-only ID"); }
    catch (const RuleIdNotFoundError &error) { check(error.parameters().at("ruleName") == test_only->rule_name(), "production registry retains test-only rejection"); }
    auto enabled=access.make_local<RuleIdProbe>(std::string(test_only->rule_name()),true);
    check(enabled->id().known(), "explicit source testing registry admits test-only rule");
}
class Callback final : public QueryPlanningTrackerCallback {
public:
    explicit Callback(PlanningOwnerAccess &access) noexcept
        : QueryPlanningTrackerCallback(access),counts_(std::make_tuple(0,0,0)) {}
    int failed() const {return counts_.get<0>();}
    int analyzed_count() const {return counts_.get<1>();}
    int ready() const {return counts_.get<2>();}
    void analysis_failed(const QueryPlanningTracker &,LogicalPtr) const override {++counts_.get<0>();}
    void analyzed(const QueryPlanningTracker &,LogicalPtr) const override {++counts_.get<1>();}
    void ready_for_execution(const QueryPlanningTracker &) const override {++counts_.get<2>();}
    void Trace(cppgc::Visitor *v) const override {QueryPlanningTrackerCallback::Trace(v);counts_.Trace(v);}
private:
    mutable PlanningFields<int,int,int> counts_;
};
void tracking_and_logging_contracts() {
    auto tracker=make_node<QueryPlanningTracker>();auto outer=make_node<QueryPlanningTracker>();
    TestExecutor executor;
    executor.sequence = {{"once", Executor::fixed_point(1), {decrement()}}};
    QueryPlanningTracker::with_tracker(*outer, [&] {
        executor.execute_and_track(number(2), *tracker);
        check(QueryPlanningTracker::get() == &*outer, "nested tracker restoration");
    });
    check(!QueryPlanningTracker::get() && tracker->rules().at("Decrement").num_invocations == 1 &&
        tracker->rules().at("Decrement").num_effective_invocations == 1 && outer->rules().empty(), "executeAndTrack statistics");
    bool isolated = false;
    QueryPlanningTracker::with_tracker(*outer, [&] { std::thread t([&] { isolated = !QueryPlanningTracker::get(); }); t.join(); });
    check(isolated, "tracker thread isolation");
    tracker->record_rule_invocation("r1", 1, false); tracker->record_rule_invocation("r2", 2, true);
    tracker->record_rule_invocation("r3", 1, false); tracker->record_rule_invocation("r3", 2, true);
    check(tracker->rules().at("r3").total_time_ns == 3 && tracker->rules().at("r3").num_invocations == 2 &&
        tracker->rules().at("r3").num_effective_invocations == 1, "rule summary accumulation");
    check(tracker->top_rules_by_time(0).empty() && tracker->top_rules_by_time(99).size() == 4, "top rules bounds");
    auto ranking=make_node<QueryPlanningTracker>();
    ranking->record_rule_invocation("r1", 1, false); ranking->record_rule_invocation("r4", 4, false);
    ranking->record_rule_invocation("r3", 3, false);
    check(ranking->top_rules_by_time(2).at(0).first == "r4" && ranking->top_rules_by_time(2).at(1).first == "r3", "top rules ordering");
    auto result = tracker->measure_phase("phase", [] { return 42; });
    auto first = tracker->phases().at("phase");
    tracker->measure_phase("phase", [] {});
    auto second = tracker->phases().at("phase");
    check(result == 42 && second.start_time_ms == first.start_time_ms && second.end_time_ms >= first.end_time_ms, "phase union interval");
    rejects([&] { tracker->measure_phase("failed", [] { throw std::runtime_error("phase failed"); }); }, "phase failed");
    check(!tracker->phases().count("failed"), "failed phase must not register completed interval");
    auto access=CurrentAccess::get();auto callback=access.make_local<Callback>();
    auto notified=make_node<QueryPlanningTracker>(callback);
    notified->set_analysis_failed({}); notified->set_analysis_failed({});
    notified->set_analyzed({}); notified->set_analyzed({});
    notified->set_ready_for_execution(); notified->set_ready_for_execution();
    check(callback->failed() == 2 && callback->analyzed_count() == 2 && callback->ready() == 1, "planning callback multiplicity");
    std::vector<std::string> messages;
    executor.configuration.plan_change_log.rules = std::set<std::string>{"other"};
    executor.configuration.plan_change_log.batches = std::set<std::string>{};
    executor.configuration.plan_change_log.sink = [&](auto, const auto &message) { messages.push_back(message); };
    executor.execute(number(10));
    check(messages.size() == 1 && messages[0].find("Metrics") != std::string::npos, "log rule/batch filters must not filter metrics");
    messages.clear();
    executor.configuration.plan_change_log.rules.reset(); executor.configuration.plan_change_log.batches.reset();
    executor.execute(number(10));
    check(messages.size() == 3 && messages[0].find("Applying Rule") != std::string::npos &&
        messages[1].find("Result of Batch") != std::string::npos, "plan change logging");
    auto &meter = QueryExecutionMetering::global();
    meter.reset_metrics();
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) threads.emplace_back([&] { for (int j = 0; j < 100; ++j) meter.inc_num_execution("parallel"); });
    for (auto &thread : threads) thread.join();
    check(meter.get_metrics().num_runs == 400, "global meter lost concurrent increments");
    auto before = meter.get_metrics(); meter.inc_execution_time_by("parallel", 5);
    check((meter.get_metrics() - before).time == 5, "metrics delta");
}
} // namespace

TEST(Rules, SqlConfSettingsContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        sql_conf_settings_contracts();
    });
    host.collect();
    host.close();
}

TEST(Rules, RuleSqlConfInheritanceContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        rule_sql_conf_inheritance_contracts();
    });
    host.collect();
    host.close();
}

TEST(Rules, StrategyContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        strategy_contracts();
    });
    host.collect();
    host.close();
}

TEST(Rules, ValidationContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        validation_contracts();
    });
    host.collect();
    host.close();
}

TEST(Rules, OrderedFailureAndSuccessContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        ordered_failure_and_success_contracts();
    });
    host.collect();
    host.close();
}

TEST(Rules, OnceRecheckAccounting) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        once_recheck_accounting();
    });
    host.collect();
    host.close();
}

TEST(Rules, RuleIdErrorsAndLaziness) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        rule_id_errors_and_laziness();
    });
    host.collect();
    host.close();
}

TEST(Rules, RuleIdIndexPreservesRegistrationOrderAndTestBoundary) {
    const RuleIdCollection production, testing(true);
    const std::string last = "org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison";
    const std::string first_test = "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$PromoteStringLiterals";
    const std::string last_test = "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$WindowFrameCoercion";
    EXPECT_EQ(testing.get_rule_id(first_test).value(), 134);
    EXPECT_EQ(testing.get_rule_id(last_test).value(), 153);
    EXPECT_EQ(testing.get_rule_id(last).value(), 133);
    EXPECT_EQ(production.get_rule_id(last).value(), 133);
    EXPECT_THROW(production.get_rule_id(first_test), RuleIdNotFoundError);
    EXPECT_THROW(production.get_rule_id(last_test), RuleIdNotFoundError);
    EXPECT_THROW(testing.get_rule_id(last + '\0'), RuleIdNotFoundError);
    EXPECT_THROW(production.get_rule_id(last.substr(0, last.size() - 1)), RuleIdNotFoundError);
}

TEST(Rules, TrackingAndLoggingContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        tracking_and_logging_contracts();
    });
    host.collect();
    host.close();
}

TEST(Rules, FailedExecutorCanRetry) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        NativeObservations observations;
        ResetMetrics metrics;
        failed_executor_can_retry();
    });
    host.collect();
    host.close();
}

namespace {
thread_local std::vector<RuleExecutorTrace::Record> *rule_trace_records = nullptr;
void collect_rule_trace(const RuleExecutorTrace::Record &record) noexcept {
    try { if (rule_trace_records) rule_trace_records->push_back(record); } catch (...) {}
}
}
TEST(Rules, TraceSeparatesExecutionComparisonAndValidationWithoutChangingFailures) {
    std::vector<RuleExecutorTrace::Record> records;
    lemo::execution::PlanningHeapHost host;
    host.invoke([&](PlanningOwnerAccess &) {
        auto *previous = rule_trace_records;
        rule_trace_records = &records;
        struct Restore { std::vector<RuleExecutorTrace::Record> *previous;
            ~Restore() { rule_trace_records = previous; } } restore{previous};
        NativeObservations observations;
        ResetMetrics metrics;
        TestExecutor executor;
        executor.configuration.full_validation = true;
        executor.sequence = {{"one", Executor::once, {zero()}}};
        EXPECT_EQ(value(executor.execute(number(1))), 0);
        EXPECT_TRUE(records.empty());
        RuleExecutorTrace::Scope tracing(&collect_rule_trace);
        auto tracker = make_node<QueryPlanningTracker>();
        EXPECT_EQ(value(executor.execute_and_track(number(1), *tracker)), 0);
        EXPECT_EQ(tracker->rules().at("SetToZero").num_invocations, 1);
        executor.full = [](const Ptr &before, const Ptr &after) -> std::optional<std::string> {
            return before == after ? std::nullopt : std::optional<std::string>("reject changed plan");
        };
        rejects([&] { executor.execute(number(1)); }, "reject changed plan");
        executor.full = {};
        executor.sequence = {{"failure", Executor::once, {make_change("Throw", [](const Ptr &) -> Ptr {
            throw std::runtime_error("rule body failure");
        })}}};
        rejects([&] { executor.execute(number(1)); }, "rule body failure");
    });
    ASSERT_EQ(records.size(), 3U);
    EXPECT_TRUE(records[0].completed);
    EXPECT_FALSE(records[1].completed);
    EXPECT_FALSE(records[2].completed);
    const auto expect_calls = [&](size_t index, uint64_t apply, uint64_t compare, uint64_t validate) {
        EXPECT_EQ(records[index].counters[0].calls, apply);
        EXPECT_EQ(records[index].counters[1].calls, compare);
        EXPECT_EQ(records[index].counters[2].calls, validate);
    };
    expect_calls(0, 1, 2, 2); expect_calls(1, 1, 1, 2); expect_calls(2, 1, 0, 1);
    EXPECT_EQ(records[1].counters[2].failed, 0U);
    EXPECT_EQ(records[2].counters[0].failed, 1U);
    for (const auto &record : records) EXPECT_EQ(record.executor, "TestExecutor");
}

namespace {
thread_local std::vector<OptimizerAssemblyTrace::Record> *assembly_records=nullptr;
void collect_assembly(const OptimizerAssemblyTrace::Record &record) noexcept {
    try { if (assembly_records) assembly_records->push_back(record); } catch (...) {}
}
}
TEST(Rules, AssemblyTracePreservesDisabledNestedAndExceptionalCalls) {
    std::vector<OptimizerAssemblyTrace::Record> records;
    auto *previous=assembly_records;assembly_records=&records;
    struct Restore {
        std::vector<OptimizerAssemblyTrace::Record> *previous;
        ~Restore() { assembly_records=previous; }
    } restore{previous};
    int calls=0;
    EXPECT_EQ(OptimizerAssemblyTrace::services([&] { ++calls;return 1; }),1);
    EXPECT_TRUE(records.empty());
    {
        OptimizerAssemblyTrace::Scope scope(&collect_assembly);
        {
            OptimizerAssemblyTrace outer;
            EXPECT_EQ(OptimizerAssemblyTrace::services([&] {
                ++calls;
                return OptimizerAssemblyTrace::values_expression([] { return 2; });
            }),2);
            {
                OptimizerAssemblyTrace::Scope disabled(nullptr);
                OptimizerAssemblyTrace silent;
                EXPECT_EQ(OptimizerAssemblyTrace::services([&] { ++calls;return 3; }),3);
            }
            EXPECT_THROW(( [&] {
                OptimizerAssemblyTrace inner;
                OptimizerAssemblyTrace::services([&]() -> int { ++calls;throw std::runtime_error("assembly failure"); });
            }() ),std::runtime_error);
            EXPECT_EQ(OptimizerAssemblyTrace::services([&] { ++calls;return 5; }),5);
        }
        EXPECT_EQ(OptimizerAssemblyTrace::services([&] { ++calls;return 6; }),6);
    }
    EXPECT_EQ(calls,6);
    ASSERT_EQ(records.size(),2u);
    EXPECT_FALSE(records[0].completed);
    EXPECT_EQ(records[0].services.calls,1u);EXPECT_EQ(records[0].services.failed,1u);
    EXPECT_TRUE(records[1].completed);
    EXPECT_EQ(records[1].services.calls,2u);EXPECT_EQ(records[1].services.failed,0u);
    EXPECT_EQ(records[1].values_expression.calls,1u);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    // Every selected case starts with the same hosted, false-testing module default.
    // SQLConfModule captures this once; case ordering must not choose that value.
    sql::SQLConf::set_runtime(std::make_shared<SettingsRuntime>());
    (void)sql::SQLConfModule::get();
    if (argc == 2 && std::string(argv[1]) == "failure-retry") {
        testing::GTEST_FLAG(filter) = "Rules.FailedExecutorCanRetry";
    } else if (argc != 1) {
        return 1;
    }
    return RUN_ALL_TESTS();
}
