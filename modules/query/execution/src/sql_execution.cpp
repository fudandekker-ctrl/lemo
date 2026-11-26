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
// C++ adaptation of Spark 4.0.1 SQLExecution.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/sql_execution.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/ui/sql_execution_events.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cctype>
#include <map>

namespace lemo::execution {
namespace {
namespace c = catalyst;
using Conf = sql::internal::SQLConf;
using QueryPtr = SQLExecution::QueryPtr;
using SessionPtr = SQLExecution::SessionPtr;
using Properties = std::vector<std::pair<std::string, std::optional<std::string>>>;
std::atomic<int64_t> next_execution_id{0};
constexpr const char *interrupt_key = "spark.job.interruptOnCancel";
int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
int64_t elapsed_ns(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
}
int64_t read_execution_id(const std::string &value) {
    size_t end = 0;
    const auto result = std::stoll(value, &end);
    if (end != value.size()) throw std::invalid_argument("SQL execution ID is not an exact Long");
    return result;
}
bool interrupt_on_cancel(const Conf &conf) {
    // SQLConf.scala:1547-1551: native typed-string boundary while the common
    // SQLConf declaration is still supplied by the installed Session.
    auto value = conf.get_conf_string("spark.sql.execution.interruptOnCancel", std::string("true")).value();
    const auto begin = value.find_first_not_of(" \t\n\r");
    const auto end = value.find_last_not_of(" \t\n\r");
    value = begin == std::string::npos ? "" : value.substr(begin, end - begin + 1);
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char ch) { return char(std::tolower(ch)); });
    if (value == "true") return true;
    if (value == "false") return false;
    throw std::invalid_argument("spark.sql.execution.interruptOnCancel requires a Boolean");
}
std::string error_text(const std::exception_ptr &error) {
    if (!error) return {};
    try { std::rethrow_exception(error); }
    catch (const std::exception &value) { return value.what(); }
    catch (...) { return "non-standard SQL execution failure"; }
}
class Registry final : public PlanningHeapObject {
    friend struct c::NodeFactory<Registry>;
    struct GCArgs {};
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    Registry(PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void insert(int64_t id, QueryPtr query) const {
        if (!query) throw std::invalid_argument("SQL execution registry requires an actual QueryExecution");
        auto access = CurrentAccess::get();
        if (!queries_.emplace(id, access.member(query)).second)
            throw std::logic_error("duplicate SQL execution ID");
    }
    QueryPtr get(int64_t id) const {
        auto access = CurrentAccess::get(); const auto found = queries_.find(id);
        return found == queries_.end() ? QueryPtr{} : access.local(found->second);
    }
    void erase(int64_t id) const { queries_.erase(id); }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        for (const auto &entry : queries_) visitor->Trace(entry.second);
    }
private:
    mutable std::map<int64_t, cppgc::Member<const QueryExecution>> queries_;
};
PlanningBorrow<const Registry> registry() {
    auto access = CurrentAccess::get();
    return access.host_service<Registry>("sql-execution-registry", [](PlanningOwnerAccess &owner) {
        return c::NodeFactory<Registry>::make(owner);
    });
}
// Execute a Scala try/finally without throwing from a C++ destructor. A
// failing finally replaces the pending failure; an enclosing finally still runs.
template<class Body, class Cleanup> void with_finally(Body &&body, Cleanup &&cleanup) {
    std::exception_ptr pending;
    try { body(); } catch (...) { pending = std::current_exception(); }
    try { cleanup(); } catch (...) { pending = std::current_exception(); }
    if (pending) std::rethrow_exception(pending);
}
// Source collection/foreach order is significant: neither initialization nor
// finally rolls back or continues past a failing property setter.
void restore_properties(SparkContext &context, const Properties &saved) {
    for (const auto &entry : saved) context.set_local_property(entry.first, entry.second);
}
Properties propagate_conf(SparkContext &context, const Conf &conf) {
    Properties saved;
    for (const auto &entry : conf.get_all_confs()) if (entry.first.compare(0, 5, "spark") == 0) {
        const auto original = context.get_local_property(entry.first);
        context.set_local_property(entry.first, entry.second);
        saved.emplace_back(entry.first, original);
    }
    return saved;
}
class ExecutionScope final {
public:
    ExecutionScope(SessionPtr session, QueryPtr query, std::optional<std::string> name)
        : frame_(CurrentAccess::get().frame_stamp()), name_(std::move(name)), query_id_(query->id()) {
        active_ = session->activate_query();
        if (!active_) throw UnsupportedQueryExecutionPath("SQLExecution Session activation unavailable");
        context_ = session->spark_context();
        if (!context_) throw UnsupportedQueryExecutionPath("SQLExecution actual SparkContext unavailable");
        // Source SparkContext.listenerBus is an installed host capability.
        // Validate it before running any user command or changing properties.
        bus_ = context_->listener_bus();
        if (!bus_) throw UnsupportedQueryExecutionPath("SQLExecution actual listener bus unavailable");
        const auto conf = session->sql_conf();
        if (!conf) throw UnsupportedQueryExecutionPath("SQLExecution actual SQLConf unavailable");
        old_id_ = context_->get_local_property(SQLExecution::EXECUTION_ID_KEY);
        execution_id_ = next_execution_id.fetch_add(1, std::memory_order_relaxed);
        context_->set_local_property(SQLExecution::EXECUTION_ID_KEY, std::to_string(execution_id_));
        if (!context_->get_local_property(SQLExecution::EXECUTION_ROOT_ID_KEY))
            context_->set_local_property(SQLExecution::EXECUTION_ROOT_ID_KEY, std::to_string(execution_id_));
        root_id_ = read_execution_id(context_->get_local_property(SQLExecution::EXECUTION_ROOT_ID_KEY).value());
        registry()->insert(execution_id_, query);
        old_interrupt_ = context_->get_local_property(interrupt_key);
        if (!old_interrupt_) context_->set_local_property(interrupt_key, interrupt_on_cancel(*conf) ? "true" : "false");
        // As in source, the outer try begins after interrupt initialization.
    }
    void run(SessionPtr session, const std::function<void()> &body, std::exception_ptr initial_error) {
        with_finally([&] {
            const auto call_site = context_->get_call_site();
            description_ = call_site.short_form; details_ = call_site.long_form;
            const auto saved = propagate_conf(*context_, *session->sql_conf());
            with_finally([&] {
                std::exception_ptr action_error;
                start_ = std::chrono::steady_clock::now();
                auto start_event = make_start_event();
                with_finally([&] {
                    try { start(std::move(start_event), initial_error); body(); }
                    catch (...) { action_error = std::current_exception(); throw; }
                }, [&] { end(action_error); });
            }, [&] { restore_properties(*context_, saved); });
        }, [&] { restore(); });
    }
private:
    std::shared_ptr<ui::SparkListenerSQLExecutionStart> make_start_event() {
        auto event = std::make_shared<ui::SparkListenerSQLExecutionStart>();
        event->execution_id = execution_id_; event->root_execution_id = root_id_;
        event->query_execution_id = query_id_; event->description = description_; event->details = details_;
        event->time = now_ms(); event->job_group_id = context_->get_local_property("spark.jobGroup.id");
        return event;
    }
    void start(std::shared_ptr<ui::SparkListenerSQLExecutionStart> event, std::exception_ptr initial_error) {
        if (!initial_error) {
            const auto query = registry()->get(execution_id_);
            if (!query) throw std::logic_error("SQL execution registry lost its active query");
            // The source explainString runs before the body and forces planning.
            // Native plan text is the established backend diagnostic boundary;
            // JVM SparkPlanInfo/UI formatting remains a separately stated gap.
            const auto plan = query->executed_plan();
            event->physical_plan_description = plan->tree_string();
        }
        bus_->post(std::move(event));
        if (!initial_error) plan_available_ = true;
        if (initial_error) std::rethrow_exception(initial_error);
    }
    void end(std::exception_ptr error) {
        const auto duration = elapsed_ns(start_);
        const auto message = error_text(error);
        const auto query = registry()->get(execution_id_);
        if (!query) throw std::logic_error("SQL execution registry lost its active query");
        if (plan_available_ && query->shuffle_cleanup_mode() != ShuffleCleanupMode::DoNotCleanup)
            throw UnsupportedQueryExecutionPath("SQLExecution native Shuffle IDs/migration cleanup provider unavailable");
        auto event = std::make_shared<ui::SparkListenerSQLExecutionEnd>();
        event->execution_id = execution_id_; event->query_execution_id = query_id_;
        event->time = now_ms(); event->duration = duration;
        event->error_message = message; event->execution_name = name_;
        bus_->post(std::move(event));
    }
    void restore() {
        CurrentAccess::get().check_frame(frame_);
        registry()->erase(execution_id_);
        context_->set_local_property(SQLExecution::EXECUTION_ID_KEY, old_id_);
        if (context_->get_local_property(SQLExecution::EXECUTION_ROOT_ID_KEY) == std::to_string(execution_id_))
            context_->set_local_property(SQLExecution::EXECUTION_ROOT_ID_KEY, {});
        context_->set_local_property(interrupt_key, old_interrupt_);
    }
    PlanningFrameStamp frame_;
    std::unique_ptr<QueryExecutionSession::ActiveScope> active_;
    std::shared_ptr<SparkContext> context_;
    std::shared_ptr<scheduler::LiveListenerBus> bus_;
    std::optional<std::string> name_, old_id_, old_interrupt_;
    std::string description_, details_;
    int64_t execution_id_ = 0, root_id_ = 0, query_id_ = 0;
    std::chrono::steady_clock::time_point start_;
    bool plan_available_ = false;
};
} // namespace
SQLExecution::QueryPtr SQLExecution::get_query_execution(int64_t id) { return registry()->get(id); }
void SQLExecution::check_sql_execution_id(SessionPtr session) {
    if (!session) throw std::invalid_argument("SQLExecution requires an actual Session");
    if (Conf::testing_mode().value_or(false) && !session->spark_context()->get_local_property(EXECUTION_ID_KEY))
        throw c::CatalystInternalError("Execution ID should be set", {});
}
void SQLExecution::run_new(QueryPtr query, std::optional<std::string> name,
        const std::function<void()> &body, std::exception_ptr initial_error) {
    if (!query || !body) throw std::invalid_argument("SQLExecution requires its actual query and body");
    const auto session = query->session();
    ExecutionScope scope(session, query, std::move(name));
    scope.run(session, body, initial_error);
}
[[noreturn]] void SQLExecution::with_new_execution_id_on_error(QueryPtr query,
        std::optional<std::string> name, std::exception_ptr error) {
    if (!error) throw std::invalid_argument("SQLExecution error execution requires its original failure");
    run_new(query, std::move(name), [] {}, error);
    throw std::logic_error("SQLExecution error action unexpectedly returned");
}
void SQLExecution::run_conf(SessionPtr session, const std::function<void()> &body) {
    if (!session || !body) throw std::invalid_argument("SQL conf propagation requires its actual Session and body");
    auto active = session->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("SQL config propagation Session activation unavailable");
    auto context = session->spark_context(); const auto conf = session->sql_conf();
    if (!context || !conf) throw UnsupportedQueryExecutionPath("SQL config propagation requires actual Context and SQLConf");
    const auto saved = propagate_conf(*context, *conf);
    with_finally(body, [&] { restore_properties(*context, saved); });
}
void SQLExecution::run_existing(SessionPtr session, const std::string &id, const std::function<void()> &body) {
    if (!session) throw std::invalid_argument("existing execution requires its actual Session");
    auto context = session->spark_context();
    if (!context) throw UnsupportedQueryExecutionPath("existing execution requires actual SparkContext");
    const auto old = context->get_local_property(EXECUTION_ID_KEY);
    run_conf(session, [&] {
        with_finally([&] {
            context->set_local_property(EXECUTION_ID_KEY, id);
            body();
        }, [&] { context->set_local_property(EXECUTION_ID_KEY, old); });
    });
}
struct SQLExecution::CapturedThreadContext::Impl {
    PlanningDispatcher owner;
    PlanningRoot<const QueryExecutionSession> session;
    util::ThreadContext::Snapshot thread_context;
    std::shared_ptr<LocalProperties> properties;
    Impl(PlanningDispatcher dispatcher, PlanningRoot<const QueryExecutionSession> root,
            util::ThreadContext::Snapshot snapshot, std::shared_ptr<LocalProperties> local)
        : owner(std::move(dispatcher)), session(std::move(root)), thread_context(std::move(snapshot)), properties(std::move(local)) {}
};
SQLExecution::CapturedThreadContext::CapturedThreadContext(std::shared_ptr<Impl> impl) : impl_(std::move(impl)) {}
SQLExecution::CapturedThreadContext SQLExecution::capture_thread_local(SessionPtr session) {
    if (!session) throw std::invalid_argument("thread capture requires its actual Session");
    auto access = CurrentAccess::get();
    auto context = session->spark_context();
    if (!context) throw UnsupportedQueryExecutionPath("thread capture actual SparkContext unavailable");
    auto local = context->get_local_properties();
    if (!local) throw UnsupportedQueryExecutionPath("thread capture actual local properties unavailable");
    return CapturedThreadContext(std::make_shared<CapturedThreadContext::Impl>(access.dispatcher(),
        access.export_root(session), util::ThreadContext::capture(), local->clone()));
}
void SQLExecution::CapturedThreadContext::run(const std::function<void()> &body) const {
    if (!impl_ || !body) throw std::invalid_argument("captured SQL execution is empty");
    impl_->owner.invoke([&](PlanningOwnerAccess &access) {
        // Necessary owner-runtime adaptation: unlike the JVM helper's
        // normal-path-only reset, lexical ThreadContext/Session guards must
        // unwind on failure before this owner thread serves another request.
        auto bound = util::ThreadContext::bind_captured(impl_->thread_context);
        auto session = access.borrow(impl_->session);
        auto active = session->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("captured SQL Session activation unavailable");
        auto context = session->spark_context();
        const auto original = context->get_local_properties();
        context->set_local_properties(impl_->properties);
        try { body(); }
        catch (...) {
            const auto error = std::current_exception();
            try { context->set_local_properties(original); } catch (...) {}
            std::rethrow_exception(error);
        }
        context->set_local_properties(original);
    });
}
} // namespace lemo::execution
