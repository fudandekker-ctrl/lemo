#include "lemo/cli/planning_request_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/planning_owner_executor.hpp"
#include <atomic>
#include <future>
#include <iostream>
#include <stdexcept>
namespace {
using namespace lemo;
using sql::internal::SQLConf;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Runtime final : public sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
void contracts() {
    SQLConf::set_runtime(std::make_shared<Runtime>());
    std::atomic<int> stack_captures{0};
    auto context = std::make_shared<NativeSparkContext>([&] {
        ++stack_captures;
        return util::CallSite{"actual caller", "actual caller stack"};
    });
    auto conf = std::make_shared<SQLConf>();
    for (bool missing_context : {false,true}) {
        bool refused=false;
        try { (void)PlanningRequestContext::capture(missing_context ? nullptr : context,
            missing_context ? conf : nullptr); }
        catch (const std::invalid_argument &) { refused=true; }
        check(refused && !util::ThreadContext::is_bound(),
            "incomplete request dependencies must refuse without leaving a root binding");
    }
    LogContext diagnostic;diagnostic.request_id="captured-request";
    CompilationDiagnosticScope diagnostic_scope(diagnostic);
    auto unbound = PlanningRequestContext::capture(context, conf);
    check(unbound.matches_sql_conf(conf), "request matches its actual configuration owner");
    const std::shared_ptr<const SQLConf> same_owner(conf,conf.get());
    const std::shared_ptr<const SQLConf> foreign_owner(conf.get(),[](const SQLConf *) {});
    check(unbound.matches_sql_conf(same_owner), "shared-owner configuration alias remains the actual owner");
    check(!unbound.matches_sql_conf(foreign_owner), "same address with a foreign control block is not the captured owner");
    check(!unbound.matches_sql_conf({}) && !unbound.matches_sql_conf(std::make_shared<SQLConf>()),
        "missing or independent configuration cannot reuse the captured request identity");
    check(!util::ThreadContext::is_bound(), "temporary caller root is released");
    {
        auto active = unbound.activate();
        check(CompilationDiagnosticScope::context().request_id=="captured-request", "planning owner retains captured diagnostic identity");
        check(context->get_call_site() == util::CallSite{"actual caller", "actual caller stack"},
            "fallback callsite is captured before owner handoff");
        check(SQLConf::get() == conf, "scope retains actual SQLConf identity");
        check(stack_captures == 1, "owner never recaptures caller stack");
    }
    check(!util::ThreadContext::is_bound(), "owner request unbinds after success");
    util::DynamicVariable<int> dynamic(0);
    auto make_request = [&](const std::string &name, int value) {
        LogContext diagnostic;diagnostic.request_id=name;
        CompilationDiagnosticScope diagnostic_scope(diagnostic);
        auto root = util::ThreadContext::bind_root();
        context->set_local_property("request", name);
        context->set_call_site(util::CallSite{name, name + " stack"});
        dynamic.set_value(value);
        auto request_conf = std::make_shared<SQLConf>();
        auto captured = PlanningRequestContext::capture(context, request_conf);
        context->set_local_property("request", "caller changed after capture");
        return std::make_pair(captured, request_conf);
    };
    auto first_future = std::async(std::launch::async, [&] { return make_request("first", 11); });
    auto second_future = std::async(std::launch::async, [&] { return make_request("second", 22); });
    auto first = first_future.get();
    auto second = second_future.get();
    auto outside = std::make_shared<SQLConf>();
    SQLConf::ExistingScope outside_scope(outside);
    auto verify = [&](const auto &request, const std::string &name, int value, bool fail) {
        try {
            auto scope = request.first.activate();
            check(SQLConf::get() == request.second, "per-request SQLConf identity");
            check(CompilationDiagnosticScope::context().request_id==name,"each captured diagnostic request remains distinct");
            check(context->get_local_property("request") == name, "local properties are deep copied");
            check(dynamic.value() == value, "real inheritable DynamicVariable reaches owner");
            check(context->get_call_site() == util::CallSite{name, name + " stack"}, "caller callsite reaches owner");
            context->set_local_property("request", "owner mutation");
            if (fail) throw std::runtime_error("expected body failure");
        } catch (const std::runtime_error &error) {
            if (!fail || std::string(error.what()) != "expected body failure") throw;
        }
        check(CompilationDiagnosticScope::context().request_id=="captured-request","caller diagnostic identity restores after each request");
        check(!util::ThreadContext::is_bound(), "owner unbinds on normal and exceptional exit");
        check(SQLConf::get() == outside, "owner SQLConf restores on normal and exceptional exit");
    };
    verify(first, "first", 11, true);
    verify(second, "second", 22, false);
    verify(first, "first", 11, false);
    execution::PlanningOwnerExecutor executor;
    executor.invoke([&] {
        check(CompilationDiagnosticScope::context().request_id.empty(),"owner executor starts without caller diagnostic TLS");
        auto outer = first.first.activate();
        check(CompilationDiagnosticScope::context().request_id=="first","owner receives captured diagnostic identity");
        const auto original = context->get_local_properties();
        executor.invoke([&] {
            auto inner = PlanningRequestContext::activate_current(context, second.second);
            check(dynamic.value() == 11, "inline executor reentry retains actual current dynamic scope");
            check(SQLConf::get() == second.second, "inline executor reentry installs current query configuration");
            context->set_local_property("request", "inner executor mutation");
        });
        check(context->get_local_properties() == original && SQLConf::get() == first.second,
            "inline executor reentry restores outer request properties and configuration");
    });
    executor.invoke([&] {
        check(!util::ThreadContext::is_bound(), "executor next callback starts without previous binding");
        auto scope = second.first.activate();
        check(dynamic.value() == 22 && context->get_local_property("request") == "second",
            "executor next request installs its own snapshot");
    });
    executor.close();
    {
        auto root = util::ThreadContext::bind_root();
        context->set_local_property("request", "outer");
        context->set_local_property(util::CallSite::SHORT_FORM, "short override only");
        auto original = context->get_local_properties();
        check(!original->get_property(util::CallSite::LONG_FORM), "outer long callsite initially absent");
        auto delayed = PlanningRequestContext::capture(context, conf);
        dynamic.set_value(99);
        bool delayed_rejected = false;
        try { auto wrong = delayed.activate(); }
        catch (const std::logic_error &) { delayed_rejected = true; }
        check(delayed_rejected && dynamic.value() == 99, "same-thread stale snapshot cannot mix dynamic scopes");
        try {
            auto scope = PlanningRequestContext::activate_current(context, conf);
            check(dynamic.value() == 99, "inline scope captures actual current dynamic state");
            check(SQLConf::get() == conf, "inline reentrant scope uses request configuration");
            context->set_local_property("request", "nested mutation");
            throw std::runtime_error("expected nested failure");
        } catch (const std::runtime_error &error) {
            if (std::string(error.what()) != "expected nested failure") throw;
        }
        check(context->get_local_properties() == original, "same-thread exception restores exact original map");
        check(context->get_local_property("request") == "outer", "nested mutation is isolated");
        check(!original->get_property(util::CallSite::LONG_FORM), "restore preserves missing callsite override");
        check(SQLConf::get() == outside, "nested exception restores owner configuration");
        bool rejected = false;
        try { auto wrong = first.first.activate(); }
        catch (const std::logic_error &) { rejected = true; }
        check(rejected && context->get_local_properties() == original,
            "foreign bound snapshot is rejected without changing owner context");
        const auto current_dynamic = dynamic.value();
        const auto expected = std::make_exception_ptr(std::runtime_error("captured handler failure"));
        std::exception_ptr actual;
        try {
            auto captured = first.first.activate_captured();
            check(dynamic.value() == 11 && SQLConf::get() == first.second &&
                context->get_local_property("request") == "first", "explicit handler scope installs captured request/config on a bound thread");
            dynamic.set_value(71);
            context->set_local_property("request", "handler mutation");
            {
                auto nested = second.first.activate_captured();
                check(dynamic.value() == 22 && SQLConf::get() == second.second &&
                    context->get_local_property("request") == "second", "nested handler activation installs its own saved request");
            }
            check(dynamic.value() == 71 && SQLConf::get() == first.second &&
                context->get_local_property("request") == "handler mutation", "nested handler scope restores its enclosing captured request");
            std::rethrow_exception(expected);
        } catch (...) { actual = std::current_exception(); }
        check(actual == expected && dynamic.value() == current_dynamic && SQLConf::get() == outside &&
            context->get_local_properties() == original, "handler failure restores original dynamic scope, exact property map and SQLConf");
        {
            auto captured = first.first.activate_captured();
            check(dynamic.value() == 11 && context->get_local_property("request") == "first",
                "reused captured request does not retain a previous handler mutation");
        }
        check(dynamic.value() == current_dynamic && context->get_local_properties() == original,
            "successful handler scope also restores the exact parent binding");
    }
}
} // namespace
int main() {
    try { contracts(); }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
    return 0;
}
