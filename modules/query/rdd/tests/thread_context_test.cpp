#include "gtest_runner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/rdd/native_daemon_thread.hpp"
#include "lemo/rdd/thread_interruption.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
namespace {
namespace u=lemo::util;
using namespace std::chrono_literals;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &e) { if (std::string(e.what()).find(text)!=std::string::npos) return;throw; }
    throw std::runtime_error("expected thread refusal: "+text);
}
struct Gate {
    std::mutex mutex;std::condition_variable changed;bool entered=false,released=false,timed_out=false;
    void park() {
        std::unique_lock<std::mutex> lock(mutex);entered=true;changed.notify_all();
        if (!changed.wait_for(lock,5s,[&] { return released; })) timed_out=true;
    }
    bool wait() { std::unique_lock<std::mutex> lock(mutex);return changed.wait_for(lock,2s,[&] { return entered; }); }
    void release() { { std::lock_guard<std::mutex> lock(mutex);released=true; }changed.notify_all(); }
    bool timeout() { std::lock_guard<std::mutex> lock(mutex);return timed_out; }
};
void unbound_contract() {
    check(!u::ThreadContext::is_bound(),"foreign main entry starts explicitly unbound");u::DynamicVariable<bool> flag(false);
    rejects([&] { flag.value(); },"not bound");rejects([&] { u::ThreadContext::capture(); },"not bound");
    rejects([&] { u::NativeDaemonThread unknown("unknown",[] {}); },"not bound");
    rejects([] { lemo::scheduler::LiveListenerBus::within_listener_thread().value(); },"not bound");
    check(!u::ThreadContext::is_bound(),"rejected variable access does not silently bootstrap false");
}
void captured_binding_contracts() {
    u::DynamicVariable<int> value(0);
    const auto snapshot = [&] {
        auto root = u::ThreadContext::bind_root();
        value.set_value(41);
        return u::ThreadContext::capture();
    }();
    check(!u::ThreadContext::is_bound(), "captured snapshot alone does not bind a thread");
    {
        auto captured = u::ThreadContext::bind_captured(snapshot);
        check(value.value() == 41, "captured binding can start on an unbound execution thread");
        value.set_value(42);
        {
            auto nested = u::ThreadContext::bind_captured(snapshot);
            check(value.value() == 41, "reusing a snapshot clones original values for a nested scope");
            value.set_value(43);
        }
        check(value.value() == 42, "nested captured scope restores exact outer state");
        rejects([&] { auto invalid = u::ThreadContext::bind(snapshot); }, "already bound");
    }
    check(!u::ThreadContext::is_bound(), "captured scope restores an originally unbound caller");
    {
        auto root = u::ThreadContext::bind_root();
        value.set_value(9);
        const auto expected = std::make_exception_ptr(std::runtime_error("captured body failed"));
        std::exception_ptr actual;
        try {
            auto captured = u::ThreadContext::bind_captured(snapshot);
            check(value.value() == 41, "explicit captured scope installs saved state over an existing binding");
            value.set_value(99);
            std::rethrow_exception(expected);
        } catch (...) { actual = std::current_exception(); }
        check(actual == expected && value.value() == 9, "captured exception preserves identity and restores caller binding");
    }
}
// Scala DynamicVariable.scala:39-66: nested dynamic scope, setter and finally restoration.
void dynamic_scope_contracts() {
    u::DynamicVariable<int> value(7);check(value.value()==7,"initial value is available after explicit binding");
    value.set_value(8);
    const int result=value.with_value(10,[&] {
        check(value.value()==10,"outer binding visible");
        value.with_value(20,[&] { check(value.value()==20,"nested binding visible");value.set_value(21); });
        check(value.value()==10,"nested finally restores original outer binding despite setter");return 31;
    });
    check(result==31 && value.value()==8,"value-returning thunk restores prior setter value");
    int original=9;int &ref=value.with_value(1,[&]() -> int & { return original; });
    check(&ref==&original && value.value()==8,"reference return preserves original result and restores scope");
    int &&rvalue=value.with_value(2,[&]() -> int && { return std::move(original); });
    check(&rvalue==&original && value.value()==8,"native rvalue-reference result retains identity");
    auto owned=value.with_value(3,[] { return std::make_unique<int>(42); });
    check(owned && *owned==42 && value.value()==8,"move-only result is returned after restoration");
    auto failure=std::make_exception_ptr(std::runtime_error("scope failure"));std::exception_ptr caught;
    try { value.with_value(99,[&] { check(value.value()==99,"failing scope sees binding");std::rethrow_exception(failure); }); }
    catch(...) { caught=std::current_exception(); }
    check(caught==failure && value.value()==8,"finally restores on the original exception identity");
    rejects([] { auto nested=u::ThreadContext::bind_root(); },"already bound");
    check(value.value()==8,"refused nested root cannot erase current dynamic bindings");
    std::exception_ptr foreign_error;std::thread foreign([&] {
        try { value.value(); } catch(...) { foreign_error=std::current_exception(); }
    });foreign.join();check(bool(foreign_error),"ordinary std::thread does not impersonate inherited bindings");
    bool unknown=false;try { std::rethrow_exception(foreign_error); } catch(const std::logic_error &e) { unknown=std::string(e.what()).find("not bound")!=std::string::npos; }
    check(unknown,"unknown native thread explicitly rejects rather than reading a default");
    const auto snapshot=u::ThreadContext::capture();int explicit_value=0;
    std::thread bootstrapped([&] { auto binding=u::ThreadContext::bind(snapshot);explicit_value=value.value();value.set_value(100); });
    bootstrapped.join();check(explicit_value==8 && value.value()==8,"foreign thread may bind an explicit captured snapshot without sharing writable slots");
}
// Thread.java:454-456 and ThreadLocal.java:396-424: child values copy at construction.
void inheritance_contracts() {
    u::DynamicVariable<int> value(0);value.set_value(11);int child_value=0,grandchild_value=0;
    std::unique_ptr<u::NativeDaemonThread> child;
    value.with_value(21,[&] {
        child=std::make_unique<u::NativeDaemonThread>("child",[&] {
            child_value=value.value();value.set_value(31);
            u::NativeDaemonThread grandchild("grandchild",[&] { grandchild_value=value.value();value.set_value(41); });
            value.set_value(32);grandchild.start();check(grandchild.join(),"grandchild terminates");
            check(value.value()==32 && !grandchild.uncaught_error(),"grandchild changes do not overwrite child slots");
        });
    });
    value.set_value(12);child->start();check(child->join(),"child terminates");
    check(!child->uncaught_error() && child_value==21 && grandchild_value==31 && value.value()==12,
        "constructor snapshot, delayed start, and independent descendant stacks match source");
    auto original=std::make_shared<int>(5);u::DynamicVariable<std::shared_ptr<int>> reference(original);bool same=false;
    u::NativeDaemonThread identity("identity",[&] {
        same=reference.value()==original;*reference.value()=6;reference.set_value(std::make_shared<int>(9));
    });identity.start();identity.join();
    check(!identity.uncaught_error() && same && reference.value()==original && *original==6,
        "inherited object reference keeps identity while rebinding remains thread-local");
    u::DynamicVariable<int> unread(91);int default_value=0;
    u::NativeDaemonThread defaults("unread-default",[&] { default_value=unread.value(); });defaults.start();defaults.join();
    check(default_value==91 && !defaults.uncaught_error(),"unread parent variable uses its original initial value in child");
}
// LiveListenerBus.scala:101,250-252: withValue and inherited listener-thread marker.
void listener_marker_contracts() {
    auto &marker=lemo::scheduler::LiveListenerBus::within_listener_thread();check(!marker.value(),"bound root listener marker defaults false");
    bool inherited=false,grandchild=false;std::unique_ptr<u::NativeDaemonThread> child;
    marker.with_value(true,[&] {
        child=std::make_unique<u::NativeDaemonThread>("listener-child",[&] {
            inherited=marker.value();
            u::NativeDaemonThread next("listener-grandchild",[&] { grandchild=marker.value(); });
            marker.set_value(false);next.start();next.join();check(!next.uncaught_error() && !marker.value(),"grandchild marker writes do not change parent");
        });
    });
    check(!marker.value(),"parent dispatch finally restores root marker before start");child->start();child->join();
    check(inherited && grandchild && !marker.value() && !child->uncaught_error(),"listener marker inherits at both constructor boundaries");
    bool cleanup_saw_false=false;
    u::NativeDaemonThread failing("dispatch-failure",[&] {
        try { marker.with_value(true,[] { throw std::runtime_error("dispatch failed"); }); }
        catch(const std::runtime_error &) { cleanup_saw_false=!marker.value(); }
    });failing.start();failing.join();
    check(cleanup_saw_false && !failing.uncaught_error(),"outer failure handler observes restored inherited false marker");
}
void join_and_failure_contracts() {
    auto gate=std::make_shared<Gate>();u::NativeDaemonThread blocked("blocked",[gate] { gate->park(); });
    check(blocked.name()=="blocked" && blocked.join() && !blocked.is_alive(),"NEW join returns without starting work");
    u::ThreadInterruption::interrupt_current_thread();blocked.join();
    check(u::ThreadInterruption::interrupted(),"NEW join does not consume interruption when it does not wait");
    rejects([&] { blocked.join(-1); },"negative");blocked.start();const bool entered=gate->wait();
    u::ThreadInterruption::interrupt_current_thread();bool interrupted=false;
    try { blocked.join(5); } catch (const u::EventLoopInterrupted &) { interrupted=true; }
    check(interrupted && !u::ThreadInterruption::interrupted(),"live join observes and clears cooperative pending interrupt");
    const bool timed=blocked.join(5),active=blocked.is_alive();rejects([&] { blocked.start(); },"already started");
    gate->release();const bool finished=blocked.join(std::numeric_limits<int64_t>::max());
    check(entered && !timed && active && finished && !gate->timeout() && !blocked.is_alive() && blocked.join(),
        "positive join timeout is not termination and max-long timeout does not overflow");
    u::ThreadInterruption::interrupt_current_thread();blocked.join();
    check(u::ThreadInterruption::interrupted(),"joined terminal handle does not consume interruption");
    rejects([&] { blocked.start(); },"already started");
    // New OS threads may reuse a terminated worker id. They are never that Java
    // Thread object and must not trip the live-worker self-join guard.
    bool repeat_ok=true;
    for (int i=0;i<16;++i) {
        std::thread later([&] {
            try { repeat_ok=repeat_ok && !blocked.is_current() && blocked.join(); }
            catch (...) { repeat_ok=false; }
        });later.join();
    }
    check(repeat_ok,"terminated daemon identity cannot be inherited by later native threads");
    auto other_gate=std::make_shared<Gate>();u::NativeDaemonThread concurrent("concurrent-join",[other_gate] { other_gate->park(); });
    concurrent.start();const bool waiting=other_gate->wait();std::atomic<int> joined{0};std::vector<std::thread> joiners;
    for(int i=0;i<4;++i) joiners.emplace_back([&] { if(concurrent.join())++joined; });
    other_gate->release();for(auto &thread:joiners)thread.join();check(waiting && joined==4 && !other_gate->timeout(),"concurrent join callers consume the native handle once");
    u::NativeDaemonThread *self=nullptr;bool current=false,refused=false;
    u::NativeDaemonThread own("self-join",[&] { current=self->is_current();try { self->join(1); } catch(const std::logic_error &) { refused=true; } });
    self=&own;own.start();own.join();check(current && refused && !own.uncaught_error(),"native self join is explicitly refused; Async caller must skip it");
    const auto failure=std::make_exception_ptr(std::runtime_error("body error"));
    u::NativeDaemonThread failed("body-error",[failure] { std::rethrow_exception(failure); });failed.start();
    check(failed.join() && failed.uncaught_error()==failure,"join does not rethrow and native uncaught channel keeps original exception identity");
}
struct TlsGate {
    std::shared_ptr<Gate> gate;
    std::shared_ptr<std::promise<void>> done;
    ~TlsGate() { if(gate)gate->park();if(done)done->set_value(); }
};
void actual_thread_exit_contract() {
    auto gate=std::make_shared<Gate>();std::atomic<bool> body_done{false};
    u::NativeDaemonThread worker("tls-exit",[&] { static thread_local TlsGate exit;exit.gate=gate;body_done=true; });
    worker.start();const bool in_destructor=gate->wait();const bool timed=worker.join(5),active=worker.is_alive();
    gate->release();worker.join();
    check(in_destructor && body_done && !timed && active && !gate->timeout() && !worker.uncaught_error(),
        "join readiness waits for actual C++ TLS destruction, not only return from body");
}
void abandoned_daemon_contract() {
    auto gate=std::make_shared<Gate>();
    auto exited=std::make_shared<std::promise<void>>();auto exit_future=exited->get_future();
    auto worker=std::make_unique<u::NativeDaemonThread>("abandoned-tls",[gate,exited] {
        static thread_local TlsGate exit;exit.gate=gate;exit.done=exited;
    });
    worker->start();const bool in_destructor=gate->wait();
    std::promise<void> abandoned;auto abandoned_future=abandoned.get_future();
    std::thread releaser([owned=std::move(worker),&abandoned]() mutable {
        owned.reset();abandoned.set_value();
    });
    const bool nonblocking=abandoned_future.wait_for(2s)==std::future_status::ready;
    gate->release();releaser.join();
    const bool exited_on_time=exit_future.wait_for(2s)==std::future_status::ready;
    check(in_destructor && nonblocking && exited_on_time && !gate->timeout(),
        "abandoning the last daemon wrapper never implicitly joins blocked TLS destruction");
}
struct Notice {
    std::shared_ptr<std::promise<void>> done;
    ~Notice() { if(done)done->set_value(); }
};
struct TlsNotice {
    std::shared_ptr<std::promise<void>> done;
    ~TlsNotice() { if(done)done->set_value(); }
};
void lifetime_contracts() {
    u::DynamicVariable<std::shared_ptr<Notice>> variable({});auto payload=std::make_shared<Notice>();std::weak_ptr<Notice> weak=payload;
    std::unique_ptr<u::NativeDaemonThread> worker;
    variable.with_value(payload,[&] { worker=std::make_unique<u::NativeDaemonThread>("owned-values",[payload,&variable] { check(variable.value()==payload,"callback and inherited binding preserve original shared object"); }); });
    payload.reset();check(!weak.expired(),"constructor snapshot and callback keep original payload until execution");worker->start();worker->join();
    check(weak.expired() && !worker->uncaught_error(),"thread drops inherited map and callback references before join returns, even while handle remains");
    auto keep=std::make_shared<Notice>();std::weak_ptr<Notice> keep_weak=keep;auto gate=std::make_shared<Gate>();
    u::NativeDaemonThread held("keep-alive",[gate] { gate->park(); });held.start(keep);const bool parked=gate->wait();keep.reset();
    const bool kept=!keep_weak.expired();gate->release();held.join();check(parked && kept && keep_weak.expired() && !gate->timeout(),"execution keep_alive reference spans callback and is released by the exit fence");
    std::weak_ptr<Notice> stale;
    { auto token=std::make_shared<Notice>();stale=token;u::DynamicVariable<std::shared_ptr<Notice>> expired(token);expired.value(); }
    check(!stale.expired(),"inactive variable may remain in the native current-thread slot map");
    auto captured=u::ThreadContext::capture();check(stale.expired(),"child snapshot omits expired weak keys and releases their values");
}
struct ThreadIdentities { std::thread::id destroyer,runner; };
struct ThreadOwner {
    std::unique_ptr<u::NativeDaemonThread> thread;
    std::shared_ptr<std::promise<void>> destroyed;
    std::shared_ptr<ThreadIdentities> identities;
    ~ThreadOwner() { if(identities)identities->destroyer=std::this_thread::get_id();if(destroyed)destroyed->set_value(); }
};
void self_release_contract() {
    auto owner=std::make_shared<ThreadOwner>();auto gate=std::make_shared<Gate>();
    auto destroyed=std::make_shared<std::promise<void>>(),exited=std::make_shared<std::promise<void>>();
    auto destroyed_future=destroyed->get_future(),exit_future=exited->get_future();auto identities=std::make_shared<ThreadIdentities>();
    owner->destroyed=destroyed;owner->identities=identities;
    owner->thread=std::make_unique<u::NativeDaemonThread>("last-owner",[gate,exited,identities] {
        static thread_local TlsNotice notice;notice.done=exited;identities->runner=std::this_thread::get_id();gate->park();
    });
    owner->thread->start(owner);const bool parked=gate->wait();std::weak_ptr<ThreadOwner> weak=owner;owner.reset();
    const bool retained=!weak.expired();gate->release();
    const bool destroyed_on_time=destroyed_future.wait_for(2s)==std::future_status::ready;
    const bool exited_on_time=exit_future.wait_for(2s)==std::future_status::ready;
    check(parked && retained && destroyed_on_time && exited_on_time && weak.expired() && identities->destroyer==identities->runner && !gate->timeout(),
        "last execution owner may release native thread object on its own worker without self-join or std::terminate");
}
}

TEST(ThreadContext, UnboundContract) {
    unbound_contract();
}

TEST(ThreadContext, CapturedBindingContracts) {
    captured_binding_contracts();
}

TEST(ThreadContext, DynamicScopeContracts) {
    {
        auto root = u::ThreadContext::bind_root();
        dynamic_scope_contracts();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, InheritanceContracts) {
    {
        auto root = u::ThreadContext::bind_root();
        inheritance_contracts();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, ListenerMarkerContracts) {
    {
        auto root = u::ThreadContext::bind_root();
        listener_marker_contracts();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, JoinAndFailureContracts) {
    {
        auto root = u::ThreadContext::bind_root();
        join_and_failure_contracts();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, ActualThreadExitContract) {
    {
        auto root = u::ThreadContext::bind_root();
        actual_thread_exit_contract();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, AbandonedDaemonContract) {
    {
        auto root = u::ThreadContext::bind_root();
        abandoned_daemon_contract();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, LifetimeContracts) {
    {
        auto root = u::ThreadContext::bind_root();
        lifetime_contracts();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

TEST(ThreadContext, SelfReleaseContract) {
    {
        auto root = u::ThreadContext::bind_root();
        self_release_contract();
    }
    check(!u::ThreadContext::is_bound(), "root scope publishes unbound on exit");
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
