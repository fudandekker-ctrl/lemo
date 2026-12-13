#include "gtest_runner.hpp"
#include "lemo/rdd/event_loop.hpp"
#include <chrono>
#include <future>
#include <iostream>
#include <vector>
namespace {
using namespace std::chrono_literals;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f,const char *fragment) {
    try { f(); } catch (const std::exception &error) { if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected loop refusal");
}
struct Gate {
    std::mutex lock;std::condition_variable changed;bool entered=false,released=false;
    void park() { std::unique_lock<std::mutex> guard(lock);entered=true;changed.notify_all();changed.wait(guard,[&] { return released; }); }
    bool wait() { std::unique_lock<std::mutex> guard(lock);return changed.wait_for(guard,2s,[&] { return entered; }); }
    void release() { { std::lock_guard<std::mutex> guard(lock);released=true; }changed.notify_all(); }
};
class Loop final : public lemo::util::EventLoop<int> {
public:
    Loop() : EventLoop("source-test") {}
    std::atomic<int> starts{0},stops{0},received{0},self_wait_refused{0};
    bool stop_start=false,stop_receive=false,stop_error=false,throw_receive=false,throw_error=false,throw_stop=false,nonstandard=false,control_interrupt=false;
    std::shared_ptr<Gate> start_gate,receive_gate,stop_gate,error_gate;
    bool wake_receive=false;
    std::exception_ptr failure=std::make_exception_ptr(std::runtime_error("primary event failure"));
    std::exception_ptr stop_failure=std::make_exception_ptr(std::runtime_error("stop callback failure"));
    std::mutex lock;std::condition_variable changed;std::vector<int> events;std::vector<std::exception_ptr> errors;
    mutable std::vector<std::exception_ptr> logged;
    std::shared_ptr<std::promise<void>> destroyed;
    ~Loop() override { if(destroyed) destroyed->set_value(); }
    bool wait_stop() { std::unique_lock<std::mutex> guard(lock);return changed.wait_for(guard,2s,[&] { return stops.load()==1; }); }
    bool wait_count(int count) { std::unique_lock<std::mutex> guard(lock);return changed.wait_for(guard,2s,[&] { return received.load()>=count; }); }
protected:
    void on_start() override { ++starts;if(start_gate)start_gate->park();if(stop_start) { stop();try { await_termination(); } catch(const std::logic_error &) { ++self_wait_refused; } } }
    void on_stop() override { { std::lock_guard<std::mutex> guard(lock);++stops; }changed.notify_all();if(stop_gate)stop_gate->park();if(throw_stop)std::rethrow_exception(stop_failure); }
    void on_receive(int event) override {
        { std::lock_guard<std::mutex> guard(lock);events.push_back(event);++received; }changed.notify_all();
        if(receive_gate)receive_gate->park();
        if(stop_receive) { stop();try { await_termination(); } catch(const std::logic_error &) { ++self_wait_refused; } }
        if(control_interrupt)throw lemo::util::EventLoopInterrupted{};
        if(nonstandard)throw 17;
        if(throw_receive)std::rethrow_exception(failure);
    }
    void on_error(std::exception_ptr error) override {
        if(error_gate)error_gate->park();
        { std::lock_guard<std::mutex> guard(lock);errors.push_back(error); }
        if(stop_error)stop();if(throw_error)throw std::runtime_error("error handler failure");
    }
    void interrupt_event_thread() override { if(wake_receive && receive_gate)receive_gate->release(); }
    void log_error(std::exception_ptr error) const override { auto *self=const_cast<Loop *>(this);std::lock_guard<std::mutex> guard(self->lock);logged.push_back(error); }
};
void ordered_and_parallel() {
    auto loop=std::make_shared<Loop>();check(!loop->is_active(),"source inactive before start");loop->post(0);check(loop->errors.size()==1,"source post before start calls onError synchronously");loop->start();check(loop->is_active() && loop->starts==1,"source onStart before native worker publication");
    for(int i=1;i<=100;++i)loop->post(i);const bool first=loop->wait_count(100);loop->stop();loop->await_termination();check(first && loop->stops==1 && !loop->is_active(),"source start and stop lifecycle");
    for(int i=0;i<100;++i)check(loop->events[i]==i+1,"source FIFO literal 1..100 oracle");loop->stop();loop->post(200);check(loop->stops==1 && loop->received==100,"source repeated stop and post after stop are quiet");rejects([&] { loop->start(); },"already been stopped");
    loop=std::make_shared<Loop>();loop->start();std::vector<std::thread> producers;
    for(int i=0;i<5;++i)producers.emplace_back([loop,i] { for(int n=0;n<100;++n)loop->post(i*100+n); });for(auto &thread:producers)thread.join();const bool all=loop->wait_count(500);loop->stop();loop->await_termination();check(all && loop->events.size()==500,"source five producers, 500 events");
    int positions[5]={0,0,0,0,0};for(int event:loop->events) {const int producer=event/100;check(event%100==positions[producer]++,"per-producer ordering preserved");}
}
void errors_and_self_stop() {
    for(int mode=0;mode<3;++mode) {
        auto loop=std::make_shared<Loop>();loop->stop_start=mode==0;loop->stop_receive=mode==1;loop->stop_error=mode==2;loop->throw_receive=mode==2;loop->start();
        bool saw=true;if(mode!=0) {loop->post(1);saw=loop->wait_stop();}loop->stop();loop->await_termination();
        check(saw && loop->stops==1 && !loop->is_active(),"source stop from onStart/onReceive/onError");
        if(mode<2)check(loop->self_wait_refused==1,"native fence refuses its own start/event callback");
        if(mode==2)check(loop->errors.size()==1 && loop->errors[0]==loop->failure,"original onReceive error identity delivered before self stop");
    }
    auto loop=std::make_shared<Loop>();loop->throw_receive=true;loop->throw_error=true;loop->start();loop->post(1);loop->post(2);const bool both=loop->wait_count(2);loop->stop();loop->await_termination();check(both && loop->errors.size()==2 && loop->logged.size()==2 && !loop->uncaught_error(),"source nonfatal onError failures are logged and dispatch continues");
    loop=std::make_shared<Loop>();loop->nonstandard=true;loop->start();loop->post(1);const bool ran=loop->wait_count(1);loop->stop();loop->await_termination();bool original=false;try { if(loop->uncaught_error())std::rethrow_exception(loop->uncaught_error()); } catch(int value) { original=value==17; }check(ran && original && loop->errors.empty(),"native uncaught category ends worker without std::terminate or hiding identity");
    loop=std::make_shared<Loop>();loop->control_interrupt=true;loop->start();loop->post(1);const bool controlled=loop->wait_count(1);loop->stop();loop->await_termination();check(controlled && loop->errors.empty() && !loop->uncaught_error(),"source InterruptedException analogue exits quietly without onError");
    auto doomed=std::make_shared<Loop>();auto destroyed=std::make_shared<std::promise<void>>();auto done=destroyed->get_future();doomed->destroyed=destroyed;doomed->stop_receive=true;doomed->start();doomed->post(1);doomed.reset();check(done.wait_for(2s)==std::future_status::ready,"execution root keeps loop alive through self stop, then last reference releases safely on worker");
}
void native_fences() {
    for(bool failed:{false,true}) {
        auto loop=std::make_shared<Loop>();loop->stop_gate=std::make_shared<Gate>();loop->throw_stop=failed;loop->start();std::exception_ptr stopper_error,fence_error;
        std::thread stopper([&] { try { loop->stop(); } catch(...) { stopper_error=std::current_exception(); } });const bool entered=loop->stop_gate->wait();
        std::promise<void> finished;auto finished_future=finished.get_future();std::thread fence([&] { try { loop->await_termination(); } catch(...) { fence_error=std::current_exception(); }finished.set_value(); });
        const bool waits=finished_future.wait_for(20ms)==std::future_status::timeout;loop->stop_gate->release();stopper.join();fence.join();
        check(entered && waits,"native termination fence also waits external onStop callback");check(failed?(stopper_error==loop->stop_failure && fence_error==loop->stop_failure):(!stopper_error && !fence_error),"stop failure preserved for winning caller and native fence");loop->discard_pending_events();
    }
    {
        auto posted=std::make_shared<Loop>();posted->error_gate=std::make_shared<Gate>();
        std::thread producer([&] { posted->post(1); });const bool entered=posted->error_gate->wait();posted->stop();
        std::promise<void> finished;auto done=finished.get_future();std::exception_ptr error;
        std::thread fence([&] { try { posted->await_termination(); } catch(...) { error=std::current_exception(); }finished.set_value(); });
        const bool waits=done.wait_for(20ms)==std::future_status::timeout;bool refused=false;
        try { posted->discard_pending_events(); } catch(const std::logic_error &) { refused=true; }
        posted->error_gate->release();producer.join();fence.join();
        check(entered && waits && refused && !error && posted->errors.size()==1,"native fence includes synchronous producer onError, even without a started worker");
    }
    auto loop=std::make_shared<Loop>();loop->start_gate=std::make_shared<Gate>();std::exception_ptr startup_error;
    std::thread starter([&] { try { loop->start(); } catch(...) { startup_error=std::current_exception(); } });const bool entered=loop->start_gate->wait();loop->stop();std::promise<void> done;auto future=done.get_future();std::thread fence([&] { loop->await_termination();done.set_value(); });
    const bool waits=future.wait_for(20ms)==std::future_status::timeout;loop->start_gate->release();starter.join();fence.join();check(entered && waits && !startup_error && !loop->is_active() && loop->stops==1,"native fence includes admitted onStart before worker publication");
    loop=std::make_shared<Loop>();loop->receive_gate=std::make_shared<Gate>();loop->wake_receive=true;loop->start();loop->post(1);const bool receiving=loop->receive_gate->wait();loop->stop();loop->await_termination();check(receiving && !loop->is_active(),"cooperative interrupt wakes host blocking operation, no forced C++ thread termination");
}
struct Payload { int value; };
void queue_lifetime() {
    // Queue both objects before dispatching stop: a first-event gate is installed
    // via a payload-free test control subclass below, not by inspecting a queue.
    class QueueLoop final : public lemo::util::EventLoop<std::shared_ptr<Payload>> {
    public:
        QueueLoop() : EventLoop("queued-reference") {}
        Gate first,after_stop;std::atomic<int> visits{0};
    protected:
        void on_receive(std::shared_ptr<Payload>) override { ++visits;first.park();stop();after_stop.park(); }
        void on_error(std::exception_ptr error) override { std::rethrow_exception(error); }
    };
    auto queued=std::make_shared<QueueLoop>();queued->start();queued->post(std::make_shared<Payload>(Payload{1}));const bool entered=queued->first.wait();
    auto payload=std::make_shared<Payload>(Payload{2});std::weak_ptr<Payload> weak=payload;queued->post(std::move(payload));queued->first.release();const bool stopping=queued->after_stop.wait();
    bool refused=false;try { queued->discard_pending_events(); } catch(const std::logic_error &) { refused=true; }const bool retained=!weak.expired();queued->after_stop.release();queued->stop();queued->await_termination();const auto count=queued->discard_pending_events();
    check(entered && stopping && refused && retained && count==1 && weak.expired() && queued->visits==1,"queued reference survives source stop; only native post-termination release destroys it without dispatch");
}
}

TEST(EventLoop, OrderedAndParallel) {
    ordered_and_parallel();
}

TEST(EventLoop, ErrorsAndSelfStop) {
    errors_and_self_stop();
}

TEST(EventLoop, NativeFences) {
    native_fences();
}

TEST(EventLoop, QueueLifetime) {
    queue_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
