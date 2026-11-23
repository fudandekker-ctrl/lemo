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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: core/src/main/scala/org/apache/spark/util/EventLoop.scala.
#pragma once
#include <atomic>
#include <condition_variable>
#include <deque>
#include <exception>
#include <iostream>
#include <memory>
#include "cspark/rdd/thread_interruption.hpp"
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
namespace cspark::util {
template<class E> class EventLoop : public std::enable_shared_from_this<EventLoop<E>> {
    static_assert(std::is_nothrow_move_constructible_v<E>,"EventLoop events must move without throwing; use shared_ptr for reference payloads");
    struct ThreadState {
        std::mutex lock;
        std::condition_variable changed;
        bool starting=false,started=false,published=false,exited=false,joining=false,joined=false,stopping=false;
        std::thread::id starter,worker_id,stopper;
        std::thread worker;
        std::exception_ptr uncaught,stop_error;
        size_t active_posts=0;
        std::unordered_map<std::thread::id,size_t> posters;
        ~ThreadState() {
            // Normally the native owner explicitly awaits termination. If the
            // final execution reference dies on its own finished worker, there
            // is no caller left to join; release only that native thread handle.
            if (worker.joinable()) {
                if (worker.get_id()==std::this_thread::get_id()) worker.detach();
                else worker.join();
            }
        }
    };
    struct PostGuard {
        const std::shared_ptr<ThreadState> state;
        const std::thread::id caller=std::this_thread::get_id();
        bool active=false;
        PostGuard(std::shared_ptr<ThreadState> value,const std::atomic<bool> &stopped) : state(std::move(value)) {
            std::lock_guard<std::mutex> guard(state->lock);
            if (stopped.load()) return;
            auto [it,inserted]=state->posters.try_emplace(caller,0);(void)inserted;
            ++it->second;++state->active_posts;active=true;
        }
        ~PostGuard() {
            if (!active) return;
            {
                std::lock_guard<std::mutex> guard(state->lock);auto it=state->posters.find(caller);
                if (--it->second==0) state->posters.erase(it);
                --state->active_posts;
            }
            state->changed.notify_all();
        }
    };
public:
    explicit EventLoop(std::string name) : name_(std::move(name)) {}
    virtual ~EventLoop() = default;
    EventLoop(const EventLoop &)=delete;
    EventLoop &operator=(const EventLoop &)=delete;
    void start() {
        if (stopped_.load()) throw std::logic_error(name_+" has already been stopped");
        auto self=this->shared_from_this();
        const auto state=state_;
        {
            std::lock_guard<std::mutex> guard(state->lock);
            if (stopped_.load()) throw std::logic_error(name_+" has already been stopped");
            if (state->starting || state->started) throw std::logic_error(name_+" has already been started");
            state->starting=true;state->starter=std::this_thread::get_id();
        }
        try {
            on_start();
            std::unique_lock<std::mutex> guard(state->lock);
            state->worker=std::thread([self=std::move(self),state]() mutable {
                {
                    std::unique_lock<std::mutex> lock(state->lock);
                    state->changed.wait(lock,[&] { return state->published; });
                }
                self->run();
                self.reset(); // No access to the loop after publishing exit.
                {
                    std::lock_guard<std::mutex> lock(state->lock);state->exited=true;
                }
                state->changed.notify_all();
            });
            state->worker_id=state->worker.get_id();state->started=true;state->published=true;state->starting=false;state->starter={};
            guard.unlock();state->changed.notify_all();
        } catch (...) {
            {
                std::lock_guard<std::mutex> guard(state->lock);state->starting=false;state->starter={};
            }
            state->changed.notify_all();throw;
        }
    }
    void stop() {
        const auto state=state_;
        {
            std::lock_guard<std::mutex> guard(state->lock);
            if (stopped_.exchange(true)) return;
            state->stopping=true;state->stopper=std::this_thread::get_id();
        }
        std::exception_ptr error;
        try {
            // Pair notification with the waiter mutex: an atomic stop flag
            // alone does not close the predicate-to-wait lost-wakeup window.
            { std::lock_guard<std::mutex> guard(queue_lock_); }
            queue_changed_.notify_all();
            // Explicit hook for a host's cooperative blocking operation. The
            // source onReceive contract normally requires non-blocking work.
            interrupt_event_thread();
            join_published_thread();
            on_stop();
        } catch (...) { error=std::current_exception(); }
        {
            std::lock_guard<std::mutex> guard(state->lock);
            state->stop_error=error;state->stopping=false;state->stopper={};
        }
        state->changed.notify_all();
        if (error) std::rethrow_exception(error);
    }
    void post(E event) {
        PostGuard invocation(state_,stopped_);
        if (!invocation.active) return;
        std::optional<E> payload(std::in_place,std::move(event));
        if (!is_active()) {
            on_error(std::make_exception_ptr(std::logic_error(name_+" has already been stopped accidentally.")));
            return;
        }
        {
            std::lock_guard<std::mutex> guard(queue_lock_);
            if (stopped_.load()) return;
            queue_.push_back(std::move(*payload));
        }
        queue_changed_.notify_one();
    }
    bool is_active() const {
        std::lock_guard<std::mutex> guard(state_->lock);return state_->started && !state_->exited;
    }
    // Native teardown boundary, separate from source stop/onStop semantics.
    // Fences start publication and admitted post/onError calls too. No owned
    // callback may wait on itself; external RPC/future work needs its own fence.
    void await_termination() {
        if (!stopped_.load()) throw std::logic_error("EventLoop termination requires stop");
        const auto state=state_;
        {
            std::unique_lock<std::mutex> guard(state->lock);
            if ((state->starting && state->starter==std::this_thread::get_id()) ||
                (state->started && !state->exited && state->worker_id==std::this_thread::get_id()) ||
                (state->stopping && state->stopper==std::this_thread::get_id()) ||
                state->posters.count(std::this_thread::get_id()))
                throw std::logic_error("EventLoop cannot await its own start/event thread");
            state->changed.wait(guard,[&] { return !state->starting; });
        }
        join_published_thread();
        std::exception_ptr error;
        {
            std::unique_lock<std::mutex> guard(state->lock);
            state->changed.wait(guard,[&] { return !state->stopping && state->active_posts==0; });
            error=state->stop_error;
        }
        if (error) std::rethrow_exception(error);
    }
    // Source stop leaves the unconsumed queue intact. The native scheduler may
    // drop its event references only after the separate termination fence.
    size_t discard_pending_events() {
        if (!stopped_.load()) throw std::logic_error("EventLoop queue release requires stop");
        {
            std::lock_guard<std::mutex> guard(state_->lock);
            if (state_->starting || state_->stopping || state_->active_posts || (state_->started && !state_->joined))
                throw std::logic_error("EventLoop queue release requires termination fence");
        }
        std::deque<E> released;
        {
            std::lock_guard<std::mutex> guard(queue_lock_);released.swap(queue_);
        }
        return released.size(); // Destruction outside the queue lock.
    }
    std::exception_ptr uncaught_error() const {
        std::lock_guard<std::mutex> guard(state_->lock);return state_->uncaught;
    }
protected:
    virtual void on_start() {}
    virtual void on_stop() {}
    virtual void on_receive(E) = 0;
    virtual void on_error(std::exception_ptr) = 0;
    virtual void interrupt_event_thread() {}
    // Native exception classification for Scala NonFatal. JVM-only categories
    // remain a host mapping responsibility, not a reason to swallow failures.
    virtual bool is_non_fatal(std::exception_ptr error) const noexcept {
        try { std::rethrow_exception(error); }
        catch (const EventLoopInterrupted &) { return false; }
        catch (const std::bad_alloc &) { return false; }
        catch (const std::exception &) { return true; }
        catch (...) { return false; }
    }
    virtual void log_error(std::exception_ptr error) const {
        std::cerr<<"Unexpected error in "<<name_<<": ";
        try { std::rethrow_exception(error); }
        catch (const std::exception &value) { std::cerr<<value.what()<<'\n'; }
        catch (...) { std::cerr<<"non-standard C++ exception\n"; }
    }
private:
    void join_published_thread() {
        const auto state=state_;std::thread worker;
        {
            std::unique_lock<std::mutex> guard(state->lock);
            if (!state->started || (!state->exited && state->worker_id==std::this_thread::get_id())) return;
            state->changed.wait(guard,[&] { return !state->joining; });
            if (state->joined) return;
            state->joining=true;worker=std::move(state->worker);
        }
        try { worker.join(); }
        catch (...) {
            {
                std::lock_guard<std::mutex> guard(state->lock);state->worker=std::move(worker);state->joining=false;
            }
            state->changed.notify_all();throw;
        }
        {
            std::lock_guard<std::mutex> guard(state->lock);state->joined=true;state->joining=false;
        }
        state->changed.notify_all();
    }
    void record_uncaught(std::exception_ptr error) noexcept {
        std::lock_guard<std::mutex> guard(state_->lock);if (!state_->uncaught) state_->uncaught=std::move(error);
    }
    void run() noexcept {
        try {
            try {
                while (!stopped_.load()) {
                    std::optional<E> event;
                    {
                        std::unique_lock<std::mutex> guard(queue_lock_);
                        queue_changed_.wait(guard,[&] { return stopped_.load() || !queue_.empty(); });
                        if (stopped_.load()) break;
                        event.emplace(std::move(queue_.front()));queue_.pop_front();
                    }
                    try { on_receive(std::move(*event)); }
                    catch (...) {
                        const auto error=std::current_exception();if (!is_non_fatal(error)) std::rethrow_exception(error);
                        try { on_error(error); }
                        catch (...) {
                            const auto secondary=std::current_exception();if (!is_non_fatal(secondary)) std::rethrow_exception(secondary);
                            log_error(secondary);
                        }
                    }
                }
            } catch (const EventLoopInterrupted &) { return; }
            catch (...) {
                const auto error=std::current_exception();
                if (!is_non_fatal(error)) record_uncaught(error);
                log_error(error);
            }
        } catch (...) {
            // No C++ exception may escape std::thread and terminate the process.
            // A failing logging adapter is observable as thread failure as well.
            record_uncaught(std::current_exception());
        }
    }
    const std::string name_;
    const std::shared_ptr<ThreadState> state_=std::make_shared<ThreadState>();
    std::atomic<bool> stopped_{false};
    std::mutex queue_lock_;
    std::condition_variable queue_changed_;
    std::deque<E> queue_;
};
}
