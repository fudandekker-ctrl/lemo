#pragma once
#include "cspark/master/task_scheduler.hpp"
#include "cspark/worker/client.hpp"

namespace cspark::test {
// Blocking fault gates belong to test Workers. Production has one async Backend contract.
class SchedulerBackendFixture : public SchedulerBackend {
public:
    virtual void submit(size_t, const RemoteTask &) = 0;
    virtual RemoteStatus status(size_t, const TaskIdentity &) = 0;
    virtual void cancel(size_t, const TaskIdentity &) = 0;
    std::future<int> submit_async(size_t worker, const RemoteTask &task,
        std::function<std::shared_ptr<void>()> acquire, std::function<void()> done) override {
        return enqueue([this,worker,task,acquire] {
            bool unknown=false;
            for(int attempt=0;attempt<2;++attempt) {
                try {
                    auto lease=acquire();
                    if(!lease)return unknown?2:1;
                    submit(worker,task);return 0;
                } catch(const WorkerBusy &) {return unknown?2:1;}
                catch(const NetworkError &) {unknown=true;}
            }
            return 2;
        },std::move(done));
    }
    std::future<RemoteStatus> status_async(size_t worker,const TaskIdentity &id,
        std::function<void()> done) override {
        return enqueue([this,worker,id]{return status(worker,id);},std::move(done));
    }
    std::future<RemoteStatus> retire_async(size_t worker,const TaskIdentity &id,bool fetch,
        std::function<void()> done) override {
        return enqueue([this,worker,id,fetch]{
            cancel(worker,id);
            return fetch?status(worker,id):RemoteStatus{"queued",0,{},{},{}};
        },std::move(done));
    }
private:
    template<class Action> auto enqueue(Action action,std::function<void()> done)
        -> std::future<decltype(action())> {
        auto work=io_.submit(std::move(action),std::move(done));
        if(!work)throw WorkerBusy("test Worker I/O queue full");
        return std::move(*work);
    }
    AsyncWorkPool io_{8};
};
// Legacy control fixtures use bounded observation; production DAG blocks in
// wait_events. Keep their original observation budget outside production code.
inline std::vector<TaskSetEvent> observe_scheduler(TaskSchedulerQuery &query) {
    auto events = query.poll();
    if (!events.empty()) return events;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    return query.poll();
}
inline NetworkSchedulingCallbacks with_dispatch(NetworkSchedulingCallbacks callbacks) {
    if(!callbacks.acquire_dispatch)callbacks.acquire_dispatch=[check=callbacks.check_cancelled] {
        if(check)check();
        return std::make_shared<int>(1);
    };
    return callbacks;
}
} // namespace cspark::test
