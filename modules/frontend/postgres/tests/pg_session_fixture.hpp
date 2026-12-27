#pragma once
#include "../src/pg_session.hpp"
#include <deque>
#include <poll.h>

namespace lemo::test::pg {
struct PendingFetch {
    std::promise<wire::FetchBatchResponse> promise;
    std::function<void()> completed;
    std::shared_ptr<void> subscription;
    std::atomic<bool> done{false};
    std::promise<void> cancelled;
    std::atomic<bool> cancellation_seen{false};
    bool defer_cancel_completion=false;
    void cancel() {
        if(!cancellation_seen.exchange(true))cancelled.set_value();
        if(!defer_cancel_completion)fail(std::make_exception_ptr(Cancelled()));
    }
    void fail(std::exception_ptr failure) {
        if(done.exchange(true))return;
        promise.set_exception(failure);completed();
    }
    void finish(const wire::FetchBatchResponse &value) {
        if(done.exchange(true))return;
        promise.set_value(value);completed();
    }
};
struct TransportState {
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<std::string> events;
    std::vector<uint64_t> sequences;
    std::vector<std::string> cursors;
    std::vector<SourceBinding> bindings;
    std::vector<std::string> requested_sources;
    std::optional<StatementPlan> submitted;
    std::string submitted_operation,submitted_principal;
    uint32_t submitted_partitions=0;
    std::exception_ptr submit_failure, status_failure, write_failure, cancel_failure, close_failure;
    std::deque<std::exception_ptr> status_steps;
    std::deque<QueryStatus> status_values;
    bool hold_terminal_status=false,release_terminal_status=false;
    bool defer_cancel_completion=false;
    bool receipt_mode=false;
    QueryStatus status{"query-1","succeeded","result",{}, {}};
    LogicalSchema schema;
    std::optional<ResultLimits> descriptor_limits;
    std::optional<WriteResult> write;
    unsigned read_failures=0, open_failures=0, release_failures=0;
    std::deque<std::shared_ptr<PendingFetch>> pending;
    void event(const std::string &name) {
        events.push_back(name);changed.notify_all();
    }
    std::shared_ptr<PendingFetch> fetch() {
        std::unique_lock<std::mutex> lock(mutex);
        if(!changed.wait_for(lock,std::chrono::seconds(5),[&]{return !pending.empty();}))
            throw std::runtime_error("Session did not request a batch");
        auto result=pending.front();pending.pop_front();return result;
    }
    void wait_event(const std::string &name) {
        std::unique_lock<std::mutex> lock(mutex);
        if(!changed.wait_for(lock,std::chrono::seconds(5),[&]{return std::find(events.begin(),events.end(),name)!=events.end();}))
            throw std::runtime_error("missing Session event: "+name);
    }
    unsigned count(const std::string &name) {
        std::lock_guard<std::mutex> lock(mutex);
        return std::count(events.begin(),events.end(),name);
    }
};
// Only the transport dependency is replaced. Session control flow is production.
struct ControlledClient {
    inline static std::mutex registry_mutex;
    inline static std::map<std::string,std::weak_ptr<TransportState>> registry;
    std::shared_ptr<TransportState> state;
    Endpoint address;
    int timeout;
    ControlledClient(Endpoint endpoint,int timeout_ms):address(std::move(endpoint)),timeout(timeout_ms) {
        std::lock_guard<std::mutex> lock(registry_mutex);
        const auto found=registry.find(address.str());
        if(found!=registry.end())state=found->second.lock();
        if(!state)throw std::runtime_error("missing controlled transport scope");
    }
    Endpoint endpoint() const {return address;}
    int timeout_ms() const {return timeout;}
    std::vector<SourceBinding> read_context(const std::string &,const std::vector<std::string> &sources) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("read");state->requested_sources=sources;
        if(state->read_failures){--state->read_failures;throw NetworkError("read response lost");}
        return state->bindings;
    }
    std::string submit_plan(uint32_t partitions,const std::string &principal,const NativeQuery &query,bool cursor) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("submit");
        state->submitted_partitions=partitions;state->submitted_principal=principal;
        state->submitted=StatementPlan{query,{}};
        if(!cursor)throw std::runtime_error("Session omitted cursor mode");
        if(state->submit_failure)std::rethrow_exception(state->submit_failure);
        return "query-1";
    }
    std::string submit_write(const std::string &operation,uint32_t partitions,const std::string &principal,const StatementPlan &statement,bool receipt) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("submit");
        state->submitted_partitions=partitions;state->submitted_principal=principal;
        state->submitted=statement;state->submitted_operation=operation;state->receipt_mode=receipt;
        if(state->submit_failure)std::rethrow_exception(state->submit_failure);
        return "query-1";
    }
    QueryStatus query_status(const std::string &id,const CancellationContext &cancel={}) {
        cancel();std::unique_lock<std::mutex> lock(state->mutex);state->event("status:"+id);
        if(!state->status_steps.empty()) {
            auto failure=state->status_steps.front();state->status_steps.pop_front();
            if(failure)std::rethrow_exception(failure);
        }
        if(state->status_failure)std::rethrow_exception(state->status_failure);
        auto result=state->status;
        if(!state->status_values.empty()) {result=state->status_values.front();state->status_values.pop_front();}
        if(result.state=="succeeded" && state->hold_terminal_status) {
            state->event("terminal-held");
            auto subscription=cancel.subscribe([owner=state]{owner->changed.notify_all();});
            state->changed.wait(lock,[&]{cancel();return state->release_terminal_status;});
        }
        return result;
    }
    QueryStatus wait_query(const std::string &id,uint32_t,const CancellationContext &cancel) {
        return query_status(id,cancel);
    }
    ResultDescriptor open_result(const std::string &id,const std::string &cursor,const ResultLimits &limits) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("open:"+id);state->cursors.push_back(cursor);
        if(state->open_failures){--state->open_failures;throw NetworkError("open response lost");}
        return {cursor,state->schema,state->descriptor_limits.value_or(limits)};
    }
    std::future<wire::FetchBatchResponse> fetch_batch_async(const std::string &id,const std::string &cursor,
        uint64_t sequence,const CancellationContext &cancel,std::function<void()> completed) {
        auto pending=std::make_shared<PendingFetch>();pending->defer_cancel_completion=state->defer_cancel_completion;
        pending->completed=[owner=state,completed=std::move(completed)] {
            {std::lock_guard<std::mutex> lock(owner->mutex);owner->event("fetch-complete");}
            completed();
        };
        auto result=pending->promise.get_future();
        std::weak_ptr<PendingFetch> weak=pending;
        pending->subscription=cancel.subscribe([weak] {
            if(auto request=weak.lock())request->cancel();
        });
        std::lock_guard<std::mutex> lock(state->mutex);state->event("fetch:"+id);
        state->sequences.push_back(sequence);state->cursors.push_back(cursor);state->pending.push_back(pending);
        state->changed.notify_all();return result;
    }
    WriteResult write_result(const std::string &id) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("write:"+id);
        if(state->write_failure)std::rethrow_exception(state->write_failure);
        if(!state->write)throw std::runtime_error("missing write result fixture");
        return *state->write;
    }
    bool cancel_query(const std::string &id) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("cancel:"+id);
        if(state->cancel_failure)std::rethrow_exception(state->cancel_failure);return true;
    }
    void close_result(const std::string &id,const std::string &, uint32_t retain_ms = 0) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event((retain_ms ? "retain:" : "close:")+id);
        if(state->close_failure)std::rethrow_exception(state->close_failure);
    }
    void release_query(const std::string &id) {
        std::lock_guard<std::mutex> lock(state->mutex);state->event("release:"+id);
        if(state->release_failures){--state->release_failures;throw NetworkError("release response lost");}
    }
};
using Session=pg_detail::BasicSession<ControlledClient>;
struct TransportScope {
    std::shared_ptr<TransportState> state=std::make_shared<TransportState>();
    std::string endpoint;
    explicit TransportScope(uint16_t port=1):endpoint("127.0.0.1:"+std::to_string(port)) {
        std::lock_guard<std::mutex> lock(ControlledClient::registry_mutex);
        ControlledClient::registry[endpoint]=state;
    }
    ~TransportScope(){
        std::lock_guard<std::mutex> lock(ControlledClient::registry_mutex);
        ControlledClient::registry.erase(endpoint);
    }
};
inline int wait(Session &session,LemoPgError &error,std::chrono::seconds timeout=std::chrono::seconds(5)) {
    const auto deadline=std::chrono::steady_clock::now()+timeout;
    int status;
    while(!(status=session.poll(&error))) {
        if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("Session readiness timeout");
        pollfd event{session.completion.descriptors[0],POLLIN,0};::poll(&event,1,20);
    }
    return status;
}
inline NativeQuery literal_query() {
    LemoPgNativeBlock block{};LemoPgQuery input{};input.native_blocks=input.native_root=1;input.native_block=&block;
    LemoPgError error{};
    std::unique_ptr<void,decltype(&lemo_pg_plan_free)> plan(lemo_pg_adapt_native_query(&input,&error),lemo_pg_plan_free);
    if(!plan)throw std::runtime_error(error.message);
    return decode_native_query(lemo_pg_plan_wire(plan.get()));
}
inline wire::FetchBatchResponse batch(uint64_t sequence,uint32_t columns,bool end) {
    wire::FetchBatchResponse response;response.set_sequence(sequence);
    auto *value=response.mutable_batch();value->set_sequence(sequence);value->set_columns(columns);value->set_end(end);
    if(!end) {
        auto *row=value->add_rows();
        for(uint32_t column=0;column<columns;++column)row->add_cells()->set_value("1");
    }
    return response;
}
} // namespace lemo::test::pg
