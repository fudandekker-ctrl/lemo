#pragma once
#include "lemo/common/query_partitions.h"
#include "pg_gateway_runtime.hpp"

namespace lemo::pg_detail {
inline std::atomic<unsigned> active_sessions{0};
template<class Client> struct BasicSession {
    Client client;StatementPlan statement;NativeQuery &plan;std::string principal,id,operation=token(),cursor=token();
    uint32_t partitions;ResultLimits limits;LogicalSchema schema;ResultBatch batch;
    std::mutex mutex;std::condition_variable wake;std::atomic<bool> stopping{false};
    CancellationSource cancellation;
    bool pg_receipt=false, retained=false;
    uint32_t retain_ms=0;
    bool ready=false,want=true,opened=false;int failed=0;LemoPgError failure{};
    RpcCompletion completion;
    std::string trace_parent=new_rpc_trace_parent(current_rpc_trace_parent());
    std::thread thread;uint64_t sequence=0,affected=0;

    BasicSession(std::string endpoint,std::string wire,std::string role,uint32_t count,ResultLimits bounds,std::string write_operation={},uint32_t retention=0)
        :client(Endpoint::parse(endpoint),rpc_timeout()),statement(decode_statement(wire)),plan(statement.query),principal(std::move(role)),partitions(count),limits(bounds),retain_ms(retention){
        limits.validate();require(valid_query_partitions(partitions) && !principal.empty() && principal.size()<=256,"invalid session options");
        if (!write_operation.empty()) {
            require(statement.insert_target.has_value(), "operation identity requires an INSERT target");
            operation = std::move(write_operation);
            pg_receipt = true;
        }
        if(!statement.insert_target)schema=statement_query_schema(plan);
        if(active_sessions.load()>=32)throw GatewayError("54000","too many active business Portals");
        HelperSignalMask mask;thread=std::thread([this]{RpcTraceContext trace_context(trace_parent);run();});++active_sessions;
    }
    ~BasicSession(){{std::lock_guard<std::mutex> lock(mutex);stopping=true;}cancellation.cancel();wake.notify_all();if(thread.joinable())thread.join();--active_sessions;}
    int poll(LemoPgError *out) {
        std::lock_guard<std::mutex> lock(mutex);
        if(failed){if(out)*out=failure;return -1;}
        if(!ready)completion.reset();
        return ready?1:0;
    }
    void next() {
        {std::lock_guard<std::mutex> lock(mutex);completion.reset();ready=false;batch=ResultBatch{};want=true;}
        wake.notify_all();
    }
    int cell(uint32_t row,uint32_t col,const char **value,uint32_t *bytes) const {
        if(!value || !bytes)return -1;
        if(row>=batch.rows.size() || col>=batch.columns)return -1;
        const auto &item=batch.rows[row][col];
        if(!item){*value=nullptr;*bytes=0;return 0;}
        *value=item->data();*bytes=item->size();return 1;
    }
    template<class Action> auto call(Action action) -> decltype(action()) {
        if(stopping)throw GatewayError("57014","query cancelled");
        std::exception_ptr last;
        for(int i=0;i<2;++i){if(stopping)throw GatewayError("57014","query cancelled");try{return action();}catch(const NetworkError &){last=std::current_exception();}}
        std::rethrow_exception(last);
    }
    void refresh(){
        std::vector<std::string> names;
        if(const auto *relations=bound_relations(plan)){for(const auto &r:*relations)if(std::find(names.begin(),names.end(),r.table)==names.end())names.push_back(r.table);}
        if(statement.insert_target && std::find(names.begin(),names.end(),statement.insert_target->source_name)==names.end())names.push_back(statement.insert_target->source_name);
        if(names.empty()) {
            require((!plan.native_analysis_only && plan.relational && plan.relational->relations.empty()),
                "source-less plan requires owned literal/empty relation");
            return; // Submission still checks the principal; there is no source to refresh.
        }
        auto bindings=call([&]{return client.read_context(principal,names);});
        require(bindings.size()==names.size(),"read context count mismatch");std::map<std::string,SourceBinding> fixed;
        for(size_t i=0;i<names.size();++i){auto seed=std::move(bindings[i]);require(seed.source_name==names[i],"read context source mismatch");fixed.emplace(names[i],std::move(seed));}
        auto bind=[&](const std::string &name,const LogicalSchema &expected,std::optional<SourceSnapshot> &snapshot){
            const auto &seed=fixed.at(name);require(seed.source_schema==expected,"business Schema changed; reprepare the statement after refreshing its foreign table mapping");
            require(!snapshot || (seed.snapshot && snapshot->table_id==seed.snapshot->table_id),"source table identity changed; rebind and reprepare");snapshot=seed.snapshot;
        };
        if(auto *relations=bound_relations(plan))for(auto &r:*relations)bind(r.table,r.definition.schema,r.definition.snapshot);
        if(statement.insert_target)bind(statement.insert_target->source_name,statement.insert_target->source_schema,statement.insert_target->snapshot);
    }
    QueryStatus status(bool wait_terminal=false) {
        // QueryStatus is an idempotent observation/renewal of this identity.
        // A missed response says nothing about the remote execution outcome.
        // Bound consecutive communication failure independently of SQL runtime;
        // only the master can accept renewal or declare an expired consumer.
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        auto backoff=std::chrono::milliseconds(50);
        std::string last_transport_error;
        for(;;) {
            if(stopping)throw GatewayError("57014","query cancelled");
            const auto remaining=std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline-std::chrono::steady_clock::now()).count();
            if(remaining<=0)throw NetworkError("QueryStatus unavailable for 10000ms; execution status unknown; last transport error: "+last_transport_error);
            try {
                Client probe(client.endpoint(),static_cast<int>(std::min<int64_t>(client.timeout_ms(),remaining)));
                auto s=wait_terminal?probe.wait_query(id,static_cast<uint32_t>(std::min(1000,std::max(1,probe.timeout_ms()/2))),
                    CancellationContext{}.with(cancellation.token())):probe.query_status(id,CancellationContext{}.with(cancellation.token()));
                require(s.id==id,"query status identity");
                if(s.state=="failed" || s.state=="cancelled")
                    throw GatewayError(s.sqlstate,s.message.empty()?"remote query cancelled":s.message);
                return s;
            } catch(const NetworkError &error) {
                last_transport_error=std::string(error.what()).substr(0,1024);
                // Retry this observation, not Submit, OpenResult or FetchBatch.
            } catch(const WorkerBusy &error) {
                last_transport_error=std::string(error.what()).substr(0,1024);
                // The master did not acquire its short registry critical section.
            }
            std::unique_lock<std::mutex> lock(mutex);
            const auto delay=std::min(backoff,std::chrono::duration_cast<std::chrono::milliseconds>(
                std::max(deadline-std::chrono::steady_clock::now(),std::chrono::steady_clock::duration::zero())));
            wake.wait_for(lock,delay,[this]{return bool(stopping);});
            backoff=std::min(backoff*2,std::chrono::milliseconds(250));
        }
    }
    using Clock = std::chrono::steady_clock;
    void renew_if_due(Clock::time_point &next_renewal) {
        if(Clock::now()<next_renewal)return;
        status();next_renewal=Clock::now()+std::chrono::seconds(1);
    }
    wire::FetchBatchResponse fetch_next(Clock::time_point &next_renewal) {
        // One Fetch stays in flight while this helper services lease deadlines.
        // Completion owns no PG state and is drained before local state exits.
        for(unsigned attempt=0;;++attempt) {
            bool done=false;
            CancellationSource stop;
            auto future=client.fetch_batch_async(id,cursor,sequence,
                CancellationContext{}.with(cancellation.token()).with(stop.token()),[this,&done] {
                    std::lock_guard<std::mutex> lock(mutex);done=true;wake.notify_all();
                });
            struct Drain {
                BasicSession &session;CancellationSource &stop;bool &done;
                ~Drain() {
                    stop.cancel();std::unique_lock<std::mutex> lock(session.mutex);
                    session.wake.wait(lock,[&] {return done;});
                }
            } drain{*this,stop,done};
            try {
                std::unique_lock<std::mutex> lock(mutex);
                while(!done) {
                    if(stopping)throw Cancelled();
                    wake.wait_until(lock,next_renewal,[&] {return done || bool(stopping);});
                    if(stopping)throw Cancelled();
                    lock.unlock();renew_if_due(next_renewal);lock.lock();
                }
                lock.unlock();
                if(stopping)throw Cancelled();
                return future.get();
            } catch(const NetworkError &) {if(attempt)throw;}
        }
    }
    void execute(){
        {lemo::StartupTrace timing("frontend","frontend.execution_refresh");refresh();}
        if(stopping)throw GatewayError("57014","query cancelled");
        {

            // Preserve master-assigned identity and non-replayed submission.
            const auto assigned=[&] { lemo::StartupTrace timing("frontend","frontend.submit");
                return statement.insert_target?client.submit_write(operation,partitions,principal,statement,pg_receipt):
                client.submit_plan(partitions,principal,plan,true); }();
            {std::lock_guard<std::mutex> lock(mutex);id=assigned;completion.notify();}

        }
        {

            while(status(true).state!="succeeded") {}
        }
        if(statement.insert_target){
            auto result=call([&]{return client.write_result(id);});
            const bool permits_empty_receipt = !statement.overwrite_partitions.empty() ||
                statement.overwrite_scope || statement.cow_delete ||
                (!statement.cow_update && statement.rewrite_files.empty());
            require(result.operation==operation && result.table_id==statement.insert_target->snapshot->table_id &&
                    (result.revision>statement.insert_target->snapshot->catalog_revision ||
                     (permits_empty_receipt && result.rows==0 &&
                      result.revision==statement.insert_target->snapshot->catalog_revision &&
                      result.metadata==statement.insert_target->snapshot->metadata_uri)),"INSERT confirmation mismatch");
            std::lock_guard<std::mutex> lock(mutex);affected=result.rows;batch.end=true;ready=true;completion.notify();return;
        }
        auto d=[&]{return call([&]{return client.open_result(id,cursor,limits);});}();
        require(result_schema_matches_binding(d.schema,schema) && d.limits.rows==limits.rows && d.limits.bytes==limits.bytes,"result descriptor mismatch");
        opened=true;
        auto next_renewal=Clock::now()+std::chrono::seconds(1);
        protobuf::ResultBatchDecoder decoder;
        bool pending_eof=false;
        for(;;) {
            renew_if_due(next_renewal);
            {
                std::unique_lock<std::mutex> lock(mutex);
                wake.wait_until(lock,next_renewal,[this] {return bool(stopping) || want;});
                if(stopping)break;
                if(!want)continue;
                want=false;
            }
            std::optional<ResultBatch> next;
            if (pending_eof) {
                next=ResultBatch{sequence,static_cast<uint32_t>(schema.size()),true,{}};
            }
            while (!next) {
                const auto response=fetch_next(next_renewal);
                require(response.batch().sequence()==sequence && response.batch().columns()==schema.size(),
                        "result batch identity/schema mismatch");
                next=decoder.consume(response.batch(), limits, schema.size());
                sequence=decoder.sequence();
            }
            // PG must convert and consume every final row before handing the
            // lease to Web. Wait for the Portal's next demand, without an RPC.
            if (retain_ms && next->end && !next->rows.empty()) {
                next->end=false;
                pending_eof=true;
            }
            if (retain_ms && next->end) client.close_result(id,cursor,retain_ms);
            {
                std::lock_guard<std::mutex> lock(mutex);
                if(stopping)throw Cancelled();
                retained=retain_ms && next->end;
                batch=std::move(*next);ready=true;completion.notify();
                if (retained) return;
            }
        }
    }

    void cleanup() noexcept {
        // A lost Submit response leaves no known query handle. Its consumer
        // lease owns cleanup; never submit again or invent a cancellation ID.
        if(id.empty() || retained)return;
        // Open requires authoritative success. After publishing validated EOF
        // the Master can only answer "terminal" to CancelQuery. The Portal may
        // still own rows, so keep close and release here at Session teardown.
        if (!opened || failed || !batch.end) {
            try { client.cancel_query(id); } catch (...) {}
        }
        if(opened)try{client.close_result(id,cursor);}catch(...){}
        for(int i=0;i<3;++i)try{client.release_query(id);break;}catch(...){}
    }
    void run() noexcept {
        LemoPgError result{};
        if(guard(&result,[&]()->void *{
            try{execute();}catch(const Cancelled &){throw GatewayError("57014","query cancelled");}catch(const NetworkError &e){if(statement.insert_target)throw GatewayError("08007",std::string("internal INSERT result unknown; operation=")+operation+"; "+e.what());throw;}
            return this;
        })==nullptr){std::lock_guard<std::mutex> lock(mutex);failure=result;failed=-1;completion.notify();}
        cleanup();

    }
};
using Session = BasicSession<ClusterClient>;
} // namespace lemo::pg_detail
