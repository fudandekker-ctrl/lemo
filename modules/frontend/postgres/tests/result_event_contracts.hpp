#include "lemo/common/wire_namespace.hpp"
// Real RPC gates verify event delivery independently of helper wakeup counts.
class ResultEventService final : public wire::Cluster::Service {
public:
    ResultEventService(SourceBinding binding,LogicalSchema schema):binding_(std::move(binding)),schema_(std::move(schema)) {
        grpc::ServerBuilder builder;int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(this);server_=builder.BuildAndStart();check(bool(server_),"result event fixture start");
        endpoint_={"127.0.0.1",static_cast<uint16_t>(port)};
    }
    ~ResultEventService(){release_query=true;release_fetch=true;server_->Shutdown();server_->Wait();}
    Endpoint endpoint() const {return endpoint_;}
    std::atomic<bool> release_query{false},release_fetch{false};
    std::atomic<unsigned> waits{0},fetches{0},statuses{0},cancelled{0},submits{0},closes{0};
    grpc::Status ReadContext(grpc::ServerContext *,const wire::ReadContextRequest *,wire::ReadContextResponse *out) override {
        *out->add_bindings()=protobuf::to_wire(binding_);return grpc::Status::OK;
    }
    grpc::Status SubmitCursorPlan(grpc::ServerContext *,const wire::SubmitPlanRequest *,wire::QuerySubmission *out) override {
        ++submits;out->set_query_id("q-result-events");return grpc::Status::OK;
    }
    grpc::Status WaitQuery(grpc::ServerContext *context,const wire::WaitQueryRequest *,wire::QueryStatus *out) override {
        ++waits;
        while(!release_query && !context->IsCancelled())std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if(context->IsCancelled()){++cancelled;return grpc::Status::CANCELLED;}
        out->set_id("q-result-events");out->set_state("succeeded");out->set_phase("result");return grpc::Status::OK;
    }
    grpc::Status QueryStatus(grpc::ServerContext *,const wire::QueryId *,wire::QueryStatus *out) override {
        ++statuses;out->set_id("q-result-events");out->set_state("succeeded");out->set_phase("result");return grpc::Status::OK;
    }
    grpc::Status OpenResult(grpc::ServerContext *,const wire::OpenResultRequest *in,wire::ResultDescriptor *out) override {
        *out=protobuf::to_wire(ResultDescriptor{"result-events",schema_,{in->limits().rows(),in->limits().bytes()}});return grpc::Status::OK;
    }
    grpc::Status FetchBatch(grpc::ServerContext *context,const wire::FetchBatchRequest *in,wire::FetchBatchResponse *out) override {
        ++fetches;
        while(!release_fetch && !context->IsCancelled())std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if(context->IsCancelled()){++cancelled;return grpc::Status::CANCELLED;}
        ResultBatch batch;batch.sequence=in->sequence();batch.columns=schema_.size();batch.end=in->sequence()!=0;
        if(!batch.end)batch.rows={{{"1"},{"2"}}};
        out->set_sequence(in->sequence());*out->mutable_batch()=protobuf::to_wire(batch);return grpc::Status::OK;
    }
    grpc::Status CancelQuery(grpc::ServerContext *,const wire::QueryId *,wire::Ack *out) override {
        out->set_state("terminal");return grpc::Status::OK;
    }
    grpc::Status CloseResult(grpc::ServerContext *,const wire::CloseResultRequest *,wire::Ack *out) override {
        ++closes;out->set_state("closed");return grpc::Status::OK;
    }
    grpc::Status ReleaseQuery(grpc::ServerContext *,const wire::QueryId *,wire::Ack *out) override {
        out->set_state("released");return grpc::Status::OK;
    }
private:
    SourceBinding binding_;LogicalSchema schema_;Endpoint endpoint_;std::unique_ptr<grpc::Server> server_;
};
void verify_result_events(const NativeQuery &plan,const fs::path &file) {
    using namespace std::chrono_literals;
    const auto previous=getenv("LEMO_FRONTEND_PG_RPC_TIMEOUT_MS");
    const std::optional<std::string> saved=previous?std::optional<std::string>(previous):std::nullopt;
    setenv("LEMO_FRONTEND_PG_RPC_TIMEOUT_MS","10000",1);
    struct Reset {
        std::optional<std::string> saved;
        ~Reset(){if(saved)setenv("LEMO_FRONTEND_PG_RPC_TIMEOUT_MS",saved->c_str(),1);else unsetenv("LEMO_FRONTEND_PG_RPC_TIMEOUT_MS");}
    } reset{saved};
    const auto await=[](const auto &predicate) {
        const auto until=std::chrono::steady_clock::now()+5s;
        while(!predicate()){check(std::chrono::steady_clock::now()<until,"result event fixture gate expired");std::this_thread::sleep_for(1ms);}
    };
    for(unsigned mode=0;mode<3;++mode) {
        ResultEventService service(source_binding("orders",TableDefinition({file},raw_schema())),raw_schema());
        LemoPgError error{};const auto endpoint=service.endpoint().str(),wire=encode_native_query(plan);
        Session session(lemo_pg_session_start(endpoint.c_str(),wire.c_str(),"reader",2,3,256,&error),lemo_pg_session_free);
        check(bool(session),error.message);
        pollfd assigned{lemo_pg_session_wait_fd(session.get()),POLLIN,0};
        check(::poll(&assigned,1,5000)==1,"Query ID assignment did not notify PG");
        check(lemo_pg_session_poll(session.get(),&error)==0 && lemo_pg_session_query_id(session.get()),"assignment notification became a ready batch");
        check(::poll(&assigned,1,80)==0,"assignment pipe stayed readable or helper polled PG");
        if(mode!=2)service.release_query=true;
        await([&]{return mode==2?service.waits>0:service.fetches>0;});
        if(mode) {
            const auto begin=std::chrono::steady_clock::now();session.reset();
            check(std::chrono::steady_clock::now()-begin<2s,"Session close waited for a 10s RPC deadline");
            await([&]{return service.cancelled>0;});
            check(service.submits==1 && service.fetches==(mode==1?1u:0u),"close retried submission or fetch");
            continue;
        }
        await([&]{return service.statuses>=2;});
        check(service.fetches==1 && lemo_pg_session_poll(session.get(),&error)==0,"pending fetch blocked renewals or produced a batch");
        service.release_fetch=true;check(wait(session.get(),error)==1,error.message);
        check(lemo_pg_session_rows(session.get())==1 && !lemo_pg_session_end(session.get()),"first batch changed");
        const auto before=service.statuses.load();await([&]{return service.statuses>=before+2;});
        check(service.fetches==1,"backpressured Portal speculatively fetched another batch");
        lemo_pg_session_next(session.get());check(wait(session.get(),error)==1 && lemo_pg_session_end(session.get()),"next demand did not deliver EOF");
        session.reset();check(service.fetches==2 && service.submits==1 && service.closes==1,"result lifecycle counts differ");
    }
    std::cout<<"PASS result events: assignment, long fetch renewal, backpressure, demand, EOF and active RPC cancellation\n";
}
