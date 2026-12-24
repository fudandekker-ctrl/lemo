#include "lemo/common/wire_namespace.hpp"
// Real gRPC faults, confined to the test endpoint. No master failure hooks.
class StatusRetryService final : public wire::Cluster::Service {
public:
    enum class Mode { Recover, RemoteFailure, Cancel, Unavailable, SubmitUnknown };
    StatusRetryService(SourceBinding binding, LogicalSchema schema, Mode mode)
        : binding_(std::move(binding)), schema_(std::move(schema)), mode_(mode) {
        grpc::ServerBuilder builder;int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(this);server_=builder.BuildAndStart();
        check(bool(server_) && port>0,"retry fixture did not listen");endpoint_={"127.0.0.1",static_cast<uint16_t>(port)};
    }
    ~StatusRetryService() {server_->Shutdown();server_->Wait();}
    Endpoint endpoint() const {return endpoint_;}
    std::atomic<unsigned> statuses{0},waits{0},submissions{0},cancels{0},wrong_identity{0};
    std::atomic<bool> terminal_sent{false},cancel_before_terminal{false};
    grpc::Status ReadContext(grpc::ServerContext *,const wire::ReadContextRequest *,wire::ReadContextResponse *out) override {
        *out->add_bindings()=protobuf::to_wire(binding_);return grpc::Status::OK;
    }
    grpc::Status SubmitCursorPlan(grpc::ServerContext *,const wire::SubmitPlanRequest *in,wire::QuerySubmission *out) override {
        std::lock_guard<std::mutex> lock(identity_mutex_);++submissions;id_="q-status-fixture-"+std::to_string(submissions.load());out->set_query_id(id_);
        if(mode_==Mode::SubmitUnknown)return {grpc::StatusCode::UNAVAILABLE,"submission response lost"};
        return grpc::Status::OK;
    }
    grpc::Status WaitQuery(grpc::ServerContext *context,const wire::WaitQueryRequest *in,wire::QueryStatus *out) override {
        ++waits;
        if(!in->wait_ms() || in->wait_ms()>1000)return {grpc::StatusCode::INVALID_ARGUMENT,"invalid wait window"};
        wire::QueryId id;id.set_request_id(in->request_id());return QueryStatus(context,&id,out);
    }
    grpc::Status QueryStatus(grpc::ServerContext *context,const wire::QueryId *in,wire::QueryStatus *out) override {
        std::string id;{std::lock_guard<std::mutex> lock(identity_mutex_);id=id_;}
        if(in->request_id()!=id)++wrong_identity;
        const auto attempt=++statuses;
        if(mode_==Mode::Unavailable)return {grpc::StatusCode::UNAVAILABLE,"test status endpoint unavailable"};
        if(mode_==Mode::Cancel || attempt==3 || attempt==4)
            return {grpc::StatusCode::RESOURCE_EXHAUSTED,"query status registry busy"};
        if(attempt<=2) {
            // Make the actual client deadline expire, rather than inventing a
            // master terminal error or sleeping in the production server.
            while(!context->IsCancelled())std::this_thread::sleep_for(std::chrono::milliseconds(2));
            return {grpc::StatusCode::CANCELLED,"test status response delayed"};
        }
        terminal_sent=true;out->set_id(id);out->set_phase("result");
        out->set_state(mode_==Mode::RemoteFailure?"failed":"succeeded");
        if(mode_==Mode::RemoteFailure){out->set_sqlstate("22012");out->set_message("authoritative query failure");}
        return grpc::Status::OK;
    }
    grpc::Status OpenResult(grpc::ServerContext *,const wire::OpenResultRequest *in,wire::ResultDescriptor *out) override {
        *out=protobuf::to_wire(ResultDescriptor{"retry-result",schema_,{in->limits().rows(),in->limits().bytes()}});return grpc::Status::OK;
    }
    grpc::Status FetchBatch(grpc::ServerContext *,const wire::FetchBatchRequest *in,wire::FetchBatchResponse *out) override {
        out->set_sequence(in->sequence());auto *batch=out->mutable_batch();batch->set_sequence(in->sequence());batch->set_columns(schema_.size());batch->set_end(true);return grpc::Status::OK;
    }
    grpc::Status CancelQuery(grpc::ServerContext *,const wire::QueryId *,wire::Ack *out) override {
        ++cancels;if(!terminal_sent)cancel_before_terminal=true;out->set_state("accepted");return grpc::Status::OK;
    }
    grpc::Status ReleaseQuery(grpc::ServerContext *,const wire::QueryId *,wire::Ack *out) override {out->set_state("released");return grpc::Status::OK;}
    grpc::Status CloseResult(grpc::ServerContext *,const wire::CloseResultRequest *,wire::Ack *out) override {out->set_state("closed");return grpc::Status::OK;}
private:
    SourceBinding binding_;LogicalSchema schema_;Mode mode_;Endpoint endpoint_;std::mutex identity_mutex_;std::string id_;std::unique_ptr<grpc::Server> server_;
};
void verify_status_retry(const NativeQuery &query,const fs::path &file) {
    const auto wire=encode_native_query(query);
    for(const auto mode:{StatusRetryService::Mode::Recover,StatusRetryService::Mode::RemoteFailure,
                         StatusRetryService::Mode::Cancel,StatusRetryService::Mode::Unavailable,StatusRetryService::Mode::SubmitUnknown}) {
        StatusRetryService fixture(source_binding("orders",TableDefinition({file},raw_schema())),statement_query_schema(query),mode);
        LemoPgError error{};const auto endpoint=fixture.endpoint().str();
        Session session(lemo_pg_session_start(endpoint.c_str(),wire.c_str(),"reader",2,3,256,&error),lemo_pg_session_free);
        check(bool(session),error.message);
        if(mode==StatusRetryService::Mode::SubmitUnknown) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            int state=0;while(!(state=lemo_pg_session_poll(session.get(),&error))) {
                check(std::chrono::steady_clock::now()<deadline,"unknown submission deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            check(state==-1 && !strcmp(error.sqlstate,"08006"),"unknown submission reported success");
            session.reset();
            check(fixture.statuses==0 && fixture.cancels==0,"unknown submission invented a query handle");
        } else if(mode==StatusRetryService::Mode::Cancel) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(fixture.statuses<3){check(std::chrono::steady_clock::now()<deadline,"retry cancellation gate");std::this_thread::sleep_for(std::chrono::milliseconds(2));}
            check(fixture.cancels==0,"transient status failure cancelled query");
            const auto start=std::chrono::steady_clock::now();session.reset();
            check(std::chrono::steady_clock::now()-start<std::chrono::seconds(2),"cancellation did not interrupt status backoff");
            check(fixture.cancels==1,"cancelled Portal did not fence its original query");
        } else {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(15);
            int state=0;while(!(state=lemo_pg_session_poll(session.get(),&error))) {
                check(std::chrono::steady_clock::now()<deadline,"status communication budget was unbounded");std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            if(mode==StatusRetryService::Mode::Recover) {
                check(state==1 && lemo_pg_session_end(session.get()),"status timeouts/busy prevented recovery");
                check(fixture.cancels==0,"recovered status cancelled execution");
            } else if(mode==StatusRetryService::Mode::RemoteFailure) {
                check(state==-1 && !strcmp(error.sqlstate,"22012"),"retry masked authoritative query failure");
            } else {
                check(state==-1 && !strcmp(error.sqlstate,"08006") && std::string(error.message).find("status unknown")!=std::string::npos,
                    "persistent communication failure reported an execution outcome");
            }
            check(fixture.statuses>=5,"status observation still stopped after two attempts");
            if(mode!=StatusRetryService::Mode::Unavailable)check(!fixture.cancel_before_terminal,"status retries cancelled query before terminal reply");
            session.reset();
        }
        check(fixture.waits==fixture.statuses,"execution completion fell back to status polling");
        check(fixture.submissions==1 && fixture.wrong_identity==0,"status retry resubmitted or changed query identity");
    }
}
