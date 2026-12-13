#include "gtest_runner.hpp"
#include "pg_session_fixture.hpp"

namespace {
using namespace lemo;
using namespace lemo::test::pg;
SourceBinding source() {
    return {"orders",{{42,"id",{TypeKind::BigInt},false}},SourceSnapshot{"orders-id",3,"/tmp/v3",3}};
}
std::string prepare(TransportScope &scope) {
    const auto binding=source();scope.state->schema=binding.source_schema;scope.state->bindings={binding};
    return encode_native_query(rewrite_files_query(binding));
}

TEST(PgSession, RefreshFixesNewVersionAndRetainsTableIdentity) {
    TransportScope scope;const auto wire=prepare(scope);
    scope.state->bindings[0].snapshot=SourceSnapshot{"orders-id",7,"/tmp/v7",7};
    scope.state->read_failures=1;
    auto session=std::make_unique<Session>("127.0.0.1:1",wire,"reader",2,ResultLimits{1,256});
    auto pending=scope.state->fetch();pending->finish(batch(0,1,true));
    LemoPgError error{};ASSERT_EQ(wait(*session,error),1) << error.message;
    session.reset();
    EXPECT_EQ(scope.state->count("read"),2u);
    EXPECT_EQ(scope.state->submitted_partitions,2u);
    EXPECT_EQ(scope.state->submitted_principal,"reader");
    EXPECT_EQ(scope.state->requested_sources,std::vector<std::string>{"orders"});
    ASSERT_TRUE(scope.state->submitted);
    const auto *relations=bound_relations(scope.state->submitted->query);
    ASSERT_NE(relations,nullptr);
    ASSERT_FALSE(relations->empty());
    ASSERT_TRUE(relations->front().definition.snapshot);
    EXPECT_EQ(relations->front().definition.snapshot->catalog_revision,7);
    EXPECT_EQ(relations->front().definition.snapshot->table_id,"orders-id");
    EXPECT_EQ(scope.state->count("submit"),1u);
}

TEST(PgSession, RefreshRejectsCountNameSchemaAndRecreatedTableBeforeSubmit) {
    for (int fault=0;fault<4;++fault) {
        SCOPED_TRACE(fault);
        TransportScope scope;const auto wire=prepare(scope);
        if(fault==0)scope.state->bindings.clear();
        if(fault==1)scope.state->bindings[0].source_name="other";
        if(fault==2)scope.state->bindings[0].source_schema[0].nullable=true;
        if(fault==3)scope.state->bindings[0].snapshot->table_id="recreated-orders";
        Session session("127.0.0.1:1",wire,"reader",2,{1,256});
        LemoPgError error{};EXPECT_EQ(wait(session,error),-1);
        EXPECT_STREQ(error.sqlstate,"0A000");
        const char *messages[]={"read context count mismatch","read context source mismatch",
            "business Schema changed; reprepare the statement after refreshing its foreign table mapping",
            "source table identity changed; rebind and reprepare"};
        EXPECT_STREQ(error.message,messages[fault]);
        EXPECT_EQ(scope.state->count("submit"),0u);
        EXPECT_EQ(scope.state->count("cancel:query-1"),0u);
    }
}

TEST(PgSession, ExhaustedReadRefreshDoesNotSubmitOrInventRemoteCleanup) {
    TransportScope scope;const auto wire=prepare(scope);scope.state->read_failures=3;
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
    EXPECT_STREQ(error.sqlstate,"08006");EXPECT_STREQ(error.message,"read response lost");
    session.reset();
    EXPECT_EQ(scope.state->count("read"),2u);
    EXPECT_EQ(scope.state->count("submit"),0u);
    EXPECT_EQ(scope.state->count("cancel:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),0u);
}

TEST(PgSession, SameSourceAndWriteTargetRefreshOnceAndShareTheFixedVersion) {
    TransportScope scope;const auto target=source();
    StatementPlan statement{rewrite_files_query(target),target};
    auto refreshed=target;refreshed.snapshot=SourceSnapshot{"orders-id",7,"/tmp/v7",7};
    scope.state->bindings={refreshed};
    scope.state->write=WriteResult{"fixed-operation","orders-id","/tmp/v8",2,8};
    auto session=std::make_unique<Session>(scope.endpoint,encode_statement(statement),"writer",3,
                                         ResultLimits{1,256},"fixed-operation");
    LemoPgError error{};ASSERT_EQ(wait(*session,error),1) << error.message;
    EXPECT_EQ(session->affected,2u);session.reset();
    EXPECT_EQ(scope.state->count("read"),1u);
    EXPECT_EQ(scope.state->requested_sources,std::vector<std::string>{"orders"});
    ASSERT_TRUE(scope.state->submitted);
    ASSERT_TRUE(scope.state->submitted->insert_target);
    const auto *relations=bound_relations(scope.state->submitted->query);
    ASSERT_NE(relations,nullptr);ASSERT_FALSE(relations->empty());
    ASSERT_TRUE(relations->front().definition.snapshot);
    ASSERT_TRUE(scope.state->submitted->insert_target->snapshot);
    const SourceSnapshot *snapshots[]={&*relations->front().definition.snapshot,
                                      &*scope.state->submitted->insert_target->snapshot};
    for(const auto *snapshot:snapshots) {
        EXPECT_EQ(snapshot->table_id,"orders-id");
        EXPECT_EQ(snapshot->catalog_revision,7);
        EXPECT_EQ(snapshot->metadata_uri,"/tmp/v7");
        EXPECT_EQ(snapshot->snapshot_id,7);
    }
    EXPECT_EQ(scope.state->submitted_principal,"writer");
    EXPECT_EQ(scope.state->submitted_partitions,3u);
    EXPECT_EQ(scope.state->submitted_operation,"fixed-operation");
    EXPECT_TRUE(scope.state->receipt_mode);
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("open:query-1"),0u);
    EXPECT_EQ(scope.state->count("close:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),1u);
}

TEST(PgSession, RemoteCancellationPreservesSqlstateAndUsesFallbackOnlyForEmptyMessage) {
    for(const auto &message:{std::string{},std::string{"cancelled by owner"}}) {
        TransportScope scope;const auto wire=prepare(scope);
        scope.state->status={"query-1","cancelled","execution","57014",message};
        auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
        LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
        EXPECT_STREQ(error.sqlstate,"57014");
        EXPECT_EQ(std::string(error.message),message.empty()?"remote query cancelled":message);
        session.reset();
        EXPECT_EQ(scope.state->count("submit"),1u);
        EXPECT_EQ(scope.state->count("open:query-1"),0u);
        EXPECT_EQ(scope.state->count("cancel:query-1"),1u);
        EXPECT_EQ(scope.state->count("release:query-1"),1u);
    }
}

TEST(PgSession, CleanupReleaseFailuresStopAtThreeAttemptsAfterClosingTheCursor) {
    TransportScope scope;const auto wire=prepare(scope);scope.state->release_failures=5;
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    auto pending=scope.state->fetch();session.reset();
    EXPECT_TRUE(pending->done.load());
    EXPECT_EQ(scope.state->count("cancel:query-1"),1u);
    EXPECT_EQ(scope.state->count("close:query-1"),1u);
    EXPECT_EQ(scope.state->count("release:query-1"),3u);
    std::lock_guard<std::mutex> lock(scope.state->mutex);
    const auto close=std::find(scope.state->events.begin(),scope.state->events.end(),"close:query-1");
    const auto release=std::find(scope.state->events.begin(),scope.state->events.end(),"release:query-1");
    ASSERT_NE(close,scope.state->events.end());ASSERT_NE(release,scope.state->events.end());
    EXPECT_LT(close,release);
}

TEST(PgSession, UnknownSubmissionDoesNotReplayOrInventCleanupIdentity) {
    TransportScope scope;
    scope.state->submit_failure=std::make_exception_ptr(NetworkError("submit response lost"));
    auto session=std::make_unique<Session>("127.0.0.1:1",encode_native_query(literal_query()),"reader",1,ResultLimits{1,256});
    LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
    EXPECT_STREQ(error.sqlstate,"08006");session.reset();
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("status:query-1"),0u);
    EXPECT_EQ(scope.state->count("cancel:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),0u);
}

TEST(PgSession, LostWriteSubmissionKeepsOperationWithoutReplayOrInventedQueryCleanup) {
    TransportScope scope;const auto target=source();scope.state->bindings={target};
    scope.state->submit_failure=std::make_exception_ptr(NetworkError("submit response lost"));
    StatementPlan statement{rewrite_files_query(target),target};
    auto session=std::make_unique<Session>(scope.endpoint,encode_statement(statement),"writer",1,
                                         ResultLimits{1,256},"original-operation");
    LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
    EXPECT_STREQ(error.sqlstate,"08007");
    EXPECT_STREQ(error.message,"internal INSERT result unknown; operation=original-operation; submit response lost");
    session.reset();
    EXPECT_EQ(scope.state->submitted_operation,"original-operation");
    EXPECT_TRUE(scope.state->receipt_mode);
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("status:query-1"),0u);
    EXPECT_EQ(scope.state->count("write:query-1"),0u);
    EXPECT_EQ(scope.state->count("cancel:query-1"),0u);
    EXPECT_EQ(scope.state->count("close:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),0u);
}

TEST(PgSession, StatusRejectsForeignIdentityAndPreservesAuthoritativeFailure) {
    for(int fault=0;fault<2;++fault) {
        TransportScope scope;
        if(fault==0)scope.state->status.id="other-query";
        else scope.state->status={"query-1","failed","execution","22012","division by zero"};
        Session session("127.0.0.1:1",encode_native_query(literal_query()),"reader",1,{1,256});
        LemoPgError error{};EXPECT_EQ(wait(session,error),-1);
        EXPECT_STREQ(error.sqlstate,fault==0?"0A000":"22012");
        EXPECT_STREQ(error.message,fault==0?"query status identity":"division by zero");
        EXPECT_EQ(scope.state->count("submit"),1u);
        EXPECT_EQ(scope.state->count("open:query-1"),0u);
    }
}

TEST(PgSession, FetchRetryReusesSequenceAndCursorThenWaitsForDemand) {
    TransportScope scope;const auto wire=prepare(scope);scope.state->open_failures=1;
    auto session=std::make_unique<Session>("127.0.0.1:1",wire,"reader",1,ResultLimits{1,256});
    scope.state->fetch()->fail(std::make_exception_ptr(NetworkError("fetch reply lost")));
    scope.state->fetch()->finish(batch(0,1,false));
    LemoPgError error{};ASSERT_EQ(wait(*session,error),1) << error.message;
    EXPECT_EQ(scope.state->count("fetch:query-1"),2u);
    EXPECT_EQ(session->sequence,1u);
    EXPECT_FALSE(session->batch.end);
    session->next();scope.state->fetch()->finish(batch(1,1,true));
    ASSERT_EQ(wait(*session,error),1) << error.message;
    EXPECT_TRUE(session->batch.end);session.reset();
    EXPECT_EQ(scope.state->sequences,std::vector<uint64_t>({0,0,1}));
    ASSERT_FALSE(scope.state->cursors.empty());
    for(const auto &cursor:scope.state->cursors)EXPECT_EQ(cursor,scope.state->cursors.front());
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("close:query-1"),1u);
    EXPECT_EQ(scope.state->count("release:query-1"),1u);
}

TEST(PgSession, CloseCancelsAndDrainsInflightFetchBeforeReleasingResources) {
    TransportScope scope;const auto wire=prepare(scope);scope.state->release_failures=2;
    scope.state->defer_cancel_completion=true;
    const auto before=pg_detail::active_sessions.load();
    auto session=std::make_unique<Session>("127.0.0.1:1",wire,"reader",1,ResultLimits{1,256});
    auto pending=scope.state->fetch();auto cancellation=pending->cancelled.get_future();
    std::promise<void> returned;auto exit=returned.get_future();
    std::future<void> closer;
    struct CompleteFetch {
        std::shared_ptr<PendingFetch> pending;
        std::future<void> &returned;
        bool completed=false;
        void finish() {
            if(completed)return;
            // A completed destructor no longer owns a callable completion.
            if(returned.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready)
                pending->fail(std::make_exception_ptr(Cancelled()));
            completed=true;
        }
        ~CompleteFetch(){finish();}
    } complete_fetch{pending,exit};
    closer=std::async(std::launch::async,[&] {session.reset();returned.set_value();});
    const auto cancelled=cancellation.wait_for(std::chrono::seconds(5));
    EXPECT_EQ(cancelled,std::future_status::ready);
    const auto finished=exit.wait_for(std::chrono::milliseconds(0));
    EXPECT_EQ(finished,std::future_status::timeout);
    EXPECT_FALSE(pending->done.load());
    EXPECT_EQ(scope.state->count("cancel:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),0u);
    complete_fetch.finish();
    closer.get();
    EXPECT_TRUE(pending->done.load());
    EXPECT_EQ(pg_detail::active_sessions.load(),before);
    EXPECT_EQ(scope.state->count("cancel:query-1"),1u);
    EXPECT_EQ(scope.state->count("close:query-1"),1u);
    EXPECT_EQ(scope.state->count("release:query-1"),3u);
    const auto &events=scope.state->events;
    const auto complete=std::find(events.begin(),events.end(),"fetch-complete");
    const auto cancel=std::find(events.begin(),events.end(),"cancel:query-1");
    const auto close=std::find(events.begin(),events.end(),"close:query-1");
    const auto release=std::find(events.begin(),events.end(),"release:query-1");
    ASSERT_NE(complete,events.end());ASSERT_NE(cancel,events.end());
    ASSERT_NE(close,events.end());ASSERT_NE(release,events.end());
    EXPECT_LT(complete,cancel);EXPECT_LT(cancel,close);EXPECT_LT(close,release);
}

TEST(PgSession, WrongBatchSequenceOrWidthFailsBeforePublishing) {
    for(bool width:{false,true}) {
        TransportScope scope;const auto wire=prepare(scope);
        Session session("127.0.0.1:1",wire,"reader",1,{1,256});
        scope.state->fetch()->finish(batch(width?0:1,width?2:1,true));
        LemoPgError error{};EXPECT_EQ(wait(session,error),-1);
        EXPECT_STREQ(error.sqlstate,"0A000");
        EXPECT_STREQ(error.message,"result batch identity/schema mismatch");
        EXPECT_FALSE(session.ready);
        EXPECT_EQ(session.sequence,0u);
    }
}
TEST(PgSession, TransientStatusErrorsRetryObservationWithoutReplayingSubmission) {
    TransportScope scope;const auto wire=prepare(scope);
    scope.state->status_steps={std::make_exception_ptr(NetworkError("observation lost")),
                              std::make_exception_ptr(WorkerBusy("registry busy"))};
    auto session=std::make_unique<Session>("127.0.0.1:1",wire,"reader",1,ResultLimits{1,256});
    scope.state->fetch()->finish(batch(0,1,true));
    LemoPgError error{};ASSERT_EQ(wait(*session,error),1) << error.message;
    session.reset();
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("status:query-1"),3u);
    EXPECT_EQ(scope.state->count("open:query-1"),1u);
}

TEST(PgSession, CloseInterruptsStatusBackoffAndContinuesCleanupAfterErrors) {
    TransportScope scope;const auto wire=prepare(scope);
    scope.state->status_failure=std::make_exception_ptr(NetworkError("status unavailable"));
    scope.state->cancel_failure=std::make_exception_ptr(NetworkError("cancel reply lost"));
    scope.state->release_failures=3;
    auto session=std::make_unique<Session>("127.0.0.1:1",wire,"reader",1,ResultLimits{1,256});
    scope.state->wait_event("status:query-1");
    session.reset();
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("open:query-1"),0u);
    EXPECT_EQ(scope.state->count("cancel:query-1"),1u);
    EXPECT_EQ(scope.state->count("close:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),3u);
}

TEST(PgSession, CellValuesDistinguishNullEmptyAndEmbeddedNul) {
    TransportScope scope;const auto wire=prepare(scope);
    auto session=std::make_unique<Session>("127.0.0.1:1",wire,"reader",1,ResultLimits{3,256});
    auto response=batch(0,1,true);
    response.mutable_batch()->add_rows()->add_cells(); // Absent optional value is SQL NULL.
    response.mutable_batch()->add_rows()->add_cells()->set_value("");
    response.mutable_batch()->add_rows()->add_cells()->set_value(std::string("a\0b",3));
    scope.state->fetch()->finish(response);
    LemoPgError error{};ASSERT_EQ(wait(*session,error),1) << error.message;
    const char *value="sentinel";uint32_t bytes=99;
    EXPECT_EQ(session->cell(0,0,&value,&bytes),0);EXPECT_EQ(value,nullptr);EXPECT_EQ(bytes,0u);
    EXPECT_EQ(session->cell(1,0,&value,&bytes),1);ASSERT_NE(value,nullptr);EXPECT_EQ(bytes,0u);
    EXPECT_EQ(session->cell(2,0,&value,&bytes),1);ASSERT_NE(value,nullptr);
    EXPECT_EQ(bytes,3u);EXPECT_EQ(std::string(value,bytes),std::string("a\0b",3));
    EXPECT_EQ(session->cell(3,0,&value,&bytes),-1);
    EXPECT_EQ(session->cell(0,1,&value,&bytes),-1);
    EXPECT_EQ(session->cell(0,0,nullptr,&bytes),-1);
    EXPECT_EQ(session->cell(0,0,&value,nullptr),-1);
}

enum class WriteCase { Advance, NoopOverwrite, AppendSameRevision, WrongOperation,
                       WrongTable, OldRevision, NoopWrongMetadata, NonzeroSameRevision };
class PgWriteConfirmation : public ::testing::TestWithParam<WriteCase> {};
TEST_P(PgWriteConfirmation, AcceptsOnlyMatchingCommitOrLegalNoop) {
    TransportScope scope;const auto target=source();
    scope.state->bindings={target};
    StatementPlan statement{rewrite_files_query(target),target};
    const auto mode=GetParam();
    if(mode==WriteCase::NoopOverwrite || mode==WriteCase::NoopWrongMetadata || mode==WriteCase::NonzeroSameRevision)
        statement.overwrite_partitions={7};
    WriteResult result{"operation-test","orders-id","/tmp/v4",2,4};
    if(mode==WriteCase::NoopOverwrite || mode==WriteCase::AppendSameRevision || mode==WriteCase::NoopWrongMetadata) {
        result.rows=0;result.revision=3;result.metadata="/tmp/v3";
    }
    if(mode==WriteCase::WrongOperation)result.operation="another-operation";
    if(mode==WriteCase::WrongTable)result.table_id="recreated-orders";
    if(mode==WriteCase::OldRevision)result.revision=2;
    if(mode==WriteCase::NoopWrongMetadata)result.metadata="/tmp/foreign";
    if(mode==WriteCase::NonzeroSameRevision)result.revision=3;
    scope.state->write=result;
    auto session=std::make_unique<Session>("127.0.0.1:1",encode_statement(statement),"writer",1,
                                           ResultLimits{1,256},"operation-test");
    const bool accepted=mode==WriteCase::Advance || mode==WriteCase::NoopOverwrite;
    LemoPgError error{};EXPECT_EQ(wait(*session,error),accepted?1:-1);
    if(accepted){EXPECT_TRUE(session->batch.end);EXPECT_EQ(session->affected,result.rows);}
    else {EXPECT_STREQ(error.sqlstate,"0A000");EXPECT_STREQ(error.message,"INSERT confirmation mismatch");}
    session.reset();
    EXPECT_TRUE(scope.state->receipt_mode);
    EXPECT_EQ(scope.state->submitted_operation,"operation-test");
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("open:query-1"),0u);
    EXPECT_EQ(scope.state->count("close:query-1"),0u);
    EXPECT_EQ(scope.state->count("release:query-1"),1u);
}
std::string write_case_name(const ::testing::TestParamInfo<WriteCase> &info) {
    const char *names[]={"Advance","NoopOverwrite","AppendSameRevision","WrongOperation",
        "WrongTable","OldRevision","NoopWrongMetadata","NonzeroSameRevision"};
    return names[static_cast<unsigned>(info.param)];
}
INSTANTIATE_TEST_SUITE_P(CommitIdentity,PgWriteConfirmation,::testing::Values(
    WriteCase::Advance,WriteCase::NoopOverwrite,WriteCase::AppendSameRevision,WriteCase::WrongOperation,
    WriteCase::WrongTable,WriteCase::OldRevision,WriteCase::NoopWrongMetadata,WriteCase::NonzeroSameRevision),
    write_case_name);

TEST(PgSession, WriteConfirmationTransportLossKeepsOriginalOperationAndUnknownOutcome) {
    TransportScope scope;const auto target=source();scope.state->bindings={target};
    scope.state->write_failure=std::make_exception_ptr(NetworkError("confirmation lost"));
    StatementPlan statement{rewrite_files_query(target),target};
    auto session=std::make_unique<Session>("127.0.0.1:1",encode_statement(statement),"writer",1,
                                           ResultLimits{1,256},"operation-test");
    LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
    EXPECT_STREQ(error.sqlstate,"08007");
    EXPECT_NE(std::string(error.message).find("operation=operation-test"),std::string::npos);
    session.reset();
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("write:query-1"),2u);
    EXPECT_EQ(scope.state->submitted_operation,"operation-test");
}

TEST(PgSession, SecondFetchTransportFailureStopsWithoutAdvancingSequence) {
    TransportScope scope;const auto wire=prepare(scope);
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    scope.state->fetch()->fail(std::make_exception_ptr(NetworkError("first fetch failure")));
    scope.state->fetch()->fail(std::make_exception_ptr(NetworkError("second fetch failure")));
    LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
    EXPECT_STREQ(error.sqlstate,"08006");EXPECT_STREQ(error.message,"second fetch failure");
    EXPECT_EQ(session->sequence,0u);session.reset();
    EXPECT_EQ(scope.state->sequences,std::vector<uint64_t>({0,0}));
    EXPECT_EQ(scope.state->count("submit"),1u);
}

TEST(PgSession, DescriptorMismatchPreventsFetchAndDoesNotInventOpenedCursor) {
    for(bool limits:{false,true}) {
        TransportScope scope;const auto wire=prepare(scope);
        if(limits)scope.state->descriptor_limits=ResultLimits{2,256};
        else scope.state->schema[0].nullable=true;
        auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
        LemoPgError error{};EXPECT_EQ(wait(*session,error),-1);
        EXPECT_STREQ(error.sqlstate,"0A000");EXPECT_STREQ(error.message,"result descriptor mismatch");
        session.reset();
        EXPECT_EQ(scope.state->count("fetch:query-1"),0u);
        EXPECT_EQ(scope.state->count("close:query-1"),0u);
        EXPECT_EQ(scope.state->count("release:query-1"),1u);
    }
}

TEST(PgSession, CloseResultFailureStillReleasesOriginalQuery) {
    TransportScope scope;const auto wire=prepare(scope);
    scope.state->close_failure=std::make_exception_ptr(NetworkError("close reply lost"));
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    auto pending=scope.state->fetch();session.reset();
    EXPECT_TRUE(pending->done.load());
    EXPECT_EQ(scope.state->count("cancel:query-1"),1u);
    EXPECT_EQ(scope.state->count("close:query-1"),1u);
    EXPECT_EQ(scope.state->count("release:query-1"),1u);
}

TEST(PgSession, ClosingOneSessionDoesNotCancelAnotherSessionsInflightFetch) {
    TransportScope first(1),second(2);
    const auto first_wire=prepare(first),second_wire=prepare(second);
    auto a=std::make_unique<Session>(first.endpoint,first_wire,"reader",1,ResultLimits{1,256});
    auto b=std::make_unique<Session>(second.endpoint,second_wire,"reader",1,ResultLimits{1,256});
    auto first_pending=first.state->fetch(),second_pending=second.state->fetch();
    a.reset();
    EXPECT_TRUE(first_pending->done.load());EXPECT_FALSE(second_pending->done.load());
    EXPECT_EQ(second.state->count("cancel:query-1"),0u);
    second_pending->finish(batch(0,1,true));
    LemoPgError error{};ASSERT_EQ(wait(*b,error),1) << error.message;
    b.reset();
    EXPECT_EQ(first.state->count("release:query-1"),1u);
    EXPECT_EQ(second.state->count("release:query-1"),1u);
}

TEST(PgSession, PendingFetchAndBackpressureRenewTheSameQueryWithoutReplaying) {
    TransportScope scope;const auto wire=prepare(scope);
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    auto pending=scope.state->fetch();
    {
        std::unique_lock<std::mutex> lock(scope.state->mutex);
        ASSERT_TRUE(scope.state->changed.wait_for(lock,std::chrono::seconds(4),[&] {
            return std::count(scope.state->events.begin(),scope.state->events.end(),"status:query-1")>=2;
        })) << "in-flight Fetch did not renew its query";
    }
    EXPECT_FALSE(pending->done.load());
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("open:query-1"),1u);
    EXPECT_EQ(scope.state->count("fetch:query-1"),1u);
    pending->finish(batch(0,1,false));
    LemoPgError error{};ASSERT_EQ(wait(*session,error),1) << error.message;
    unsigned observations;
    {
        std::unique_lock<std::mutex> lock(scope.state->mutex);
        observations=std::count(scope.state->events.begin(),scope.state->events.end(),"status:query-1");
        ASSERT_TRUE(scope.state->changed.wait_for(lock,std::chrono::seconds(4),[&] {
            return std::count(scope.state->events.begin(),scope.state->events.end(),"status:query-1")>observations;
        })) << "backpressured Session stopped renewing its query";
    }
    EXPECT_EQ(session->poll(&error),1);
    EXPECT_EQ(scope.state->count("fetch:query-1"),1u);
    EXPECT_EQ(session->sequence,1u);
    session->next();scope.state->fetch()->finish(batch(1,1,true));
    ASSERT_EQ(wait(*session,error),1) << error.message;
    EXPECT_EQ(session->sequence,2u);session.reset();
    EXPECT_EQ(scope.state->sequences,std::vector<uint64_t>({0,1}));
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("release:query-1"),1u);
}

TEST(PgSession, PersistentStatusTransportLossExpiresObservationWithoutReplayingSubmission) {
    TransportScope scope;const auto wire=prepare(scope);
    scope.state->status_failure=std::make_exception_ptr(NetworkError(std::string(2048,'x')));
    const auto started=std::chrono::steady_clock::now();
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    LemoPgError error{};EXPECT_EQ(wait(*session,error,std::chrono::seconds(15)),-1);
    EXPECT_STREQ(error.sqlstate,"08006");
    EXPECT_EQ(std::string(error.message),
        "QueryStatus unavailable for 10000ms; execution status unknown; last transport error: "+std::string(1024,'x'));
    EXPECT_GE(std::chrono::steady_clock::now()-started,std::chrono::seconds(9));
    session.reset();
    EXPECT_GE(scope.state->count("status:query-1"),2u);
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("open:query-1"),0u);
    EXPECT_EQ(scope.state->count("fetch:query-1"),0u);
    EXPECT_EQ(scope.state->count("cancel:query-1"),1u);
    EXPECT_EQ(scope.state->count("release:query-1"),1u);
}

TEST(PgSession, RunningStatusDoesNotOpenResultUntilAuthoritativeSuccess) {
    TransportScope scope;const auto wire=prepare(scope);
    scope.state->status_values={{"query-1","running","execution",{},{}},
                                {"query-1","succeeded","result",{},{}}};
    scope.state->hold_terminal_status=true;
    auto session=std::make_unique<Session>(scope.endpoint,wire,"reader",1,ResultLimits{1,256});
    scope.state->wait_event("terminal-held");
    EXPECT_EQ(scope.state->count("submit"),1u);
    EXPECT_EQ(scope.state->count("open:query-1"),0u);
    EXPECT_EQ(scope.state->count("fetch:query-1"),0u);
    LemoPgError error{};EXPECT_EQ(session->poll(&error),0);
    {std::lock_guard<std::mutex> lock(scope.state->mutex);scope.state->release_terminal_status=true;}
    scope.state->changed.notify_all();
    scope.state->fetch()->finish(batch(0,1,true));
    ASSERT_EQ(wait(*session,error),1) << error.message;
    session.reset();EXPECT_EQ(scope.state->count("submit"),1u);
}

TEST(PgSession, SaturatedAdmissionAndFailedConstructionLeaveCounterUnchanged) {
    TransportScope scope;const auto wire=prepare(scope);
    const auto before=pg_detail::active_sessions.exchange(32);
    struct Restore {unsigned value;~Restore(){pg_detail::active_sessions=value;}} restore{before};
    try {
        Session rejected(scope.endpoint,wire,"reader",1,{1,256});
        ADD_FAILURE()<<"saturated Session admission accepted";
    } catch(const pg_detail::GatewayError &error) {
        EXPECT_EQ(error.state,"54000");EXPECT_STREQ(error.what(),"too many active business Portals");
    }
    EXPECT_EQ(pg_detail::active_sessions.load(),32u);
    EXPECT_EQ(scope.state->count("submit"),0u);
    pg_detail::active_sessions=before;
    try {
        Session rejected(scope.endpoint,wire,"",1,{1,256});
        ADD_FAILURE()<<"empty principal admitted";
    } catch(const pg_detail::GatewayError &error) {EXPECT_EQ(error.state,"0A000");}
    EXPECT_EQ(pg_detail::active_sessions.load(),before);
    EXPECT_EQ(scope.state->count("submit"),0u);
}

} // namespace

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
