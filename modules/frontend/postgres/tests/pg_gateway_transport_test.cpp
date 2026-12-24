#include "gtest_runner.hpp"
#include "../src/pg_gateway_runtime.hpp"
#include <poll.h>
#include <grpcpp/grpcpp.h>

namespace {
using namespace lemo;
namespace fs=std::filesystem;
using Session=std::unique_ptr<void,decltype(&lemo_pg_session_free)>;
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
LogicalSchema raw_schema() {
    return {{1,"a",{LogicalTypeId::BigInt},false},{2,"b",{LogicalTypeId::BigInt},true}};
}
int wait(void *session,LemoPgError &error) {
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(15);
    int result;
    while(!(result=lemo_pg_session_poll(session,&error))) {
        check(std::chrono::steady_clock::now()<deadline,"transport Session readiness timeout");
        pollfd descriptor{lemo_pg_session_wait_fd(session),POLLIN,0};::poll(&descriptor,1,20);
    }
    return result;
}
#include "status_retry_contracts.hpp"
#include "result_event_contracts.hpp"
NativeQuery query() {
    return rewrite_files_query(SourceBinding{"orders",raw_schema(),{}});
}
TEST(PgGatewayTransport, StatusObservationRetryAndUnknownSubmission) {
    // ReadContext is served by the fixture; no source file or Worker is read.
    verify_status_retry(query(),fs::path("/unused/pg-transport-fixture.parquet"));
}
TEST(PgGatewayTransport, AssignmentDemandRenewalAndActiveRpcCancellation) {
    verify_result_events(query(),fs::path("/unused/pg-transport-fixture.parquet"));
}
} // namespace

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
