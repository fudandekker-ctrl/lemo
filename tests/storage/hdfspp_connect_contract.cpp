// Contract against the pinned SDK: cancel a pending TCP connect before its deadline.
#include "rpc/rpc_engine.h"
#include "rpc/rpc_connection_impl.h"
#include "mock_connection.h"
#include "hdfspp/ioservice.h"
#include <gmock/gmock.h>
#include <thread>
#include <chrono>
using namespace hdfs;
using ::testing::Return;
class ConnectSocket : public SharedMockConnection {
public:
    explicit ConnectSocket(boost::asio::io_service &service) : SharedMockConnection(&service) {}
};
TEST(NativeConnectContracts, CancelPendingConnectWithoutWaitingForTimeout) {
    auto service = IoService::MakeShared();
    Options options; options.rpc_connect_timeout = 60000;
    auto engine = std::make_shared<RpcEngine>(service, options,
        std::make_shared<std::string>("connect-cancel-test"), "", "protocol", 1);
    auto producer = std::make_shared<SharedConnectionData>();
    producer->checkProducerForConnect = true;
    SharedMockConnection::SetSharedConnectionData(producer);
    EXPECT_CALL(*producer, Produce()).WillOnce(Return(std::make_pair(boost::asio::error::would_block, "")));
    auto connection = std::make_shared<RpcConnectionImpl<ConnectSocket>>(engine);
    engine->TEST_SetRpcConnection(connection);
    int completed = 0;
    RpcCallback callback = [&](const Status &status) {
        EXPECT_EQ(status.code(), Status::kOperationCanceled);
        ++completed; service->Stop();
    };
    AuthInfo auth;
    connection->Connect({boost::asio::ip::tcp::endpoint(boost::asio::ip::address::from_string("127.0.0.1"), 1)}, auth, callback);
    boost::asio::deadline_timer watchdog(service->GetRaw());
    watchdog.expires_from_now(boost::posix_time::seconds(3));
    watchdog.async_wait([&](const boost::system::error_code &error) {
        if (!error) { ADD_FAILURE()<<"connect cancellation waited for normal timeout"; service->Stop(); }
    });
    std::thread cancel([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        EXPECT_TRUE(engine->CancelPendingConnect());
        EXPECT_FALSE(engine->CancelPendingConnect());
    });
    service->Run(); cancel.join();
    EXPECT_EQ(completed, 1);
}
