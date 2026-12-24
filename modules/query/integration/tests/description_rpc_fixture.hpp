#pragma once
#include "lemo/common/cancellation.hpp"
#include "lemo/transport/endpoint.hpp"
#include "lemo/transport/value_wire.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <stdexcept>

namespace lemo::test {
// Deliberately non-cooperative server IO: client cancellation must not need
// this gate to open, nor cancel an independent request on the same channel.
class DescriptionPeer final : public wire::Metadata::Service {
public:
    enum class Method { Catalog, Current, Version };
    explicit DescriptionPeer(Method blocked) : blocked_(blocked) {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this);
        server_ = builder.BuildAndStart();
        if (!server_ || !port) throw std::runtime_error("description peer did not listen");
        endpoint = {"127.0.0.1", static_cast<uint16_t>(port)};
    }
    ~DescriptionPeer() { open(); server_->Shutdown(); server_->Wait(); }
    void await() {
        std::unique_lock<std::mutex> lock(mutex_);
        if (!changed_.wait_for(lock, std::chrono::seconds(5), [&] { return entered_; }))
            throw std::runtime_error("description RPC did not enter");
    }
    void open() {
        std::lock_guard<std::mutex> lock(mutex_);
        opened_ = true; changed_.notify_all();
    }
    bool held() {
        std::lock_guard<std::mutex> lock(mutex_);
        return entered_ && !opened_ && !exited_;
    }
    Endpoint endpoint;
    std::atomic<unsigned> catalogs{0}, currents{0}, versions{0};
    std::atomic<bool> wrong_identity{false};
    const LogicalSchema schema{{1, "value", {LogicalTypeId::BigInt}, true}};
    grpc::Status DescribeCatalog(grpc::ServerContext *, const wire::MetadataName *request,
                                 wire::MetadataCatalogDescription *reply) override {
        ++catalogs;
        if (request->name() != "catalog" && request->name() != "independent") wrong_identity = true;
        wait(Method::Catalog, request->name() == "catalog");
        reply->set_kind("internal");
        reply->mutable_catalog()->set_managed(true);
        return grpc::Status::OK;
    }
    grpc::Status DescribeTable(grpc::ServerContext *, const wire::MetadataTable *request,
                               wire::MetadataTableDescription *reply) override {
        ++currents; validate(*request); wait(Method::Current, request->name() == "target");
        describe(*reply); return grpc::Status::OK;
    }
    grpc::Status DescribeTableVersion(grpc::ServerContext *, const wire::MetadataDescribeVersionRequest *request,
                                      wire::MetadataTableDescription *reply) override {
        ++versions; validate(request->table());
        if (request->metadata_uri() != "file:///fixed.metadata.json") wrong_identity = true;
        wait(Method::Version, request->table().name() == "target");
        describe(*reply); return grpc::Status::OK;
    }
private:
    void validate(const wire::MetadataTable &table) {
        if (table.catalog() != "catalog" || table.ns() != "ns" ||
            (table.name() != "target" && table.name() != "independent")) wrong_identity = true;
    }
    void describe(wire::MetadataTableDescription &reply) {
        auto &table = *reply.mutable_table();
        table.set_table_id("fixed-table"); table.set_revision(7); table.set_snapshot(11);
        table.set_metadata("file:///fixed.metadata.json"); table.set_location("file:///table");
        table.set_format("iceberg"); table.set_ownership("managed");
        for (const auto &field : schema) *table.add_schema() = protobuf::to_wire(field);
        reply.mutable_layout()->set_default_spec_id(0);
        reply.mutable_layout()->add_specs()->set_spec_id(0);
    }
    void wait(Method method, bool target) {
        if (method != blocked_ || !target) return;
        std::unique_lock<std::mutex> lock(mutex_);
        entered_ = true; changed_.notify_all();
        changed_.wait(lock, [&] { return opened_; });
        exited_ = true;
    }
    Method blocked_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, opened_ = false, exited_ = false;
    std::unique_ptr<grpc::Server> server_;
};
// Declare after the async future so failed assertions also release server IO
// before the future destructor joins its caller.
struct OpenDescription {
    DescriptionPeer &peer;
    ~OpenDescription() { peer.open(); }
};
}
