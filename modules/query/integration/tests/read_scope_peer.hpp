#pragma once
#include "lemo/common/durable_metadata.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <transport.grpc.pb.h>
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <vector>

namespace lemo::test {
// The fake Catalog owns these records across Master lifetimes. The test
// controls its directory to interrupt durable writes before acknowledgement.
class ReadScopePeer : public wire::Metadata::Service {
    std::filesystem::path directory_;
public:
    std::atomic<bool> block_participants{false}, recorded{false};
    void open_journal(const std::filesystem::path &root) {
        directory_ = root;
        std::filesystem::create_directories(root);
    }
    grpc::Status ReadScopeGeneration(grpc::ServerContext *, const wire::ReadScopeOwner *,
                                     wire::ReadScopeDirectory *) override { return grpc::Status::OK; }
    grpc::Status ClaimReadScopes(grpc::ServerContext *, const wire::ClaimReadScopesRequest *request,
                                 wire::ReadScopeDirectory *reply) override {
        reply->set_generation(request->owner().generation());
        std::vector<std::string> ids;
        for (const auto &entry : std::filesystem::directory_iterator(directory_))
            if (entry.path().extension() == ".read") ids.push_back(entry.path().stem().string());
        std::sort(ids.begin(), ids.end());
        for (const auto &id : ids) reply->add_ids(id);
        return grpc::Status::OK;
    }
    grpc::Status SaveReadScope(grpc::ServerContext *, const wire::SaveReadScopeRequest *request,
                               wire::Empty *) override {
        if (request->snapshot().participants_size() && block_participants)
            return {grpc::StatusCode::UNAVAILABLE, "participant not saved"};
        try {
            durable_metadata::write(directory_ / (request->snapshot().id() + ".read"),
                                    request->snapshot().SerializeAsString());
            if (request->snapshot().participants_size()) recorded = true;
            return grpc::Status::OK;
        } catch (const std::exception &e) { return {grpc::StatusCode::UNAVAILABLE, e.what()}; }
    }
    grpc::Status LoadReadScope(grpc::ServerContext *, const wire::ReadScopeKey *key,
                               wire::ReadScopeSnapshot *reply) override {
        if (!reply->ParseFromString(durable_metadata::read(directory_ / (key->id() + ".read"))))
            return {grpc::StatusCode::DATA_LOSS, "corrupt test record"};
        return grpc::Status::OK;
    }
    grpc::Status ForgetReadScope(grpc::ServerContext *, const wire::ReadScopeAcknowledgement *request,
                                 wire::Empty *) override {
        durable_metadata::erase(directory_ / (request->key().id() + ".read"));
        return grpc::Status::OK;
    }
};
} // namespace lemo::test
