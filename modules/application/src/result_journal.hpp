#pragma once
#include "lemo/protocol/result_journal.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/common/fingerprint.hpp"
#include <transport.grpc.pb.h>

namespace lemo::application_detail {
class CatalogResults {
    Endpoint catalog_;
    wire::ResultJournalOwner owner_;
    template<class Response, class Request, class Method>
    Response rpc(const Request &request, Method method) const {
        return invoke_rpc<Response, wire::Metadata::Stub>(catalog_, 5000, request, method,
                                                          transport_detail::RpcClass::Control, {});
    }
    static void check(bool valid, const char *detail) {
        if (!valid) throw std::runtime_error(detail);
    }
    using Path = std::filesystem::path;
    static std::pair<Path, std::string> decode(const wire::ResultJournalEntry &entry, const std::string &name) {
        check(name.size() > 2 && name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")
              == std::string::npos, "invalid result journal filename");
        const auto file = name.substr(2) + ".pb";
        if (entry.has_history() && name == "q-" + entry.history().query_id())
            return {Path("result-history") / file, entry.history().SerializeAsString()};
        if (entry.has_archive() && name == "a-" + entry.archive().key())
            return {Path("retained-results") / file, entry.archive().SerializeAsString()};
        if (entry.has_candidate() && name == "c-" + fingerprint_bytes(entry.candidate().uri()).sha256)
            return {Path("hdfs-candidates") / file, entry.candidate().SerializeAsString()};
        throw std::runtime_error("unexpected Catalog result record");
    }
public:
    CatalogResults(Endpoint catalog, const std::string &role, const std::string &storage)
        : catalog_(std::move(catalog)) {
        owner_.set_role(role);
        owner_.set_root_sha256(fingerprint_bytes(storage).sha256);
    }
    wire::FrontendProjection project_frontend(const wire::FrontendProjection &request) const {
        wire::CatalogFrontendProjection call;
        *call.mutable_owner() = owner_;
        *call.mutable_projection() = request;
        return rpc<wire::FrontendProjection>(call, &wire::Metadata::Stub::ProjectFrontend);
    }
    void update(wire::ResultJournalUpdate call) const {
        *call.mutable_key()->mutable_owner() = owner_;
        rpc<wire::Empty>(call, &wire::Metadata::Stub::UpdateResultJournal);
    }
    void restore(const std::string &address, const std::string &generation, std::string &worker,
                 const Path &session, const ResultJournal::Guard &guard) {
        owner_.set_address(address);
        owner_.set_generation(generation);
        owner_.set_worker_id(worker);
        const auto last = rpc<wire::ResultJournalDirectory>(owner_, &wire::Metadata::Stub::ResultJournalStatus);
        if (!last.owner().generation().empty() && owner_.role() == "worker") {
            worker = last.owner().worker_id();
            owner_.set_worker_id(worker);
        }
        if (guard) guard(last.owner(), owner_);
        wire::ResultJournalClaim claim;
        claim.set_previous(last.owner().generation());
        *claim.mutable_owner() = owner_;
        claim.set_page_size(wire::ResultJournalDirectory::MAX_NAMES);
        auto page = rpc<wire::ResultJournalDirectory>(claim, &wire::Metadata::Stub::ClaimResultJournal);
        wire::ResultJournalPageRequest next;
        *next.mutable_owner() = owner_;
        next.set_page_size(claim.page_size());
        for (;;) {
            check(page.owner().SerializeAsString() == owner_.SerializeAsString() &&
                  page.names_size() <= wire::ResultJournalDirectory::MAX_NAMES &&
                  (page.names_size() || (!page.has_more() && next.start_after().empty())),
                  "invalid Catalog result page");
            for (const auto &name : page.names()) {
                check(name > next.start_after(), "unordered Catalog result page");
                wire::ResultJournalKey key;
                *key.mutable_owner() = owner_;
                key.set_name(name);
                const auto record = rpc<wire::ResultJournalEntry>(key, &wire::Metadata::Stub::LoadResultJournal);
                const auto [path, bytes] = decode(record, name);
                durable_metadata::write(session / path, bytes);
                next.set_start_after(name);
            }
            if (!page.has_more()) break;
            page = rpc<wire::ResultJournalDirectory>(next, &wire::Metadata::Stub::ListResultJournal);
        }
    }
};
inline ResultJournalPtr result_journal(const Endpoint &catalog, const std::string &role,
                                       const std::string &storage) {
    auto impl = std::make_shared<CatalogResults>(catalog, role, storage);
    auto journal = std::make_shared<ResultJournal>();
    journal->catalog = catalog.str();
    journal->storage = storage;
    journal->project_frontend = [impl](const auto &request) { return impl->project_frontend(request); };
    journal->restore = [impl](const auto &address, const auto &generation, auto &worker,
                              const auto &session, const auto &guard) {
        impl->restore(address, generation, worker, session, guard);
    };
    journal->update = [impl](const auto &call) { impl->update(call); };
    return journal;
}
} // namespace lemo::application_detail
