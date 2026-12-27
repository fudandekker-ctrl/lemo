#pragma once
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/durable_metadata.hpp"
#include <transport.pb.h>
#include <functional>
#include <memory>

namespace lemo {
// The application supplies Catalog RPCs. Execution only sees the three
// typed recovery records. The session copy is a disposable recovery index.
struct ResultJournal {
    using Guard = std::function<void(const wire::ResultJournalOwner &, wire::ResultJournalOwner &)>;
    std::string catalog;
    std::string storage;
    std::function<wire::FrontendProjection(const wire::FrontendProjection &)> project_frontend;
    // A lease-only Worker cannot satisfy a Catalog-backed result handoff.
    std::string inventory_digest(const std::string &root) const {
        return fingerprint_bytes("catalog-v1\n" + catalog + "\n" + root).sha256;
    }
    std::function<void(const std::string &, const std::string &, std::string &,
                       const std::filesystem::path &, const Guard &)> restore;
    std::function<void(const wire::ResultJournalUpdate &)> update;
    void save(const std::string &name, const wire::StoredQueryResult &record) const {
        wire::ResultJournalUpdate call;
        call.mutable_key()->set_name("q-" + name);
        *call.mutable_entry()->mutable_history() = record;
        update(call);
    }
    void save(const std::string &name, const wire::ArchivedResultRecord &record) const {
        wire::ResultJournalUpdate call;
        call.mutable_key()->set_name("a-" + name);
        *call.mutable_entry()->mutable_archive() = record;
        update(call);
    }
    void save(const std::string &name, const wire::HdfsCandidateRecord &record) const {
        wire::ResultJournalUpdate call;
        call.mutable_key()->set_name("c-" + name);
        *call.mutable_entry()->mutable_candidate() = record;
        update(call);
    }
    void erase(const std::string &name) const {
        wire::ResultJournalUpdate call;
        call.mutable_key()->set_name(name);
        call.set_erase(true);
        update(call);
    }
};
using ResultJournalPtr = std::shared_ptr<ResultJournal>;
} // namespace lemo
