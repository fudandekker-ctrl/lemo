#pragma once
#include "lemo/common/durable_metadata.hpp"
#include "lemo/protocol/result_journal.hpp"
#include <filesystem>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace lemo::test {
// One isolated pair of Master/Worker journals. Keep the typed records outside
// the disposable service sessions. No Catalog RPCs or concurrent claimants.
class FragmentArchiveJournal {
public:
    using Event = std::pair<std::string, std::string>; // transition, file key or query id
    enum class Fault { None, BeforeCommit, AfterCommit };

    FragmentArchiveJournal(std::filesystem::path directory, Fault fault)
        : directory_(std::move(directory)), fault_(fault) {}

    ResultJournalPtr make(bool worker) {
        auto journal = std::make_shared<ResultJournal>();
        journal->catalog = "fixture:1";
        journal->storage = "hdfs://warehouse/results";
        const std::string folder = worker ? "retained-results" : "result-history";
        const auto records = directory_ / folder;
        std::filesystem::create_directories(records);
        journal->restore = [this, worker, folder, records](const std::string &address,
                const std::string &generation, std::string &id, const std::filesystem::path &session,
                const ResultJournal::Guard &guard) {
            if (worker) {
                if (!owner_.generation().empty()) {
                    if (owner_.address() != address) throw std::logic_error("different archive Worker endpoint");
                    id = owner_.worker_id();
                }
                wire::ResultJournalOwner next;
                next.set_address(address);
                next.set_generation(generation);
                next.set_worker_id(id);
                guard(owner_, next);
                owner_ = std::move(next);
            }
            for (const auto &file : std::filesystem::directory_iterator(records)) {
                if (file.path().extension() == ".pb")
                    durable_metadata::write(session / folder / file.path().filename(), durable_metadata::read(file.path()));
            }
        };
        journal->update = [this, worker, records](const wire::ResultJournalUpdate &update) {
            const auto &name = update.key().name();
            if (name.size() <= 2 || name.rfind(worker ? "a-" : "q-", 0) != 0 ||
                name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") !=
                    std::string::npos)
                throw std::logic_error("unexpected fragment journal key");
            const auto path = records / (name.substr(2) + ".pb");
            std::lock_guard<std::mutex> lock(mutex_);
            if (update.erase()) {
                durable_metadata::erase(path);
                events_.emplace_back(worker ? "erase-file" : "erase-query", name.substr(2));
            } else if (worker) {
                const auto &file = update.entry().archive();
                if (name != "a-" + file.key()) throw std::logic_error("archive file key mismatch");
                durable_metadata::write(path, file.SerializeAsString());
                if (file.pending_publication() && file.confirmed()) confirmed_[file.key()] = file;
                events_.emplace_back(file.pending_publication() ? (file.confirmed() ? "confirmed" : "intent") :
                    (file.expires_at_ms() ? "archived" : "discard"), file.key());
            } else {
                const auto &query = update.entry().history();
                if (name != "q-" + query.query_id()) throw std::logic_error("archive query key mismatch");
                if (query.committed() && fault_ == Fault::BeforeCommit)
                    throw std::runtime_error("injected failure before archive commit");
                durable_metadata::write(path, query.SerializeAsString());
                events_.emplace_back(query.committed() ? "committed" : "pending", query.query_id());
                if (query.committed() && fault_ == Fault::AfterCommit)
                    throw std::runtime_error("injected lost archive commit acknowledgement");
            }
        };
        return journal;
    }

    // A cold restart may observe this exact upload receipt if publication
    // stopped before this file's ArchiveResult reached durable storage.
    wire::ArchivedResultRecord confirmed(const std::string &key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return confirmed_.at(key);
    }

    std::vector<Event> events() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return events_;
    }

private:
    std::filesystem::path directory_;
    Fault fault_;
    wire::ResultJournalOwner owner_;
    mutable std::mutex mutex_;
    std::map<std::string, wire::ArchivedResultRecord> confirmed_;
    std::vector<Event> events_;
};
} // namespace lemo::test
