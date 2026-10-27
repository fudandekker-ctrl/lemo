#pragma once
#include "cspark/protocol/remote_task.hpp"

namespace cspark {
class ControlTimings;
class SavedAttemptRequest;
class AttemptReservation;
// Reservation alone consumes an attempt ID, including a crash before request preparation.
struct AttemptCheckpoint {
    TaskIdentity identity;
    Endpoint worker;
    std::string incarnation;
    std::optional<RemoteTask> request;
    std::optional<ResultManifest> selected;
    std::string publication_sha256;
    std::vector<std::string> output_sha256;
    bool invalidated = false;
};
// Recognizes protocol .tmp files and strictly named immutable-publisher leftovers.
bool is_attempt_checkpoint_staging(const std::filesystem::path &path);
// Trusted, exclusively owned query directories. Both publications are immutable.
std::shared_ptr<const AttemptReservation> reserve_attempt(const std::filesystem::path &directory, const TaskIdentity &identity,
                     const Endpoint &worker, const std::string &incarnation, ControlTimings *timings = nullptr);
// Mints query-local evidence only after immutable request publication succeeds.
std::shared_ptr<const SavedAttemptRequest> save_attempt_request(const std::filesystem::path &directory, const RemoteTask &request, ControlTimings *timings = nullptr);
class AttemptReservation {
public:
    std::shared_ptr<const SavedAttemptRequest> save_request(const RemoteTask &request, ControlTimings *timings = nullptr) const;
private:
    friend std::shared_ptr<const AttemptReservation> reserve_attempt(const std::filesystem::path &, const TaskIdentity &, const Endpoint &, const std::string &, ControlTimings *);
    friend std::shared_ptr<const SavedAttemptRequest> save_attempt_request(const std::filesystem::path &, const RemoteTask &, ControlTimings *);
    AttemptReservation(std::filesystem::path directory, TaskIdentity identity)
        : directory_(std::move(directory)), identity_(std::move(identity)) {}
    const std::filesystem::path directory_;
    const TaskIdentity identity_;
};
class SavedAttemptRequest {
public:
    void select(const ResultManifest &result, const std::string &publication_sha256,
                const std::vector<std::string> &output_sha256, ControlTimings *timings = nullptr) const;
private:
    friend class AttemptReservation;
    friend std::shared_ptr<const SavedAttemptRequest> save_attempt_request(const std::filesystem::path &, const RemoteTask &, ControlTimings *);
    SavedAttemptRequest(std::filesystem::path directory, RemoteTask request)
        : directory_(std::move(directory)), request_(std::move(request)) {}
    const std::filesystem::path directory_;
    const RemoteTask request_;
};
// Records a checked remote result, not a guarantee that its data is still available.
void save_attempt_selection(const std::filesystem::path &directory, const ResultManifest &result,
                            const std::string &publication_sha256 = {},
                            const std::vector<std::string> &output_sha256 = {}, ControlTimings *timings = nullptr);
void invalidate_attempt_selection(const std::filesystem::path &directory, const TaskIdentity &identity);
std::vector<AttemptCheckpoint> load_attempt_checkpoints(const std::filesystem::path &directory,
                                                      const std::string &expected_query);

} // namespace cspark
