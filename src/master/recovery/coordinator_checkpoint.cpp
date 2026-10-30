#include "cspark/worker/client.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/common/wire_text.hpp"
#include <set>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <iomanip>
#include <sstream>
#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <charconv>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("coordinator checkpoint: ") + message);
}
void sync(int fd) {
    int result;
    do { result = ::fsync(fd); } while (result < 0 && errno == EINTR);
    require(result == 0, "sync failed");
}
}
QueryDirectoryLease::QueryDirectoryLease(const std::filesystem::path &directory, const std::string &query, bool create) {
    require(!query.empty() && query.size() <= 80 && query.find('\0') == std::string::npos, "invalid query identity");
    const auto path = directory / "coordinator.lock";
    fd_ = ::open(path.c_str(), O_RDWR | O_NOFOLLOW | O_CLOEXEC | (create ? O_CREAT | O_EXCL : 0), 0600);
    try {
        require(fd_ >= 0, "cannot open query lock (missing provenance or existing owner)");
        struct stat status{};
        require(::fstat(fd_, &status) == 0 && S_ISREG(status.st_mode) && status.st_nlink == 1, "invalid lock file");
        require(::flock(fd_, LOCK_EX | LOCK_NB) == 0, "query directory is owned by another coordinator");
        std::ostringstream out; out << "CSPARK_COORDINATOR 1\n" << std::quoted(query) << '\n';
        const auto marker = out.str();
        if (create) {
            size_t offset = 0;
            while (offset < marker.size()) {
                const auto bytes = ::write(fd_, marker.data() + offset, marker.size() - offset);
                if (bytes < 0 && errno == EINTR) continue;
                require(bytes > 0, "cannot write lock provenance"); offset += static_cast<size_t>(bytes);
            }
            sync(fd_);
            const int parent = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
            require(parent >= 0, "cannot open query directory");
            try { sync(parent); } catch (...) { ::close(parent); throw; }
            ::close(parent);
        } else {
            require(status.st_size == static_cast<off_t>(marker.size()), "invalid lock provenance");
            std::string actual(marker.size(), '\0'); size_t offset = 0;
            while (offset < actual.size()) {
                const auto bytes = ::read(fd_, actual.data() + offset, actual.size() - offset);
                if (bytes < 0 && errno == EINTR) continue;
                require(bytes > 0, "cannot read lock provenance"); offset += static_cast<size_t>(bytes);
            }
            require(actual == marker, "query identity/provenance mismatch");
        }
    } catch (...) { if (fd_ >= 0) ::close(fd_); fd_ = -1; throw; }
}
QueryDirectoryLease::~QueryDirectoryLease() { if (fd_ >= 0) ::close(fd_); }

namespace {
std::string fence_text(const std::string &query, QueryFence fence) {
    require(!query.empty() && query.size() <= 80 && query.find('\0') == std::string::npos, "invalid query identity");
    const char *state = nullptr;
    switch (fence) {
    case QueryFence::Cancelled: state = "cancelled"; break;
    case QueryFence::Failed: state = "failed"; break;
    case QueryFence::Publishing: state = "publishing"; break;
    case QueryFence::None: throw std::runtime_error("cannot persist a nonterminal fence");
    }
    require(state != nullptr, "unknown terminal fence");
    std::ostringstream out; out << "CSPARK_QUERY_FENCE 1\n" << std::quoted(query) << ' ' << state << '\n';
    return out.str();
}
}
QueryFence read_query_fence(const std::filesystem::path &directory, const std::string &query) {
    const auto path = directory / "terminal.intent";
    if (!std::filesystem::exists(path)) {
        require(!std::filesystem::exists(directory / "terminal.intent.tmp"), "incomplete terminal intent requires reconciliation");
        return QueryFence::None;
    }
    require(std::filesystem::file_size(path) <= 512, "terminal intent too large");
    const auto before = fingerprint_local_file(path);
    require(before.bytes <= 512, "terminal intent too large");
    std::ifstream in(path, std::ios::binary);
    std::string text(static_cast<size_t>(before.bytes), '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(in) && in.peek() == std::char_traits<char>::eof(), "terminal intent size changed");
    const auto after = fingerprint_local_file(path);
    require(before.sha256 == after.sha256 && before.bytes == after.bytes, "terminal intent changed");
    for (auto state : {QueryFence::Cancelled, QueryFence::Failed, QueryFence::Publishing})
        if (text == fence_text(query, state)) return state;
    throw std::runtime_error("invalid terminal intent identity/format");
}
void write_query_fence(const std::filesystem::path &directory, const std::string &query, QueryFence fence) {
    const auto text = fence_text(query, fence);
    const auto previous = read_query_fence(directory, query);
    if (previous != QueryFence::None) { require(previous == fence, "conflicting terminal intent"); return; }
    const auto temporary = directory / "terminal.intent.tmp";
    { std::ofstream out(temporary, std::ios::binary); out << text; out.close(); require(bool(out), "cannot stage terminal intent"); }
    publish_local_file(temporary, directory / "terminal.intent");
    std::filesystem::remove(temporary);
}

CoordinatorCheckpoint load_coordinator_checkpoint(const std::filesystem::path &directory, const std::string &query) {
    CoordinatorCheckpoint result;
    result.query_id = query;
    result.lease = std::make_unique<QueryDirectoryLease>(directory, query, false);
    result.fence = read_query_fence(directory, query);
    require(result.fence != QueryFence::None || !std::filesystem::exists(directory / "cleanup.log"),
            "cleaned query lacks terminal intent; reconcile before recovery");
    result.plan = load_plan(directory / "execution.plan", query);
    if (std::filesystem::exists(directory / "tasks")) result.attempts = load_attempt_checkpoints(directory / "tasks", query);
    if (auto adapted = load_coalesced_result_plan(directory, result.plan, query, result.attempts)) result.plan = std::move(*adapted);
    if (std::filesystem::exists(directory / "execution.context"))
        result.context = read_execution_context(directory, query, result.plan);
    else require(!std::filesystem::exists(directory / "execution.context.tmp"), "incomplete execution context");
    std::map<std::pair<uint32_t, uint32_t>, std::pair<const PlanStage *, const PlanTask *>> planned;
    for (const auto &stage : result.plan.stages) for (const auto &task : stage.tasks) {
        const auto key = std::make_pair(stage.id, task.id);
        planned.emplace(key, std::make_pair(&stage, &task)); result.next_attempt.emplace(key, 0);
    }
    struct Produced { const AttemptCheckpoint *attempt; const OutputFile *file; };
    std::map<std::string, Produced> artifacts;
    for (const auto &attempt : result.attempts) if (attempt.selected) {
        for (const auto &file : attempt.selected->outputs)
            require(artifacts.emplace(file.path.filename().string(), Produced{&attempt, &file}).second,
                    "duplicate producer artifact");
    }
    // Reconstruct the same first-encounter mapping used by the original coordinator.
    std::map<std::filesystem::path, std::string> external_keys;
    for (const auto &stage : result.plan.stages) for (const auto &task : stage.tasks)
        for (const auto &input : task.inputs) if (!input.file.empty() && !external_keys.count(input.file))
            external_keys.emplace(input.file, "input-" + query + '-' + std::to_string(external_keys.size()));
    std::optional<std::string> depot;
    if (result.context) depot = result.context->depot.str();
    const auto check_depot = [&](const Endpoint &endpoint) {
        require(endpoint.port != 0, "missing original depot endpoint");
        if (!depot) depot = endpoint.str();
        require(*depot == endpoint.str(), "inconsistent original depot endpoint");
    };
    for (const auto &attempt : result.attempts) {
        const auto key = std::make_pair(attempt.identity.stage_id, attempt.identity.task_id);
        const auto found = planned.find(key);
        require(found != planned.end(), "attempt not in saved plan");
        result.next_attempt.at(key) = std::max(result.next_attempt.at(key), attempt.identity.attempt_id + 1);
        if (result.context) require(attempt.identity.attempt_id < result.context->options.max_attempts, "attempt exceeds original retry budget");
        if (!attempt.request) continue;
        const auto &spec = attempt.request->spec;
        const auto &stage = *found->second.first;
        const auto &task = *found->second.second;
        require(spec.inputs.size() == task.inputs.size(), "request input count differs from saved plan");
        auto expected = plan_task_spec(result.plan, stage, task, spec.identity, spec.output_directory);
        expected.inputs = spec.inputs;
        require(encode_task_spec(expected) == encode_task_spec(spec), "request differs from saved plan");
        for (const auto &binding : attempt.request->broadcast_inputs)
            require(std::any_of(task.input_ports.begin(), task.input_ports.end(), [&](const auto &port) {
                return (port.kind == PartitionReadKind::Broadcast || port.kind == PartitionReadKind::SkewBuild ||
                    port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight) && std::find(port.inputs.begin(), port.inputs.end(), binding.first) != port.inputs.end();
            }), "broadcast binding differs from saved read kind");
        std::vector<std::optional<TaskIdentity>> inputs(task.inputs.size());
        std::map<std::pair<uint32_t, uint32_t>, uint32_t> producer_versions;
        for (size_t i = 0; i < task.inputs.size(); ++i) {
            const auto &input = task.inputs[i];
            const auto &file = attempt.request->files[i];
            require(spec.inputs[i].uri == input.uri && spec.inputs[i].empty == input.empty && spec.inputs[i].range == input.range,
                    "request source differs from saved plan");
            if (!input.file.empty()) {
                require(file.origin == InputOrigin::Unknown || file.origin == InputOrigin::CoordinatorSource, "local source origin mismatch");
                require(file.key == external_keys.at(input.file) && file.fallback_key.empty(), "local source key mismatch");
                check_depot(file.owner);
            }
            if (!input.producer) continue;
            require(file.origin == InputOrigin::Unknown || file.origin == InputOrigin::ExchangeOutput, "producer origin mismatch");
            const auto source = artifacts.find(file.key);
            require(source != artifacts.end(), "input lacks a selected producer record");
            const auto &producer = *source->second.attempt;
            const auto &output = *source->second.file;
            const auto broadcast = attempt.request->broadcast_inputs.find(static_cast<uint32_t>(i));
            if (broadcast != attempt.request->broadcast_inputs.end()) {
                const auto index = static_cast<size_t>(&output - producer.selected->outputs.data());
                require(index < producer.output_sha256.size() && broadcast->second == producer.output_sha256[index],
                    "broadcast digest differs from selected producer receipt");
            }
            const auto proof = attempt.request->input_sha256.find(static_cast<uint32_t>(i));
            require(attempt.request->input_sha256.empty() || proof!=attempt.request->input_sha256.end(),
                "selected Exchange input lacks digest");
            if (proof != attempt.request->input_sha256.end()) {
                const auto index = static_cast<size_t>(&output - producer.selected->outputs.data());
                require(index < producer.output_sha256.size() && proof->second == producer.output_sha256[index],
                    "Exchange digest differs from selected producer receipt");
            }
            const auto &ref = *input.producer;
            require(producer.identity.stage_id == ref.stage_id && producer.identity.task_id == ref.task_id &&
                    output.partition == ref.partition && output.port == ref.port && file.owner.str() == producer.worker.str() &&
                    file.bytes == output.bytes && !producer.request->publication,
                    "input differs from selected producer");
            // Read legacy checkpoints, but new exchanges have no Master fallback.
            if (!file.fallback_key.empty()) {
                require(file.fallback_key == "mirror-" + file.key, "shuffle fallback key mismatch");
                check_depot(file.fallback);
            }
            const auto version = producer_versions.emplace(std::make_pair(ref.stage_id, ref.task_id), producer.identity.attempt_id);
            require(version.second || version.first->second == producer.identity.attempt_id,
                    "consumer mixes attempts of one producer");
            inputs[i] = producer.identity;
        }
        result.input_attempts.emplace(remote_task_key(attempt.identity), std::move(inputs));
    }
    return result;
}
LocalSelectionCheck check_local_selection(const std::filesystem::path &directory,
                                         const CoordinatorCheckpoint &checkpoint, const TaskIdentity &identity) {
    require(bool(checkpoint.lease), "recovery lease required");
    if (checkpoint.fence != QueryFence::None) return {{}, "query is fenced; reconcile terminal outcome before task recovery"};
    const auto found = std::find_if(checkpoint.attempts.begin(), checkpoint.attempts.end(),
        [&](const auto &attempt) { return attempt.identity == identity; });
    require(found != checkpoint.attempts.end(), "unknown attempt");
    if (!found->selected) return {{}, "attempt has no selected result"};
    if (found->invalidated) return {{}, "selected attempt is invalidated"};
    if (found->request->publication) return {{}, "published output requires Catalog and object verification"};
    auto manifest = *found->selected;
    if (found->output_sha256.size() != manifest.outputs.size()) return {{}, "legacy selection lacks content hashes"};
    const auto mirror = std::filesystem::absolute(directory).lexically_normal() / "mirror" / remote_task_key(identity);
    for (size_t i = 0; i < manifest.outputs.size(); ++i) {
        auto &file = manifest.outputs[i];
        file.path = mirror / output_file_name(manifest.operation, file.port, file.partition);
        try {
            const auto fingerprint = fingerprint_local_file(file.path);
            if (fingerprint.bytes != file.bytes || fingerprint.sha256 != found->output_sha256[i])
                return {{}, "selected mirror content changed"};
        } catch (const std::exception &error) {
            return {{}, std::string("selected mirror unavailable: ") + error.what()};
        }
    }
    return {std::move(manifest), {}};
}
LocalSelectionCheck fetch_remote_selection(const std::filesystem::path &directory,
                                          const CoordinatorCheckpoint &checkpoint, const TaskIdentity &identity,
                                          int timeout_ms) {
    require(bool(checkpoint.lease), "recovery lease required");
    if (checkpoint.fence != QueryFence::None) return {{}, "query is fenced; reconcile terminal outcome before task recovery"};
    require(timeout_ms > 0 && timeout_ms <= 60000, "invalid recovery timeout");
    const auto found = std::find_if(checkpoint.attempts.begin(), checkpoint.attempts.end(),
        [&](const auto &attempt) { return attempt.identity == identity; });
    require(found != checkpoint.attempts.end(), "unknown attempt");
    if (!found->selected || found->invalidated) return {{}, "attempt is unselected or invalidated"};
    if (found->request->publication) return {{}, "published output requires Catalog and object verification"};
    if (found->output_sha256.size() != found->selected->outputs.size()) return {{}, "legacy selection lacks content hashes"};
    std::filesystem::path staging;
    try {
        NetworkClient client(found->worker, timeout_ms);
        require(client.health() == found->incarnation, "original Worker incarnation changed");
        const auto status = client.status(found->incarnation, identity);
        require(status.state == "succeeded" && status.result &&
                encode_result_manifest(*status.result) == encode_result_manifest(*found->selected),
                "Worker result differs from saved selection");
        const auto recovered = std::filesystem::absolute(directory).lexically_normal() / "recovered";
        std::filesystem::create_directories(recovered);
        auto pattern = (recovered / (remote_task_key(identity) + "-XXXXXX")).string();
        const auto created = ::mkdtemp(pattern.data());
        require(created != nullptr, "cannot create recovery staging directory"); staging = created;
        auto manifest = *found->selected;
        for (size_t i = 0; i < manifest.outputs.size(); ++i) {
            auto &file = manifest.outputs[i];
            const auto downloaded = staging / ("download-" + std::to_string(i));
            client.download(file.path.filename().string(), file.bytes, downloaded);
            const auto fingerprint = fingerprint_local_file(downloaded);
            require(fingerprint.bytes == file.bytes && fingerprint.sha256 == found->output_sha256[i],
                    "downloaded output differs from selected content");
            file.path = staging / output_file_name(manifest.operation, file.port, file.partition);
            publish_local_file(downloaded, file.path);
            std::filesystem::remove(downloaded);
        }
        require(client.health() == found->incarnation, "Worker restarted during recovery download");
        write_result_manifest(staging / "manifest.tmp", manifest);
        publish_local_file(staging / "manifest.tmp", staging / "manifest.txt");
        std::filesystem::remove(staging / "manifest.tmp");
        return {std::move(manifest), {}};
    } catch (const PublicationUncertain &error) {
        // Retain uncertain local publication for inspection; never return it as reusable.
        return {{}, std::string("recovery publication uncertain: ") + error.what()};
    } catch (const std::exception &error) {
        if (!staging.empty()) { std::error_code ignored; std::filesystem::remove_all(staging, ignored); }
        return {{}, std::string("remote selection unavailable: ") + error.what()};
    }
}
namespace {
bool query_artifact(const std::string &name) {
    return name == "result.parquet" || name == "result-files.txt" || name == "result-remote.txt" || name == "table-output/selected.txt" || name == "table-output/selected-remote.txt";
}
std::string publication_text(const std::string &query, const std::string &artifact, const FileFingerprint &hash) {
    std::ostringstream out;
    out << "CSPARK_QUERY_PUBLICATION 1\n" << std::quoted(query) << ' ' << std::quoted(artifact) << ' '
        << hash.bytes << ' ' << std::quoted(hash.sha256) << '\n';
    return out.str();
}
struct PublicationReceipt { std::string artifact; FileFingerprint hash; };
PublicationReceipt read_publication_receipt(const std::filesystem::path &directory, const std::string &expected_query) {
        const auto receipt = directory / "publication.receipt";
        require(std::filesystem::file_size(receipt) <= 4096, "publication receipt too large");
        const auto before = fingerprint_local_file(receipt);
        require(before.bytes <= 4096, "publication receipt too large");
        std::ifstream in(receipt, std::ios::binary);
        std::string text(static_cast<size_t>(before.bytes), '\0');
        in.read(text.data(), static_cast<std::streamsize>(text.size()));
        require(bool(in) && in.peek() == std::char_traits<char>::eof(), "publication receipt size changed");
        const auto after = fingerprint_local_file(receipt);
        require(before.bytes == after.bytes && before.sha256 == after.sha256, "publication receipt changed");
        std::istringstream fields(text);
        std::string magic, version, query, artifact, size, digest;
        require(bool(fields >> magic >> version >> std::quoted(query) >> std::quoted(artifact) >> size >> std::quoted(digest)),
                "incomplete publication receipt");
        uint64_t bytes = 0;
        const auto parsed = std::from_chars(size.data(), size.data() + size.size(), bytes);
        require(parsed.ec == std::errc{} && parsed.ptr == size.data() + size.size(), "invalid publication size");
        require(magic == "CSPARK_QUERY_PUBLICATION" && version == "1" && query == expected_query && query_artifact(artifact) &&
                digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos &&
                text == publication_text(query, artifact, {bytes, digest}), "invalid publication receipt identity/format");
        return {artifact, {bytes, digest}};
}
}
void save_query_publication(const std::filesystem::path &directory, const std::string &query,
                            const std::string &artifact, const std::filesystem::path &staged) {
    require(query_artifact(artifact), "unsupported query artifact");
    require(read_query_fence(directory, query) == QueryFence::Publishing, "publication intent required");
    const auto text = publication_text(query, artifact, fingerprint_local_file(staged));
    const auto temporary = directory / "publication.receipt.tmp";
    require(!std::filesystem::exists(temporary) && !std::filesystem::exists(directory / "publication.receipt"),
            "publication receipt already exists");
    { std::ofstream out(temporary, std::ios::binary); out << text; out.close(); require(bool(out), "cannot stage publication receipt"); }
    publish_local_file(temporary, directory / "publication.receipt");
    std::filesystem::remove(temporary);
}
std::vector<std::filesystem::path> read_partitioned_result(const std::filesystem::path &directory,
                                                          const std::string &query) {
    const auto path = directory / "result-files.txt";
    require(std::filesystem::is_regular_file(std::filesystem::symlink_status(path)), "invalid result marker file");
    const auto before = fingerprint_local_file(path);
    require(before.bytes > 0 && before.bytes <= 4 * 1024 * 1024, "result marker exceeds limit");
    std::string text(static_cast<size_t>(before.bytes), '\0');
    { std::ifstream in(path, std::ios::binary); in.read(text.data(), static_cast<std::streamsize>(text.size()));
      require(bool(in) && in.peek() == std::char_traits<char>::eof(), "result marker size changed"); }
    const auto after = fingerprint_local_file(path);
    require(before.bytes == after.bytes && before.sha256 == after.sha256 && text.find('\0') == std::string::npos,
            "result marker changed or contains NUL");
    std::istringstream in(text);
    std::string magic, version, identity, count_text;
    require(bool(in >> magic >> version >> std::quoted(identity) >> count_text) &&
            magic == "CSPARK_RESULT_FILES" && version == "1" && identity == query, "invalid result marker identity");
    auto integer = [](const std::string &value) {
        uint64_t result = 0;
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
        require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid result marker integer");
        return result;
    };
    const auto count = integer(count_text);
    require(count > 0 && count <= 10000, "invalid result marker count");
    require(std::filesystem::is_directory(std::filesystem::symlink_status(directory / "result-data")), "invalid result directory");
    std::vector<std::filesystem::path> result;
    for (uint64_t i = 0; i < count; ++i) {
        std::string name, bytes, digest;
        require(bool(in >> std::quoted(name) >> bytes >> std::quoted(digest)) &&
                name == "result-data/" + std::to_string(i) + ".parquet" && digest.size() == 64 &&
                digest.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid result payload entry");
        const auto file = directory / name;
        require(std::filesystem::is_regular_file(std::filesystem::symlink_status(file)), "invalid result payload file");
        const auto hash = fingerprint_local_file(file);
        require(hash.bytes == integer(bytes) && hash.sha256 == digest, "result payload differs from marker");
        result.push_back(file);
    }
    in >> std::ws;
    require(in.eof(), "trailing result marker content");
    return result;
}
std::vector<RemoteResultFile> read_remote_result(const std::filesystem::path &directory, const std::string &query) {
    const auto path=directory/"result-remote.txt";
    const auto before=fingerprint_local_file(path);
    require(before.bytes>0 && before.bytes<=4*1024*1024,"remote result marker exceeds limit");
    std::string text(static_cast<size_t>(before.bytes),'\0');
    {std::ifstream in(path,std::ios::binary);in.read(text.data(),static_cast<std::streamsize>(text.size()));
        require(bool(in) && in.peek()==EOF,"remote result marker size changed");}
    const auto after=fingerprint_local_file(path);
    require(before.bytes==after.bytes && before.sha256==after.sha256 && text.find('\0')==std::string::npos,
        "remote result marker changed");
    std::istringstream in(text);std::string magic,version,count_text;
    require(bool(in>>magic>>version) && magic=="CSPARK_REMOTE_RESULT" && version=="1" &&
        wire_text::quoted(in)==query,"invalid remote result marker identity");
    require(bool(in>>count_text),"missing remote result count");
    const auto count=wire_text::integer(count_text,10000);require(count>0,"empty remote result selection");
    const auto number=[&](uint64_t limit) {std::string value;require(bool(in>>value),"missing remote result number");return wire_text::integer(value,limit);};
    std::vector<RemoteResultFile> files;std::set<std::string> seen;
    for(uint64_t i=0;i<count;++i) {
        RemoteResultFile file;file.identity.query_id=query;
        file.identity.stage_id=static_cast<uint32_t>(number(UINT32_MAX));
        file.identity.task_id=static_cast<uint32_t>(number(UINT32_MAX));
        file.identity.attempt_id=static_cast<uint32_t>(number(UINT32_MAX));
        file.output=static_cast<uint32_t>(number(9999));
        file.owner=Endpoint::parse(wire_text::quoted(in));file.incarnation=wire_text::quoted(in);file.key=wire_text::quoted(in);
        file.bytes=number(UINT64_MAX);file.sha256=wire_text::quoted(in);
        require(wire_text::valid_key(file.incarnation) && file.key==remote_task_key(file.identity)+"-result-"+std::to_string(file.output)+"-held" &&
            wire_text::valid_key(file.key) && file.sha256.size()==64 && file.sha256.find_first_not_of("0123456789abcdef")==std::string::npos &&
            seen.insert(file.key).second,"invalid or duplicate remote result reference");
        files.push_back(std::move(file));
    }
    wire_text::finish(in);return files;
}
QueryPublicationCheck check_query_publication(const std::filesystem::path &directory,
                                             const CoordinatorCheckpoint &checkpoint) {
    require(bool(checkpoint.lease), "recovery lease required");
    if (checkpoint.fence != QueryFence::Publishing) return {{}, "query did not enter publication"};
    try {
        const auto saved = read_publication_receipt(directory, checkpoint.query_id);
        const auto &artifact = saved.artifact;
        if (checkpoint.context && checkpoint.context->mode == QueryExecutionMode::PartitionedQuery)
            require(artifact == "result-files.txt", "partitioned context requires partitioned publication");
        if (checkpoint.context && checkpoint.context->mode == QueryExecutionMode::RemotePartitionedQuery)
            require(artifact == "result-remote.txt", "remote partitioned context requires remote publication");
        const auto bytes = saved.hash.bytes;
        const auto &digest = saved.hash.sha256;
        const auto path = std::filesystem::absolute(directory).lexically_normal() / artifact;
        const auto actual = fingerprint_local_file(path);
        require(actual.bytes == bytes && actual.sha256 == digest, "published artifact differs from prepared content");
        if (artifact == "result-files.txt") {
            require(checkpoint.context && checkpoint.context->mode == QueryExecutionMode::PartitionedQuery, "result mode differs from context");
            read_partitioned_result(directory, checkpoint.query_id);
        }
        if (artifact == "result-remote.txt") {
            require(checkpoint.context && checkpoint.context->mode==QueryExecutionMode::RemotePartitionedQuery,"remote result mode differs from context");
            const auto files=read_remote_result(directory,checkpoint.query_id);
            std::map<std::string,RemoteResultFile> expected;
            std::set<uint32_t> planned_tasks,selected_tasks;
            for(const auto &stage:checkpoint.plan.stages) if(stage.id==checkpoint.plan.result_stage)
                for(const auto &task:stage.tasks)planned_tasks.insert(task.id);
            require(!planned_tasks.empty(),"remote result stage missing");
            for(const auto &attempt:checkpoint.attempts) {
                if(attempt.invalidated || !attempt.selected || attempt.identity.stage_id!=checkpoint.plan.result_stage)continue;
                require(planned_tasks.count(attempt.identity.task_id) && selected_tasks.insert(attempt.identity.task_id).second,
                    "remote result task selection differs from effective plan");
                for(size_t i=0;i<attempt.selected->outputs.size();++i) {
                    const auto &output=attempt.selected->outputs[i];if(output.port!=checkpoint.plan.result_port)continue;
                    require(i<attempt.output_sha256.size(),"remote result lacks selected digest");
                    const auto key=remote_task_key(attempt.identity)+"-result-"+std::to_string(i)+"-held";
                    require(expected.emplace(key,RemoteResultFile{attempt.identity,static_cast<uint32_t>(i),attempt.worker,
                        attempt.incarnation,key,output.bytes,attempt.output_sha256[i]}).second,"duplicate remote result proof");
                }
            }
            require(planned_tasks==selected_tasks && expected.size()==files.size(),"remote result selection differs from receipts");
            for(const auto &file:files) {
                const auto found=expected.find(file.key);
                require(found!=expected.end() && found->second.owner.str()==file.owner.str() && found->second.incarnation==file.incarnation &&
                    found->second.bytes==file.bytes && found->second.sha256==file.sha256,"remote result differs from selected receipt");
            }
        }
        return {PublishedQueryArtifact{path, artifact == "table-output/selected.txt" || artifact == "table-output/selected-remote.txt",
            artifact == "result-remote.txt"}, {}};
    } catch (const std::exception &error) {
        return {{}, std::string("query publication unconfirmed: ") + error.what()};
    }
}
QueryPublicationCheck resume_query_publication(const std::filesystem::path &directory,
                                              const CoordinatorCheckpoint &checkpoint) {
    require(bool(checkpoint.lease), "recovery lease required");
    if (checkpoint.fence != QueryFence::Publishing) return {{}, "query did not enter publication"};
    try {
        require(read_query_fence(directory, checkpoint.query_id) == QueryFence::Publishing, "publication intent changed");
        const auto confirmed = check_query_publication(directory, checkpoint);
        if (confirmed.artifact) return confirmed;
        const auto receipt = read_publication_receipt(directory, checkpoint.query_id);
        const auto target = std::filesystem::absolute(directory).lexically_normal() / receipt.artifact;
        require(!std::filesystem::exists(std::filesystem::symlink_status(target)), "unconfirmed destination already exists; will not overwrite");
        const auto staged_name = receipt.artifact == "result.parquet" ? "result.tmp.parquet" :
            (receipt.artifact == "result-files.txt" ? "result-files.tmp" :
                (receipt.artifact == "result-remote.txt" ? "result-remote.tmp" :
                    (receipt.artifact == "table-output/selected.txt" ? "table-selected.tmp" : "remote-table-selected.tmp")));
        const auto staged = directory / staged_name;
        const auto actual = fingerprint_local_file(staged);
        require(actual.bytes == receipt.hash.bytes && actual.sha256 == receipt.hash.sha256,
                "staged artifact differs from prepared content");
        publish_local_file(staged, target);
        return check_query_publication(directory, checkpoint);
    } catch (const std::exception &error) {
        return {{}, std::string("publication recovery unconfirmed: ") + error.what()};
    }
}
} // namespace cspark
