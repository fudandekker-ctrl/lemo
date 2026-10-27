#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <charconv>
#include "cspark/master/control_timings.hpp"
#include <fstream>
#include <iomanip>
#include <map>
#include <set>
#include <sstream>

namespace cspark {
namespace {
constexpr uint64_t maximum_bytes = 1024 * 1024;
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(std::string("attempt checkpoint: ") + message);
}
std::string read_file(const std::filesystem::path &path, ControlTimings *timings = nullptr) {
    std::optional<ControlTimings::Scope> timer; if (timings) timer.emplace(*timings, ControlTimings::CheckpointRead);
    require(std::filesystem::file_size(path) <= maximum_bytes, "file too large");
    const auto before = fingerprint_local_file(path);
    require(before.bytes <= maximum_bytes, "file too large");
    std::ifstream in(path, std::ios::binary);
    std::string text(static_cast<size_t>(before.bytes), '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(in) && in.peek() == std::char_traits<char>::eof(), "file size changed");
    const auto after = fingerprint_local_file(path);
    require(before.bytes == after.bytes && before.sha256 == after.sha256, "file changed");
    require(text.find('\0') == std::string::npos, "NUL in checkpoint");
    return text;
}
void write_file(const std::filesystem::path &path, const std::string &text, ControlTimings *timings = nullptr) {
    std::optional<ControlTimings::Scope> timer; if (timings) timer.emplace(*timings, ControlTimings::CheckpointWrite);
    require(text.size() <= maximum_bytes && text.find('\0') == std::string::npos, "invalid payload");
    require(!std::filesystem::exists(path) && !std::filesystem::exists(path.string()+".tmp"), "checkpoint already exists");
    PublicationTimings publication;
    publish_local_bytes(text, path, timings ? &publication : nullptr);
    if (timings) { timings->observe(ControlTimings::CheckpointFileSync, publication.file_sync_ns);
        timings->observe(ControlTimings::CheckpointDirectorySync, publication.directory_sync_ns); }
}
std::string quoted(std::istream &in) {
    in >> std::ws; require(in.peek() == '"', "expected quoted field");
    std::string value; require(bool(in >> std::quoted(value)), "invalid quoted field"); return value;
}
uint32_t number(std::istream &in) {
    std::string value; require(bool(in >> value), "missing integer"); uint32_t result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid integer"); return result;
}
AttemptCheckpoint reservation(const std::filesystem::path &path, const std::string &query, ControlTimings *timings = nullptr) {
    std::istringstream in(read_file(path, timings)); std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_ATTEMPT" && number(in) == 1, "unsupported version");
    AttemptCheckpoint result;
    result.identity.query_id = quoted(in);
    require(!query.empty() && result.identity.query_id == query, "query identity mismatch");
    result.identity.stage_id = number(in); result.identity.task_id = number(in); result.identity.attempt_id = number(in);
    require(result.identity.attempt_id < UINT32_MAX, "attempt counter exhausted");
    result.worker = Endpoint::parse(quoted(in)); result.incarnation = quoted(in);
    require(!result.incarnation.empty(), "empty incarnation");
    in >> std::ws; require(in.eof(), "trailing fields");
    require(path.filename() == task_name(result.identity) + ".reservation", "filename identity mismatch");
    return result;
}
void validate_selection(const RemoteTask &request, const ResultManifest &result, const std::string &digest) {
    const auto &spec = request.spec;
    require(result.identity == spec.identity && result.operation == spec.operation, "selection identity/operation mismatch");
    require(request.publication ? digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos
                                : digest.empty(), "selection publication digest mismatch");
    validate_result_layout(spec, result);
    for (const auto &file : result.outputs) {
        require(file.path == std::filesystem::path("/objects") /
                (remote_task_key(spec.identity) + output_suffix(spec.operation, file.port, file.partition)), "unexpected selected artifact");
    }
}
void validate_hashes(const ResultManifest &result, const std::string &publication, const std::vector<std::string> &hashes) {
    require(hashes.size() == result.outputs.size(), "missing output hashes");
    for (const auto &hash : hashes)
        require(hash.size() == 64 && hash.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid output hash");
    if (!publication.empty()) require(hashes.size() == 1 && hashes[0] == publication, "publication hash differs from output hash");
}
void read_selection(const std::filesystem::path &path, AttemptCheckpoint &checkpoint) {
    require(checkpoint.request.has_value(), "selection without request");
    std::istringstream in(read_file(path)); std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_SELECTION", "invalid selection header");
    const auto version = number(in); require(version == 1 || version == 2, "unsupported selection version");
    auto manifest = decode_result_manifest(quoted(in)); auto digest = quoted(in);
    if (version == 2) {
        const auto count = number(in); require(count <= 10000, "too many output hashes");
        for (uint32_t i = 0; i < count; ++i) checkpoint.output_sha256.push_back(quoted(in));
        validate_hashes(manifest, digest, checkpoint.output_sha256);
    }
    in >> std::ws; require(in.eof(), "trailing selection fields");
    validate_selection(*checkpoint.request, manifest, digest);
    checkpoint.selected = std::move(manifest); checkpoint.publication_sha256 = std::move(digest);
}
std::string invalidation(const TaskIdentity &id) {
    std::ostringstream out;
    out << "CSPARK_INVALIDATION 1\n" << std::quoted(id.query_id) << ' ' << id.stage_id << ' '
        << id.task_id << ' ' << id.attempt_id << '\n';
    return out.str();
}
}
bool is_attempt_checkpoint_staging(const std::filesystem::path &path) {
    if (path.extension() == ".tmp") return true;
    const auto name = path.filename().string(); const std::string prefix = ".cspark-publish-";
    if (name.compare(0, prefix.size(), prefix) != 0) return false;
    const auto split = name.find('-', prefix.size());
    if (split == std::string::npos) return false;
    for (const auto &token : {name.substr(prefix.size(), split - prefix.size()), name.substr(split + 1)}) {
        uint32_t value = 0;
        const auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
        if (token.empty() || parsed.ec != std::errc{} || parsed.ptr != token.data() + token.size()) return false;
    }
    return true;
}
std::shared_ptr<const AttemptReservation> reserve_attempt(const std::filesystem::path &directory, const TaskIdentity &identity,
                     const Endpoint &worker, const std::string &incarnation, ControlTimings *timings) {
    require(!identity.query_id.empty() && !incarnation.empty() && identity.attempt_id < UINT32_MAX, "invalid identity");
    Endpoint::parse(worker.str());
    std::ostringstream out;
    out << "CSPARK_ATTEMPT 1\n" << std::quoted(identity.query_id) << ' ' << identity.stage_id << ' '
        << identity.task_id << ' ' << identity.attempt_id << ' ' << std::quoted(worker.str()) << ' '
        << std::quoted(incarnation) << '\n';
    std::filesystem::create_directories(directory);
    auto saved = std::shared_ptr<const AttemptReservation>(new AttemptReservation(directory, identity));
    write_file(directory / (task_name(identity) + ".reservation"), out.str(), timings);
    return saved;
}
std::shared_ptr<const SavedAttemptRequest> save_attempt_request(const std::filesystem::path &directory, const RemoteTask &request, ControlTimings *timings) {
    const auto checkpoint = reservation(directory / (task_name(request.spec.identity) + ".reservation"), request.spec.identity.query_id, timings);
    require(checkpoint.identity == request.spec.identity, "request identity mismatch");
    return AttemptReservation(directory, checkpoint.identity).save_request(request, timings);
}
std::shared_ptr<const SavedAttemptRequest> AttemptReservation::save_request(const RemoteTask &request, ControlTimings *timings) const {
    require(identity_ == request.spec.identity, "request identity mismatch");
    const auto &directory = directory_;
    std::string encoded;
    { std::optional<ControlTimings::Scope> timer; if (timings) timer.emplace(*timings, ControlTimings::CheckpointEncode); encoded = encode_remote_task(request); }
    // Independent decode breaks all caller expression aliases. It is the exact
    // request that recovery would read, not a caller-minted validation marker.
    RemoteTask decoded;
    { std::optional<ControlTimings::Scope> timer; if (timings) timer.emplace(*timings, ControlTimings::CheckpointDecode); decoded = decode_remote_task(encoded); }
    auto saved = std::shared_ptr<const SavedAttemptRequest>(new SavedAttemptRequest(directory, std::move(decoded)));
    write_file(directory / (task_name(request.spec.identity) + ".remote"), encoded, timings);
    return saved;
}
namespace {
void publish_selection(const std::filesystem::path &directory, const RemoteTask &request,
                       const ResultManifest &result, const std::string &digest,
                       const std::vector<std::string> &hashes, ControlTimings *timings) {
    const auto name = task_name(result.identity);
    validate_selection(request, result, digest);
    validate_hashes(result, digest, hashes);
    require(!std::filesystem::exists(directory / (name + ".invalidated")), "attempt already invalidated");
    std::ostringstream out;
    out << "CSPARK_SELECTION 2\n" << std::quoted(encode_result_manifest(result)) << '\n' << std::quoted(digest)
        << '\n' << hashes.size() << '\n';
    for (const auto &hash : hashes) out << std::quoted(hash) << '\n';
    write_file(directory / (name + ".selected"), out.str(), timings);
}
}
void SavedAttemptRequest::select(const ResultManifest &result, const std::string &digest,
                                const std::vector<std::string> &hashes, ControlTimings *timings) const {
    // The scheduler owns this query namespace under its QueryDirectoryLease.
    // Invalidations remain durable authority, checked even on the live path.
    publish_selection(directory_, request_, result, digest, hashes, timings);
}
void save_attempt_selection(const std::filesystem::path &directory, const ResultManifest &result, const std::string &digest,
                            const std::vector<std::string> &hashes, ControlTimings *timings) {
    const auto name = task_name(result.identity);
    const auto checkpoint = reservation(directory / (name + ".reservation"), result.identity.query_id, timings);
    require(checkpoint.identity == result.identity, "selection reservation mismatch");
    const auto wire = read_file(directory / (name + ".remote"), timings);
    RemoteTask request;
    { std::optional<ControlTimings::Scope> timer; if (timings) timer.emplace(*timings, ControlTimings::CheckpointDecode); request = decode_remote_task(wire); }
    publish_selection(directory, request, result, digest, hashes, timings);
}
void invalidate_attempt_selection(const std::filesystem::path &directory, const TaskIdentity &identity) {
    const auto name = task_name(identity);
    auto checkpoint = reservation(directory / (name + ".reservation"), identity.query_id);
    require(checkpoint.identity == identity, "invalidation reservation mismatch");
    checkpoint.request = decode_remote_task(read_file(directory / (name + ".remote")));
    read_selection(directory / (name + ".selected"), checkpoint);
    write_file(directory / (name + ".invalidated"), invalidation(identity));
}
std::vector<AttemptCheckpoint> load_attempt_checkpoints(const std::filesystem::path &directory,
                                                      const std::string &expected_query) {
    require(!expected_query.empty(), "empty query identity");
    std::map<std::string, AttemptCheckpoint> checkpoints;
    std::vector<std::filesystem::path> requests, selections, invalidations;
    uint64_t entries = 0, bytes = 0;
    // Missing directory is an error: the caller must distinguish pre-dispatch state explicitly.
    for (const auto &entry : std::filesystem::directory_iterator(directory)) {
        require(++entries <= 100000, "too many files");
        const auto path = entry.path();
        if (is_attempt_checkpoint_staging(path)) continue; // Only canonical names can authorize dispatch/selection.
        require(path.extension() == ".reservation" || path.extension() == ".remote" ||
                path.extension() == ".selected" || path.extension() == ".invalidated", "unexpected file");
        const auto size = std::filesystem::file_size(path);
        require(size <= maximum_bytes, "file too large"); bytes += size;
        require(bytes <= 64 * 1024 * 1024, "checkpoint set too large");
        if (path.extension() == ".remote") requests.push_back(path);
        else if (path.extension() == ".selected") selections.push_back(path);
        else if (path.extension() == ".invalidated") invalidations.push_back(path);
        else {
            auto item = reservation(path, expected_query);
            require(checkpoints.emplace(task_name(item.identity), std::move(item)).second, "duplicate attempt");
        }
    }
    for (const auto &path : requests) {
        const auto found = checkpoints.find(path.stem().string());
        require(found != checkpoints.end(), "request without reservation");
        auto request = decode_remote_task(read_file(path));
        require(request.spec.identity == found->second.identity, "request identity mismatch");
        found->second.request = std::move(request);
    }
    for (const auto &path : selections) {
        const auto found = checkpoints.find(path.stem().string());
        require(found != checkpoints.end(), "selection without reservation");
        read_selection(path, found->second);
    }
    for (const auto &path : invalidations) {
        const auto found = checkpoints.find(path.stem().string());
        require(found != checkpoints.end() && found->second.selected.has_value(), "invalidation without selection");
        require(read_file(path) == invalidation(found->second.identity), "invalid invalidation identity/format");
        found->second.invalidated = true;
    }
    std::vector<AttemptCheckpoint> result;
    for (auto &entry : checkpoints) result.push_back(std::move(entry.second));
    return result;
}
} // namespace cspark
