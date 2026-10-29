#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/planning.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <iomanip>
#include <set>
#include <sstream>
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>

namespace cspark {
namespace {
constexpr uint64_t max_bytes = 8 * 1024 * 1024;
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(std::string("execution context: ") + message);
}
std::set<std::filesystem::path> sources(const ExecutionPlan &plan) {
    std::set<std::filesystem::path> result;
    for (const auto &stage : plan.stages) for (const auto &task : stage.tasks)
        for (const auto &input : task.inputs) if (!input.file.empty()) result.insert(input.file);
    require(result.size() <= 10000, "too many local sources"); return result;
}
const char *mode_name(QueryExecutionMode mode) {
    switch (mode) {
    case QueryExecutionMode::Query: return "query";
    case QueryExecutionMode::PartitionedQuery: return "partitioned_query";
    case QueryExecutionMode::RemotePartitionedQuery: return "remote_partitioned_query";
    case QueryExecutionMode::LocalTable: return "local_table";
    case QueryExecutionMode::RemoteTable: return "remote_table";
    }
    throw std::runtime_error("execution context: unknown mode");
}
void validate(const QueryExecutionContext &context, const ExecutionPlan &plan) {
    validate_output_action(plan,context.mode == QueryExecutionMode::LocalTable || context.mode == QueryExecutionMode::RemoteTable);
    const auto &o = context.options;
    require(o.max_attempts > 0 && o.max_attempts <= 1000 && o.rpc_timeout_ms > 0 && o.rpc_timeout_ms <= 60000 &&
            o.task_timeout_ms > 0 && o.task_timeout_ms <= 3600000 && o.admission_timeout_ms > 0 &&
            o.admission_timeout_ms <= 3600000, "invalid retry/timeouts");
    Endpoint::parse(Endpoint{o.advertise_host, 1}.str()); Endpoint::parse(context.depot.str()); mode_name(context.mode);
    if (context.mode == QueryExecutionMode::PartitionedQuery || context.mode == QueryExecutionMode::RemotePartitionedQuery) {
        require(plan.result_sql == "SELECT * FROM input", "partitioned result requires identity projection");
        for (const auto &stage : plan.stages)
            require(!is_table_output(stage), "partitioned query cannot publish table writes");
    }
    if (context.mode == QueryExecutionMode::LocalTable || context.mode == QueryExecutionMode::RemoteTable) {
        bool sink = false;
        for (const auto &stage : plan.stages) if (stage.id == plan.result_stage) sink = is_table_output(stage);
        require(sink && plan.result_sql == "SELECT * FROM input", "table mode does not match plan");
    }
    const auto expected = sources(plan);
    require(expected.size() == context.local_inputs.size(), "source set differs from plan");
    for (const auto &entry : context.local_inputs)
        require(expected.count(entry.first) && entry.second.sha256.size() == 64 &&
                entry.second.sha256.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid source fingerprint");
}
uint64_t number(std::istream &in, uint64_t maximum) {
    std::string token; require(bool(in >> token), "missing integer"); uint64_t value = 0;
    const auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
    require(parsed.ec == std::errc{} && parsed.ptr == token.data() + token.size() && value <= maximum, "invalid integer"); return value;
}
std::string quoted(std::istream &in) {
    in >> std::ws; require(in.peek() == '"', "expected quoted field");
    std::string value; require(bool(in >> std::quoted(value)) && value.find('\0') == std::string::npos, "invalid quoted field"); return value;
}
}
void save_execution_context(const std::filesystem::path &directory, const std::string &query,
                            const ExecutionPlan &plan, const NetworkOptions &options,
                            QueryExecutionMode mode, const Endpoint &depot) {
    require(!query.empty() && query.size() <= 80 && query.find('\0') == std::string::npos, "invalid query identity");
    QueryExecutionContext context{mode, options, depot, {}};
    for (const auto &path : sources(plan)) context.local_inputs.emplace(path, fingerprint_local_file(path));
    validate(context, plan);
    std::ostringstream out;
    out << "CSPARK_EXECUTION_CONTEXT " << (options.aqe_enabled ? 1 : 2) << '\n' << std::quoted(query) << ' ' << mode_name(mode) << '\n'
        << options.max_attempts << ' ' << options.rpc_timeout_ms << ' ' << options.task_timeout_ms << ' '
        << options.admission_timeout_ms << ' ' << std::quoted(options.advertise_host) << ' ' << std::quoted(depot.str()) << '\n';
    if (!options.aqe_enabled) out << "aqe 0\n";
    out << context.local_inputs.size() << '\n';
    for (const auto &entry : context.local_inputs)
        out << std::quoted(entry.first.string()) << ' ' << entry.second.bytes << ' ' << std::quoted(entry.second.sha256) << '\n';
    const auto text = out.str(); require(text.size() <= max_bytes, "context too large");
    const auto temporary = directory / "execution.context.tmp";
    require(!std::filesystem::exists(temporary) && !std::filesystem::exists(directory / "execution.context"), "context already exists");
    { std::ofstream file(temporary, std::ios::binary); file << text; file.close(); require(bool(file), "context write failed"); }
    publish_local_file(temporary, directory / "execution.context"); std::filesystem::remove(temporary);
}
QueryExecutionContext read_execution_context(const std::filesystem::path &directory, const std::string &query,
                                           const ExecutionPlan &plan) {
    const auto path = directory / "execution.context";
    require(std::filesystem::file_size(path) <= max_bytes, "context too large");
    const auto before = fingerprint_local_file(path); require(before.bytes <= max_bytes, "context too large");
    std::ifstream file(path, std::ios::binary); std::string text(static_cast<size_t>(before.bytes), '\0');
    file.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(file) && file.peek() == std::char_traits<char>::eof(), "context size changed");
    const auto after = fingerprint_local_file(path);
    require(before.bytes == after.bytes && before.sha256 == after.sha256 && text.find('\0') == std::string::npos, "context changed or contains NUL");
    std::istringstream in(text); std::string magic, mode;
    require(bool(in >> magic) && magic == "CSPARK_EXECUTION_CONTEXT", "unsupported context magic");
    const auto version = number(in, 2);
    require(version == 1 || version == 2, "unsupported context version");
    require(!query.empty() && quoted(in) == query, "query identity mismatch"); require(bool(in >> mode), "missing mode");
    QueryExecutionContext result;
    if (mode == "query") result.mode = QueryExecutionMode::Query;
    else if (mode == "partitioned_query") result.mode = QueryExecutionMode::PartitionedQuery;
    else if (mode == "remote_partitioned_query") result.mode = QueryExecutionMode::RemotePartitionedQuery;
    else if (mode == "local_table") result.mode = QueryExecutionMode::LocalTable;
    else if (mode == "remote_table") result.mode = QueryExecutionMode::RemoteTable;
    else throw std::runtime_error("execution context: unknown mode");
    auto &o = result.options;
    o.max_attempts = static_cast<uint32_t>(number(in, 1000));
    o.rpc_timeout_ms = static_cast<int>(number(in, 60000)); o.task_timeout_ms = static_cast<int>(number(in, 3600000));
    o.admission_timeout_ms = static_cast<int>(number(in, 3600000)); o.advertise_host = quoted(in);
    result.depot = Endpoint::parse(quoted(in));
    if (version == 2) { std::string field; require(bool(in >> field) && field == "aqe", "missing AQE setting"); o.aqe_enabled = number(in, 1) != 0; }
    const auto count = number(in, 10000);
    for (uint64_t i = 0; i < count; ++i) {
        const auto source = quoted(in); const auto bytes = number(in, UINT64_MAX); const auto digest = quoted(in);
        require(result.local_inputs.emplace(source, FileFingerprint{bytes, digest}).second, "duplicate source");
    }
    in >> std::ws; require(in.eof(), "trailing data"); validate(result, plan); return result;
}
void verify_execution_inputs(const QueryExecutionContext &context) {
    for (const auto &entry : context.local_inputs) {
        const auto actual = fingerprint_local_file(entry.first);
        require(actual.bytes == entry.second.bytes && actual.sha256 == entry.second.sha256, "local input changed since original execution");
    }
}
namespace {
constexpr uint64_t adaptive_file_limit = 32ULL*1024*1024;
constexpr uint64_t adaptive_total_limit = 64ULL*1024*1024;
std::string adaptive_text(const std::filesystem::path &directory, const ExecutionPlan &original,
    const Materialization &source, const CoalescedResultPlan &decision, const Materialization *secondary,
    std::string *plan_wire = nullptr, AqeTelemetry *telemetry = nullptr, ExecutionPlan *validated = nullptr,
    const std::string *memory_original_sha256 = nullptr, const NativeAdaptiveInspector &inspector = {}) {
    require(bool(decision.secondary_source) == bool(secondary), "adaptive source count mismatch");
    require(unsigned(decision.broadcast_right)+unsigned(decision.skew_left)+unsigned(decision.skew_pair)+unsigned(decision.skew_consumers) <= 1, "ambiguous adaptive transformation");
    require(!(decision.broadcast_right || decision.skew_left || decision.skew_pair || decision.skew_consumers) || secondary, "Join decision requires both sources");
    AqeTelemetry::Scope candidate_timer(telemetry, AqeTelemetry::RecordCandidate);
    const auto candidate = decision.skew_consumers ? split_skew_join_with_consumers(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        decision.skew_pair ? split_paired_skew_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        decision.skew_left ? split_skew_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        decision.broadcast_right ? broadcast_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        secondary ? coalesce_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        coalesce_stage_partitions(original, decision.consumer_stage, source, decision.target_bytes);
    require(candidate.has_value() && candidate->producer_generation == decision.producer_generation &&
        candidate->producer_stage == decision.producer_stage && candidate->original_plan_sha256 == decision.original_plan_sha256 &&
        candidate->broadcast_right == decision.broadcast_right && candidate->skew_left == decision.skew_left && candidate->skew_pair == decision.skew_pair && candidate->skew_consumers == decision.skew_consumers && candidate->revised_stages == decision.revised_stages && candidate->task_groups == decision.task_groups &&
        candidate->selected == decision.selected && candidate->query_id == decision.query_id, "adaptive decision differs from materialization");
    candidate_timer.stop();
    AqeTelemetry::Scope encode_timer(telemetry, AqeTelemetry::RecordPlanEncode);
    auto encoded_plan = encode_plan(decision.plan, decision.query_id, validated);
    encode_timer.stop();
    AqeTelemetry::Scope candidate_check(telemetry, AqeTelemetry::RecordCandidateCheck);
    require(same_adaptive_plan(candidate->plan, decision.plan), "adaptive decision differs from materialization");
    if (secondary) require(candidate->secondary_source && candidate->secondary_source->stage == decision.secondary_source->stage &&
        candidate->secondary_source->generation == decision.secondary_source->generation &&
        candidate->secondary_source->selected == decision.secondary_source->selected, "adaptive secondary source mismatch");
    candidate_check.stop();
    AqeTelemetry::Scope base_digest(telemetry, AqeTelemetry::RecordBaseDigest);
    require((memory_original_sha256 ? *memory_original_sha256 : fingerprint_local_file(directory / "execution.plan").sha256) == decision.original_plan_sha256,
        "adaptive original plan digest mismatch");
    base_digest.stop();
    AqeTelemetry::Scope payload_encode(telemetry, AqeTelemetry::RecordPayloadEncode);
    std::ostringstream out;
    out << "CSPARK_RESULT_COALESCING " << (decision.skew_consumers ? 7 : (decision.skew_pair ? 6 : (decision.skew_left ? 5 : (decision.broadcast_right ? 4 : (secondary ? 3 : 2))))) << '\n' << std::quoted(decision.query_id) << ' '
        << std::quoted(decision.original_plan_sha256) << ' ';
    if (decision.skew_consumers) out << std::quoted("skew_consumers") << ' ';
    else if (decision.skew_pair) out << std::quoted("skew_pair") << ' ';
    else if (decision.skew_left) out << std::quoted("skew_left") << ' ';
    else if (decision.broadcast_right) out << std::quoted("broadcast_right") << ' ';
    out << candidate->consumer_stage << ' ' << candidate->producer_stage << ' '
        << candidate->producer_generation << ' ' << decision.target_bytes << ' ' << decision.selected.size() << '\n';
    for (const auto &id : decision.selected) out << id.task_id << ' ' << id.attempt_id << '\n';
    if (secondary) {
        const auto &binding = *candidate->secondary_source;
        out << binding.stage << ' ' << binding.generation << ' ' << binding.selected.size() << '\n';
        for (const auto &id : binding.selected) out << id.task_id << ' ' << id.attempt_id << '\n';
    }
    out << std::quoted(encoded_plan) << '\n';
    const auto text = out.str(); require(text.size() <= 32 * 1024 * 1024, "adaptive record too large");
    if (plan_wire) *plan_wire = std::move(encoded_plan);
    return text;
}
std::string read_adaptive_text(const std::filesystem::path &path) {
    require(std::filesystem::is_regular_file(std::filesystem::symlink_status(path)) &&
        std::filesystem::file_size(path) <= 32 * 1024 * 1024, "invalid adaptive record");
    const auto before = fingerprint_local_file(path);
    require(before.bytes <= 32 * 1024 * 1024, "adaptive record too large");
    std::ifstream file(path, std::ios::binary);
    std::string text(static_cast<size_t>(before.bytes), '\0');
    file.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(file) && file.peek() == std::char_traits<char>::eof(), "adaptive record size changed");
    const auto after = fingerprint_local_file(path);
    require(text.size() == before.bytes && before.bytes == after.bytes && before.sha256 == after.sha256,
        "adaptive record changed while reading");
    return text;
}
ExecutionPlan replay_adaptive_text(const std::filesystem::path &directory, const ExecutionPlan &original,
    const std::string &query, const std::vector<AttemptCheckpoint> &attempts, const std::string &text, const NativeAdaptiveInspector &inspector) {
    std::map<std::string,const AttemptCheckpoint *> receipts;
    for (const auto &attempt : attempts)
        require(receipts.emplace(remote_task_key(attempt.identity),&attempt).second,"duplicate adaptive proof receipt");
    std::istringstream in(text); std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_RESULT_COALESCING", "invalid adaptive record");
    const auto version = number(in, 7); require(version >= 1, "invalid adaptive version");
    require(quoted(in) == query, "adaptive query mismatch");
    const auto digest = quoted(in);
    require(digest == fingerprint_local_file(directory / "execution.plan").sha256, "adaptive base plan mismatch");
    const bool broadcast = version == 4, skew = version == 5, paired = version == 6, consumers = version == 7;
    if (broadcast || skew || paired || consumers) require(quoted(in) == (consumers ? "skew_consumers" : (paired ? "skew_pair" : (skew ? "skew_left" : "broadcast_right"))), "unknown adaptive transformation");
    const auto consumer = version >= 2 ? static_cast<uint32_t>(number(in, UINT32_MAX)) : original.result_stage;
    const auto parent = static_cast<uint32_t>(number(in, UINT32_MAX));
    const auto generation = number(in, UINT64_MAX), target = number(in, UINT64_MAX), count = number(in, 10000);
    require(generation > 0 && target > 0 && count > 0, "invalid adaptive binding");
    std::vector<ResultManifest> manifests;
    for (uint64_t i = 0; i < count; ++i) {
        const TaskIdentity id{query, parent, static_cast<uint32_t>(number(in, UINT32_MAX)), static_cast<uint32_t>(number(in, UINT32_MAX))};
        const auto receipt = receipts.find(remote_task_key(id));
        require(receipt != receipts.end() && receipt->second->selected.has_value(), "adaptive binding lacks original selected receipt");
        manifests.push_back(*receipt->second->selected);
    }
    Materialization source; source.generation = generation;
    source.statistics = summarize_stage(original, query, digest, parent, manifests);
    for (const auto &manifest : manifests) for (const auto &output : manifest.outputs) source.blocks.push_back({manifest.identity, output});
    std::optional<Materialization> secondary;
    if (version >= 3) {
        const auto stage = static_cast<uint32_t>(number(in, UINT32_MAX));
        const auto second_generation = number(in, UINT64_MAX), second_count = number(in, 10000);
        require(second_generation > 0 && second_count > 0, "invalid secondary adaptive binding");
        std::vector<ResultManifest> second_manifests;
        for (uint64_t i = 0; i < second_count; ++i) {
            const TaskIdentity id{query, stage, static_cast<uint32_t>(number(in, UINT32_MAX)), static_cast<uint32_t>(number(in, UINT32_MAX))};
            const auto receipt = receipts.find(remote_task_key(id));
            require(receipt != receipts.end() && receipt->second->selected.has_value(), "adaptive secondary binding lacks selected receipt");
            second_manifests.push_back(*receipt->second->selected);
        }
        secondary.emplace(); secondary->generation = second_generation;
        secondary->statistics = summarize_stage(original, query, digest, stage, second_manifests);
        for (const auto &manifest : second_manifests) for (const auto &output : manifest.outputs)
            secondary->blocks.push_back({manifest.identity, output});
    }
    const auto encoded = quoted(in); in >> std::ws; require(in.eof(), "adaptive record trailing data");
    const auto replay = consumers ? split_skew_join_with_consumers(original, consumer, source, *secondary, target, inspector) :
        paired ? split_paired_skew_join_partitions(original, consumer, source, *secondary, target, inspector) :
        skew ? split_skew_join_partitions(original, consumer, source, *secondary, target, inspector) :
        broadcast ? broadcast_join_partitions(original, consumer, source, *secondary, target, inspector) :
        secondary ? coalesce_join_partitions(original, consumer, source, *secondary, target, inspector) :
        coalesce_stage_partitions(original, consumer, source, target);
    require(replay.has_value() && encode_plan(replay->plan, query) == encoded, "adaptive mapping cannot be replayed");
    return replay->plan;
}
std::vector<std::filesystem::path> adaptive_paths(const std::filesystem::path &directory) {
    const auto root = directory / "adaptive-revisions";
    if (!std::filesystem::exists(root)) return {};
    require(std::filesystem::is_directory(std::filesystem::symlink_status(root)), "invalid adaptive revision directory");
    std::map<uint64_t,std::filesystem::path> paths;
    size_t entries = 0;
    for (const auto &entry : std::filesystem::directory_iterator(root)) {
        require(++entries <= 256 && std::filesystem::is_regular_file(entry.symlink_status()), "invalid adaptive revision entry");
        auto name = entry.path().filename().string();
        if (name.rfind(".cspark-publish-",0) == 0) {
            require(is_attempt_checkpoint_staging(entry.path()), "invalid adaptive publisher staging"); continue;
        }
        const bool staged = name.size() > 4 && name.substr(name.size()-4) == ".tmp";
        if (staged) name.resize(name.size()-4);
        const auto dot = name.find('.'); uint64_t index = 0;
        require(dot != std::string::npos, "invalid adaptive revision name");
        const auto parsed = std::from_chars(name.data(),name.data()+dot,index);
        require(parsed.ec == std::errc{} && parsed.ptr == name.data()+dot && index > 0 && index <= 63 &&
                name == std::to_string(index)+".plan", "invalid adaptive revision number");
        if (!staged) require(paths.emplace(index,entry.path()).second,"duplicate adaptive revision");
    }
    std::vector<std::filesystem::path> result;
    for (const auto &entry : paths) {
        require(entry.first == result.size()+1,"adaptive revision gap"); result.push_back(entry.second);
    }
    return result;
}
std::string revision_payload(const std::string &text, const std::string &query, const std::string &root,
    const std::string &previous, const ExecutionPlan &before) {
    std::istringstream in(text); std::string magic;
    require(bool(in >> magic) && magic == "CSPARK_ADAPTIVE_REVISION" && number(in,1) == 1,"invalid adaptive revision header");
    require(quoted(in) == query && quoted(in) == root && quoted(in) == previous &&
            quoted(in) == fingerprint_bytes(encode_plan(before,query)).sha256,"adaptive revision chain mismatch");
    const auto payload = quoted(in); in >> std::ws; require(in.eof(),"adaptive revision trailing data"); return payload;
}
void sync_revision_parent(const std::filesystem::path &directory) {
    const int fd = ::open(directory.c_str(),O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    require(fd >= 0,"cannot open adaptive revision parent");
    int result;
    do {result = ::fsync(fd);} while (result < 0 && errno == EINTR);
    ::close(fd); require(result == 0,"cannot sync adaptive revision parent");
}
} // namespace
void save_coalesced_result_plan(const std::filesystem::path &directory, const ExecutionPlan &original,
    const Materialization &source, const CoalescedResultPlan &decision, const Materialization *secondary, const NativeAdaptiveInspector &inspector) {
    require(encode_plan(load_plan(directory / "execution.plan", decision.query_id), decision.query_id) == encode_plan(original, decision.query_id),
        "adaptive original plan differs from checkpoint");
    const auto text = adaptive_text(directory,original,source,decision,secondary,nullptr,nullptr,nullptr,nullptr,inspector);
    const auto path = directory / "result-coalescing.plan", temporary = directory / "result-coalescing.plan.tmp";
    require(!std::filesystem::exists(path) && !std::filesystem::exists(temporary),"adaptive record already exists");
    { std::ofstream file(temporary,std::ios::binary); file << text; file.close(); require(bool(file),"adaptive record write failed"); }
    publish_local_file(temporary,path); std::filesystem::remove(temporary);
}
std::optional<ExecutionPlan> load_coalesced_result_plan(const std::filesystem::path &directory,
    const ExecutionPlan &original, const std::string &query, const std::vector<AttemptCheckpoint> &attempts, const NativeAdaptiveInspector &inspector) {
    const auto paths = adaptive_paths(directory);
    const auto first = directory / "result-coalescing.plan";
    if (!std::filesystem::exists(first)) { require(paths.empty(),"adaptive revisions lack initial decision"); return {}; }
    require(encode_plan(load_plan(directory/"execution.plan",query),query) == encode_plan(original,query),"adaptive original plan differs from checkpoint");
    auto text = read_adaptive_text(first); uint64_t bytes = text.size();
    auto effective = replay_adaptive_text(directory,original,query,attempts,text,inspector);
    auto previous = fingerprint_bytes(text).sha256;
    const auto root = fingerprint_local_file(directory/"execution.plan").sha256;
    for (const auto &path : paths) {
        text = read_adaptive_text(path);
        require(text.size() <= adaptive_total_limit-bytes,"adaptive revision total size exceeds limit"); bytes += text.size();
        const auto payload = revision_payload(text,query,root,previous,effective);
        effective = replay_adaptive_text(directory,effective,query,attempts,payload,inspector);
        previous = fingerprint_bytes(text).sha256;
    }
    return effective;
}
bool save_adaptive_result_plan(const std::filesystem::path &directory, const ExecutionPlan &current,
    const Materialization &source, const CoalescedResultPlan &decision, const std::vector<AttemptCheckpoint> &attempts,
    const Materialization *secondary, const NativeAdaptiveInspector &inspector) {
    if (!std::filesystem::exists(directory/"result-coalescing.plan")) {
        require(adaptive_paths(directory).empty(),"orphan adaptive revision chain");
        save_coalesced_result_plan(directory,current,source,decision,secondary,inspector); return true;
    }
    const auto paths = adaptive_paths(directory);
    if (paths.size() >= 63) return false;
    const auto original = load_plan(directory/"execution.plan",decision.query_id);
    const auto effective = load_coalesced_result_plan(directory,original,decision.query_id,attempts,inspector);
    require(effective && encode_plan(*effective,decision.query_id) == encode_plan(current,decision.query_id),"adaptive current plan differs from committed chain");
    const auto previous_path = paths.empty() ? directory/"result-coalescing.plan" : paths.back();
    std::ostringstream out;
    out << "CSPARK_ADAPTIVE_REVISION 1\n" << std::quoted(decision.query_id) << ' '
        << std::quoted(decision.original_plan_sha256) << ' ' << std::quoted(fingerprint_local_file(previous_path).sha256) << ' '
        << std::quoted(fingerprint_bytes(encode_plan(current,decision.query_id)).sha256) << '\n'
        << std::quoted(adaptive_text(directory,current,source,decision,secondary,nullptr,nullptr,nullptr,nullptr,inspector)) << '\n';
    const auto text = out.str();
    uint64_t bytes = std::filesystem::file_size(directory/"result-coalescing.plan");
    for (const auto &path : paths) bytes += std::filesystem::file_size(path);
    if (bytes > adaptive_total_limit || text.size() > adaptive_file_limit || text.size() > adaptive_total_limit-bytes) return false;
    const auto root = directory/"adaptive-revisions"; std::filesystem::create_directories(root);
    sync_revision_parent(directory); // Persist the new directory before its records authorize tasks.
    const auto path = root/(std::to_string(paths.size()+1)+".plan"); const auto temporary = path.string()+".tmp";
    require(!std::filesystem::exists(path) && !std::filesystem::exists(temporary),"adaptive revision already exists");
    { std::ofstream file(temporary,std::ios::binary); file << text; file.close(); require(bool(file),"adaptive revision write failed"); }
    publish_local_file(temporary,path); std::filesystem::remove(temporary); return true;
}

AdaptivePlanWriter::AdaptivePlanWriter(std::filesystem::path directory,
    const ExecutionPlan &original, std::string query, NativeAdaptiveInspector inspector)
    : directory_(std::move(directory)), query_(std::move(query)), current_plan_(encode_plan(original, query_)),
      current_state_(decode_plan(current_plan_, query_)), native_inspector_(std::move(inspector)) {
    require(!std::filesystem::exists(directory_/"result-coalescing.plan") && adaptive_paths(directory_).empty(),
        "incremental adaptive writer requires a fresh execution");
    require(fingerprint_local_file(directory_/"execution.plan").sha256 == fingerprint_bytes(current_plan_).sha256,
        "adaptive original plan differs from checkpoint");
}

bool AdaptivePlanWriter::append(const ExecutionPlan &current, const Materialization &source,
    const CoalescedResultPlan &decision, const Materialization *secondary, AqeTelemetry *telemetry, AdaptiveDiagnostics *diagnostics) {
    AqeTelemetry::Scope append_timer(telemetry, AqeTelemetry::RecordAppend);
    AdaptiveDiagnostics::Scope record_scope(diagnostics,AdaptivePhase::Record);
    if (records_ >= 64) {if(diagnostics)diagnostics->record(AdaptivePhase::Record,AdaptiveOutcome::BudgetRejected);return false;}
    AdaptiveDiagnostics::Scope current_scope(diagnostics,AdaptivePhase::CurrentValidation);
    AqeTelemetry::Scope current_check(telemetry, AqeTelemetry::RecordCurrentCheck);
    require(decision.query_id == query_ && same_adaptive_plan(current, current_state_),
        "adaptive current plan differs from committed state");
    current_check.stop();current_scope.complete();
    std::string next_plan;
    ExecutionPlan next_state;
    AdaptiveDiagnostics::Scope candidate_scope(diagnostics,AdaptivePhase::CandidateValidation);
    const auto payload = adaptive_text(directory_, current, source, decision, secondary, &next_plan, telemetry, &next_state,nullptr,native_inspector_);
    candidate_scope.complete();
    std::string text = payload;
    AdaptiveDiagnostics::Scope chain_scope(diagnostics,AdaptivePhase::ChainValidation);
    if (records_) {
        const auto previous = records_ == 1 ? directory_/"result-coalescing.plan" :
            directory_/"adaptive-revisions"/(std::to_string(records_-1)+".plan");
        AqeTelemetry::Scope previous_digest(telemetry, AqeTelemetry::RecordPreviousDigest);
        require(fingerprint_local_file(previous).sha256 == previous_sha256_, "adaptive previous record changed");
        previous_digest.stop();
        AqeTelemetry::Scope revision_encode(telemetry, AqeTelemetry::RecordRevisionEncode);
        std::ostringstream out;
        out << "CSPARK_ADAPTIVE_REVISION 1\n" << std::quoted(query_) << ' '
            << std::quoted(decision.original_plan_sha256) << ' ' << std::quoted(previous_sha256_) << ' '
            << std::quoted(fingerprint_bytes(current_plan_).sha256) << '\n' << std::quoted(payload) << '\n';
        text = out.str();
    }
    chain_scope.complete();
    if (text.size() > adaptive_file_limit || text.size() > adaptive_total_limit-bytes_) {if(diagnostics)diagnostics->record(AdaptivePhase::Record,AdaptiveOutcome::BudgetRejected);return false;}
    // next_state is the independent result of the mandatory codec round trip.
    // Keep it private until the durable record is published; never alias the
    // caller's expression graph or decode the same canonical bytes again.
    // Prepare the next in-memory authority before publishing. It changes only
    // after the immutable record is durable, before the caller activates tasks.
    AqeTelemetry::Scope payload_digest(telemetry, AqeTelemetry::RecordPayloadDigest);
    auto next_sha256 = fingerprint_bytes(text).sha256;
    payload_digest.stop();
    AqeTelemetry::Scope record_write(telemetry, AqeTelemetry::RecordWrite);
    auto path = directory_/"result-coalescing.plan";
    if (records_) {
        const auto root = directory_/"adaptive-revisions";
        if (std::filesystem::create_directory(root)) sync_revision_parent(directory_);
        path = root/(std::to_string(records_)+".plan");
    }
    const auto temporary = std::filesystem::path(path.string()+".tmp");
    require(!std::filesystem::exists(path) && !std::filesystem::exists(temporary), "adaptive record already exists");
    { std::ofstream file(temporary, std::ios::binary); file << text; file.close(); require(bool(file), "adaptive record write failed"); }
    record_write.stop();
    AqeTelemetry::Scope record_publish(telemetry, AqeTelemetry::RecordPublish);
    AdaptiveDiagnostics::Scope publish_scope(diagnostics,AdaptivePhase::Publication);
    publish_local_file(temporary, path);publish_scope.complete();std::filesystem::remove(temporary);
    record_publish.stop();
    AqeTelemetry::Scope record_install(telemetry, AqeTelemetry::RecordInstall);
    AdaptiveDiagnostics::Scope writer_scope(diagnostics,AdaptivePhase::WriterInstall);
    current_plan_.swap(next_plan); previous_sha256_.swap(next_sha256);
    std::swap(current_state_, next_state);
    bytes_ += text.size(); ++records_;
    writer_scope.complete();record_scope.complete();
    return true;
}

AdaptivePlanState::AdaptivePlanState(const ExecutionPlan &original, std::string query, NativeAdaptiveInspector inspector)
    : query_(std::move(query)), native_inspector_(std::move(inspector)) {
    const auto bytes = encode_plan(original, query_);
    original_sha256_ = fingerprint_bytes(bytes).sha256;
    current_state_ = decode_plan(bytes, query_);
}
bool AdaptivePlanState::append(const ExecutionPlan &current, const Materialization &source,
    const CoalescedResultPlan &decision, const Materialization *secondary,
    AqeTelemetry *telemetry, AdaptiveDiagnostics *) {
    if (revisions_ >= 64) return false;
    require(decision.query_id == query_ && same_adaptive_plan(current, current_state_), "adaptive current plan differs from live state");
    ExecutionPlan next;
    const auto payload = adaptive_text({}, current, source, decision, secondary, nullptr, telemetry, &next, &original_sha256_,native_inspector_);
    if (payload.size() > adaptive_file_limit || payload.size() > adaptive_total_limit - bytes_) return false;
    current_state_ = std::move(next);
    bytes_ += payload.size(); ++revisions_;
    return true;
}

} // namespace cspark
