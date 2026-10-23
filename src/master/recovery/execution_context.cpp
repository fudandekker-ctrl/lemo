#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/planning.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <iomanip>
#include <set>
#include <sstream>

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
    case QueryExecutionMode::LocalTable: return "local_table";
    case QueryExecutionMode::RemoteTable: return "remote_table";
    }
    throw std::runtime_error("execution context: unknown mode");
}
void validate(const QueryExecutionContext &context, const ExecutionPlan &plan) {
    const auto &o = context.options;
    require(o.max_attempts > 0 && o.max_attempts <= 1000 && o.rpc_timeout_ms > 0 && o.rpc_timeout_ms <= 60000 &&
            o.task_timeout_ms > 0 && o.task_timeout_ms <= 3600000 && o.admission_timeout_ms > 0 &&
            o.admission_timeout_ms <= 3600000, "invalid retry/timeouts");
    Endpoint::parse(Endpoint{o.advertise_host, 1}.str()); Endpoint::parse(context.depot.str()); mode_name(context.mode);
    if (context.mode == QueryExecutionMode::PartitionedQuery) {
        require(plan.result_sql == "SELECT * FROM input", "partitioned result requires identity projection");
        for (const auto &stage : plan.stages)
            require(stage.operation != TaskOperation::WriteTable, "partitioned query cannot publish table writes");
    }
    if (context.mode == QueryExecutionMode::LocalTable || context.mode == QueryExecutionMode::RemoteTable) {
        bool sink = false;
        for (const auto &stage : plan.stages) if (stage.id == plan.result_stage) sink = stage.operation == TaskOperation::WriteTable;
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
    out << "CSPARK_EXECUTION_CONTEXT 1\n" << std::quoted(query) << ' ' << mode_name(mode) << '\n'
        << options.max_attempts << ' ' << options.rpc_timeout_ms << ' ' << options.task_timeout_ms << ' '
        << options.admission_timeout_ms << ' ' << std::quoted(options.advertise_host) << ' ' << std::quoted(depot.str()) << '\n'
        << context.local_inputs.size() << '\n';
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
    require(bool(in >> magic) && magic == "CSPARK_EXECUTION_CONTEXT" && number(in, 1) == 1, "unsupported context version");
    require(!query.empty() && quoted(in) == query, "query identity mismatch"); require(bool(in >> mode), "missing mode");
    QueryExecutionContext result;
    if (mode == "query") result.mode = QueryExecutionMode::Query;
    else if (mode == "partitioned_query") result.mode = QueryExecutionMode::PartitionedQuery;
    else if (mode == "local_table") result.mode = QueryExecutionMode::LocalTable;
    else if (mode == "remote_table") result.mode = QueryExecutionMode::RemoteTable;
    else throw std::runtime_error("execution context: unknown mode");
    auto &o = result.options;
    o.max_attempts = static_cast<uint32_t>(number(in, 1000));
    o.rpc_timeout_ms = static_cast<int>(number(in, 60000)); o.task_timeout_ms = static_cast<int>(number(in, 3600000));
    o.admission_timeout_ms = static_cast<int>(number(in, 3600000)); o.advertise_host = quoted(in);
    result.depot = Endpoint::parse(quoted(in)); const auto count = number(in, 10000);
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
void save_coalesced_result_plan(const std::filesystem::path &directory, const ExecutionPlan &original,
    const Materialization &source, const CoalescedResultPlan &decision, const Materialization *secondary) {
    require(bool(decision.secondary_source) == bool(secondary), "adaptive source count mismatch");
    require(unsigned(decision.broadcast_right)+unsigned(decision.skew_left)+unsigned(decision.skew_pair)+unsigned(decision.skew_consumers) <= 1, "ambiguous adaptive transformation");
    require(!(decision.broadcast_right || decision.skew_left || decision.skew_pair || decision.skew_consumers) || secondary, "Join decision requires both sources");
    const auto candidate = decision.skew_consumers ? split_skew_join_with_consumers(original, decision.consumer_stage, source, *secondary, decision.target_bytes) :
        decision.skew_pair ? split_paired_skew_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes) :
        decision.skew_left ? split_skew_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes) :
        decision.broadcast_right ? broadcast_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes) :
        secondary ? coalesce_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes) :
        coalesce_stage_partitions(original, decision.consumer_stage, source, decision.target_bytes);
    require(candidate.has_value() && candidate->producer_generation == decision.producer_generation &&
        candidate->producer_stage == decision.producer_stage && candidate->original_plan_sha256 == decision.original_plan_sha256 &&
        candidate->broadcast_right == decision.broadcast_right && candidate->skew_left == decision.skew_left && candidate->skew_pair == decision.skew_pair && candidate->skew_consumers == decision.skew_consumers && candidate->revised_stages == decision.revised_stages && candidate->task_groups == decision.task_groups &&
        candidate->selected == decision.selected && candidate->query_id == decision.query_id &&
        encode_plan(candidate->plan, decision.query_id) == encode_plan(decision.plan, decision.query_id), "adaptive decision differs from materialization");
    if (secondary) require(candidate->secondary_source && candidate->secondary_source->stage == decision.secondary_source->stage &&
        candidate->secondary_source->generation == decision.secondary_source->generation &&
        candidate->secondary_source->selected == decision.secondary_source->selected, "adaptive secondary source mismatch");
    require(fingerprint_local_file(directory / "execution.plan").sha256 == decision.original_plan_sha256,
        "adaptive original plan digest mismatch");
    require(encode_plan(load_plan(directory / "execution.plan", decision.query_id), decision.query_id) == encode_plan(original, decision.query_id),
        "adaptive original plan differs from checkpoint");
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
    out << std::quoted(encode_plan(decision.plan, decision.query_id)) << '\n';
    const auto text = out.str(); require(text.size() <= 32 * 1024 * 1024, "adaptive record too large");
    const auto path = directory / "result-coalescing.plan";
    const auto temporary = directory / "result-coalescing.plan.tmp";
    require(!std::filesystem::exists(path) && !std::filesystem::exists(temporary), "adaptive record already exists");
    { std::ofstream file(temporary, std::ios::binary); file << text; file.close(); require(bool(file), "adaptive record write failed"); }
    publish_local_file(temporary, path); std::filesystem::remove(temporary);
}
std::optional<ExecutionPlan> load_coalesced_result_plan(const std::filesystem::path &directory,
    const ExecutionPlan &original, const std::string &query, const std::vector<AttemptCheckpoint> &attempts) {
    const auto path = directory / "result-coalescing.plan";
    // An unpublished temporary cannot authorize tasks. Later request validation
    // still rejects any revised request without a published record.
    if (!std::filesystem::exists(path)) return {};
    require(encode_plan(load_plan(directory / "execution.plan", query), query) == encode_plan(original, query),
        "adaptive original plan differs from checkpoint");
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
        const auto receipt = std::find_if(attempts.begin(), attempts.end(), [&](const auto &a) { return a.identity == id; });
        require(receipt != attempts.end() && receipt->selected.has_value(), "adaptive binding lacks original selected receipt");
        manifests.push_back(*receipt->selected);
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
            const auto receipt = std::find_if(attempts.begin(), attempts.end(), [&](const auto &a) { return a.identity == id; });
            require(receipt != attempts.end() && receipt->selected.has_value(), "adaptive secondary binding lacks selected receipt");
            second_manifests.push_back(*receipt->selected);
        }
        secondary.emplace(); secondary->generation = second_generation;
        secondary->statistics = summarize_stage(original, query, digest, stage, second_manifests);
        for (const auto &manifest : second_manifests) for (const auto &output : manifest.outputs)
            secondary->blocks.push_back({manifest.identity, output});
    }
    const auto encoded = quoted(in); in >> std::ws; require(in.eof(), "adaptive record trailing data");
    const auto replay = consumers ? split_skew_join_with_consumers(original, consumer, source, *secondary, target) :
        paired ? split_paired_skew_join_partitions(original, consumer, source, *secondary, target) :
        skew ? split_skew_join_partitions(original, consumer, source, *secondary, target) :
        broadcast ? broadcast_join_partitions(original, consumer, source, *secondary, target) :
        secondary ? coalesce_join_partitions(original, consumer, source, *secondary, target) :
        coalesce_stage_partitions(original, consumer, source, target);
    require(replay.has_value() && encode_plan(replay->plan, query) == encoded, "adaptive mapping cannot be replayed");
    return replay->plan;
}
} // namespace cspark
