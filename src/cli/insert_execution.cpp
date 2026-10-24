#include "cspark/worker/client.hpp"
#include "cspark/cli/insert_execution.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include <charconv>
#include <memory>
#include <iostream>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <sstream>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("INSERT recovery context: ") + message);
}
const Schema &target_schema(const ExecutionPlan &plan) {
    validate_plan(plan);
    for (const auto &stage : plan.stages) if (stage.id == plan.result_stage) {
        require(stage.operation == TaskOperation::WriteTable && plan.result_sql == "SELECT * FROM input", "expected table handoff plan");
        return stage.legacy.output_schema;
    }
    throw std::runtime_error("INSERT recovery context: result stage missing");
}
std::string encode(const InsertRecoveryContext &c, const ExecutionPlan &plan) {
    const auto &schema = target_schema(plan); const auto &r = c.request;
    require(!c.query_id.empty() && c.query_id.size() <= 80 && !c.table_id.empty() && !r.table.empty() && !r.request_id.empty(), "missing identity");
    require(r.expected_revision > 0 && r.snapshot_id > 0 && r.timestamp_ms > 0 && r.select_sql.empty(), "invalid append request");
    require(r.output_directory.is_absolute() && r.output_directory == r.output_directory.lexically_normal() &&
            r.extension_directory.is_absolute() && r.extension_directory == r.extension_directory.lexically_normal(), "expected absolute normalized directories");
    Endpoint::parse(c.catalog.str());
    require(c.storage == "local" || c.storage == "s3", "unsupported storage");
    if (c.storage == "s3") { validate_s3_uri(c.s3_prefix); require(c.s3_prefix.back() != '/', "invalid S3 prefix"); }
    else require(c.s3_prefix.empty(), "local write has S3 prefix");
    std::ostringstream out;
    out << "CSPARK_INSERT_CONTEXT 1\n" << std::quoted(c.query_id) << ' ' << std::quoted(c.catalog.str()) << ' '
        << std::quoted(c.table_id) << ' ' << std::quoted(c.storage) << ' ' << std::quoted(c.s3_prefix) << '\n'
        << std::quoted(r.table) << ' ' << r.expected_revision << ' ' << std::quoted(r.request_id) << ' '
        << r.snapshot_id << ' ' << r.timestamp_ms << '\n' << std::quoted(r.output_directory.string()) << ' '
        << std::quoted(r.extension_directory.string()) << '\n' << std::quoted(describe_schema(schema)) << '\n';
    const auto text = out.str();
    require(text.size() <= 65536 && text.find('\0') == std::string::npos, "context too large or contains NUL");
    return text;
}
std::string quoted(std::istream &in) {
    in >> std::ws; require(in.peek() == '"', "expected quoted field");
    std::string result; require(bool(in >> std::quoted(result)), "invalid quoted field"); return result;
}
int64_t integer(std::istream &in) {
    std::string text; require(bool(in >> text), "missing integer"); int64_t value = 0;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    require(parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size() && value > 0, "invalid positive integer"); return value;
}
}
void save_insert_context(const std::filesystem::path &job, const InsertRecoveryContext &context, const ExecutionPlan &plan) {
    const auto text = encode(context, plan);
    const auto temporary = job / "insert.context.tmp", destination = job / "insert.context";
    require(!std::filesystem::exists(temporary) && !std::filesystem::exists(destination), "context already exists");
    { std::ofstream out(temporary, std::ios::binary); out << text; out.close(); require(bool(out), "cannot write context"); }
    publish_local_file(temporary, destination); std::filesystem::remove(temporary);
}
InsertRecoveryContext read_insert_context(const std::filesystem::path &job, const std::string &query, const ExecutionPlan &plan) {
    const auto path = job / "insert.context";
    require(std::filesystem::file_size(path) <= 65536, "context too large");
    const auto before = fingerprint_local_file(path); require(before.bytes <= 65536, "context too large");
    std::ifstream file(path, std::ios::binary); std::string text(static_cast<size_t>(before.bytes), '\0');
    file.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(file) && file.peek() == std::char_traits<char>::eof(), "context size changed");
    const auto after = fingerprint_local_file(path);
    require(before.bytes == after.bytes && before.sha256 == after.sha256, "context changed while reading");
    std::istringstream in(text); std::string magic, version;
    require(bool(in >> magic >> version) && magic == "CSPARK_INSERT_CONTEXT" && version == "1", "unsupported context version");
    InsertRecoveryContext c; c.query_id = quoted(in); require(c.query_id == query && !query.empty(), "query identity mismatch");
    c.catalog = Endpoint::parse(quoted(in)); c.table_id = quoted(in); c.storage = quoted(in); c.s3_prefix = quoted(in);
    auto &r = c.request;
    r.table = quoted(in); r.expected_revision = integer(in); r.request_id = quoted(in);
    r.snapshot_id = integer(in); r.timestamp_ms = integer(in); r.output_directory = quoted(in); r.extension_directory = quoted(in);
    require(quoted(in) == describe_schema(target_schema(plan)), "target schema differs from original plan");
    require(text == encode(c, plan), "invalid or noncanonical context");
    return c;
}
TablePublicationCallbacks insert_publication_callbacks(const InsertRecoveryContext &context,
    const ExecutionPlan &plan, bool recovery, bool allow_committed) {
    encode(context, plan);
    require(context.storage == "s3", "remote publication requires S3");
    auto catalog = std::make_shared<CatalogClient>(context.catalog);
    const auto state = catalog->write_state(context.request.request_id);
    if (recovery) require(state == WriteState::Prepared || (allow_committed && state == WriteState::Committed), "recovery requires existing Prepared request or permitted committed replay");
    else require(!state.has_value(), "new INSERT request already exists");
    const auto target = catalog->load(context.request.table, context.request.expected_revision);
    require(target.table_id == context.table_id && target.schema == target_schema(plan), "target identity/schema differs from original");
    const auto replay = catalog->begin_write({context.request.request_id, context.table_id, context.request.table,
        context.request.expected_revision, context.s3_prefix + "/table.metadata.json", target.schema});
    require(replay == WriteState::Prepared || (allow_committed && replay == WriteState::Committed), "write is no longer Prepared");
    std::vector<uint32_t> tasks;
    for (const auto &stage : plan.stages) if (stage.id == plan.result_stage)
        for (const auto &task : stage.tasks) tasks.push_back(task.id);
    return {
        [catalog, context, tasks, stage = plan.result_stage](const TaskIdentity &identity) {
            require(identity.query_id == context.query_id && identity.stage_id == stage &&
                std::find(tasks.begin(), tasks.end(), identity.task_id) != tasks.end(), "publication task differs from original plan");
            require(catalog->write_state(context.request.request_id) == WriteState::Prepared, "publication requires Prepared request");
            const auto uri = context.s3_prefix + "/data/" + remote_task_key(identity) + ".parquet";
            catalog->reserve_files(context.request.request_id, {uri});
            return RemoteTableWrite{context.catalog, context.request.request_id, uri};
        },
        [catalog, context, allow_committed](const RemoteTableWrite &publication, const OutputFile &file) {
            require(publication.catalog.str() == context.catalog.str() && publication.request_id == context.request.request_id &&
                publication.uri.rfind(context.s3_prefix + "/data/", 0) == 0 && file.bytes <= static_cast<uint64_t>(INT64_MAX),
                "selected publication context mismatch");
            const auto state = catalog->write_state(context.request.request_id);
            require(state == WriteState::Prepared || (allow_committed && state == WriteState::Committed),
                "confirmation requires Prepared request or permitted committed replay");
            for (const auto &receipt : catalog->published_files(context.request.request_id))
                if (receipt.uri == publication.uri && receipt.bytes == static_cast<int64_t>(file.bytes)) {
                    require(receipt.sha256.size() == 64 && receipt.sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
                        "invalid publication digest");
                    return receipt.sha256;
                }
            throw std::runtime_error("selected publication lacks matching Catalog receipt");
        }
    };
}
CatalogSnapshot commit_recovered_insert(const std::filesystem::path &job, const std::string &query) {
    auto checkpoint = load_coordinator_checkpoint(job, query);
    require(checkpoint.context && checkpoint.context->mode == QueryExecutionMode::RemoteTable &&
        checkpoint.fence == QueryFence::Publishing, "commit recovery requires publishing remote handoff");
    const auto context = read_insert_context(job, query, checkpoint.plan);
    auto callbacks = insert_publication_callbacks(context, checkpoint.plan, true, true);
    const auto publication = resume_query_publication(job, checkpoint);
    require(publication.artifact && publication.artifact->table_handoff &&
        publication.artifact->path.filename() == "selected-remote.txt", "remote handoff publication unresolved");
    const auto selected = read_remote_table_outputs(job / "table-output", target_schema(checkpoint.plan),
        query, context.catalog, context.request.request_id, callbacks.confirm);
    std::vector<PublishedTableInputFile> files;
    for (const auto &file : selected) {
        require(file.rows <= static_cast<uint64_t>(INT64_MAX), "selected row count overflow");
        files.push_back({file.target.uri, static_cast<int64_t>(file.rows), {file.bytes, file.sha256}});
    }
    CatalogClient catalog(context.catalog);
    const auto result = append_published_s3(catalog, context.request, files, context.s3_prefix);
    // Only a confirmed commit permits release. The Worker independently checks
    // Catalog receipts and remote content before deleting its recovery copy.
    for (const auto &file : selected) {
        try {
            NetworkClient worker(file.worker, checkpoint.context->options.rpc_timeout_ms);
            require(worker.close_query(file.incarnation, file.identity.query_id), "Worker still draining");
            worker.release_publication(file.incarnation, file.identity);
        } catch (const std::exception &error) {
            std::cerr << "committed; Worker publication cleanup pending: " << remote_task_key(file.identity)
                      << " worker=" << file.worker.str() << " " << error.what() << '\n';
        }
    }
    return result;
}
} // namespace cspark
