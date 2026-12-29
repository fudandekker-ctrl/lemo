#include "lemo/cli/metadata_execution.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/write_execution.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/common/durable_metadata.hpp"
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#include <algorithm>
#include <set>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <filesystem>
namespace lemo {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const std::string &s) {
    if (!ok)
        throw std::invalid_argument(s);
}
class WriteLock {
  public:
    explicit WriteLock(const fs::path &directory) {
        fd_ = ::open((directory / "lock").c_str(), O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (fd_ < 0) throw std::runtime_error("cannot open metadata write lock");
        if (::flock(fd_, LOCK_EX)) { ::close(fd_); throw std::runtime_error("cannot lock metadata write"); }
    }
    ~WriteLock() { ::close(fd_); }
    WriteLock(const WriteLock &) = delete;
    WriteLock &operator=(const WriteLock &) = delete;
  private:
    int fd_;
};
void immutable_record(const fs::path &path, const std::string &text) {
    if (fs::exists(path)) {
        require(fs::is_regular_file(fs::symlink_status(path)) && fs::file_size(path) == text.size(),
                "metadata handoff record changed");
        std::ifstream in(path, std::ios::binary);
        const std::string previous((std::istreambuf_iterator<char>(in)), {});
        require(!in.bad() && previous == text, "metadata handoff operation reused with different content");
    } else {
        publish_local_bytes(text, path);
    }
}
MetadataRead resume_write(MetadataClient &client, const MetadataWrite &write, const fs::path &job) {
    std::ifstream selected(job / "metadata-selected.txt");
    auto files = metadata_files(selected);
    selected >> std::ws;
    require(selected.eof(), "selected handoff unavailable; computation is never implicitly restarted");
    // Begin is idempotent, including after a successful publication. A status
    // NotFound alone must not be mistaken for another missing dependency.
    client.begin(write);
    auto state = client.status(write);
    if (state == "preparing") {
        client.seal(write, files);
    }
    try { return client.commit(write); }
    catch (const NetworkError &) { return client.commit(write); }
    catch (const MetadataError &error) {
        if (error.code != MetadataErrorCode::Unknown) throw;
        // Same identity: the server checks its atomic receipt before any retry.
        return client.commit(write);
    }
}
} // namespace
MetadataWrite read_metadata_write(const fs::path &job) {
    std::ifstream in(job / "metadata-write.txt");
    auto write = metadata_write(in);
    in >> std::ws;
    require(in.eof(), "invalid recovery write");
    return write;
}
static void prepare_metadata_output(const Endpoint &endpoint,const fs::path &root,const MetadataWrite &write) {
    require(!write.operation.empty() && write.operation.size()<=128 &&
        write.operation.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")==std::string::npos,
        "invalid metadata operation");
    const auto job=fs::absolute(root/write.operation).lexically_normal();
    fs::create_directories(job);
    for(auto p=job;p!=p.root_path();p=p.parent_path())durable_metadata::sync_directory(p);
    WriteLock lock(job);
    std::ostringstream request;metadata_write(request,write);request << '\n';
    immutable_record(job/"metadata-write.txt",request.str());
    MetadataClient(endpoint).begin(write);
}
static MetadataRead commit_metadata_output(const Endpoint &endpoint, const fs::path &root,
    const MetadataWrite &write, const std::vector<ResultManifest> &selected) {
    require(!write.operation.empty() && write.operation.size() <= 128 &&
            write.operation.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == std::string::npos,
            "invalid metadata write operation");
    require(!selected.empty(), "missing selected metadata output");
    std::vector<MetadataFile> files;
    std::set<uint32_t> tasks;
    std::set<fs::path> paths;
    const auto stage = selected.front().identity.stage_id;
    for (const auto &manifest : selected) {
        const auto &id = manifest.identity;
        require(id.query_id == write.query && id.stage_id == stage && tasks.insert(id.task_id).second &&
                manifest.table_output && !manifest.outputs.empty(), "mixed or duplicate selected metadata Task/Attempt");
        for(const auto &file:manifest.outputs) {
            require(paths.insert(file.path).second, "duplicate selected metadata path");
            require(!file.uri.empty() && file.sha256.size()==64, "missing closed table candidate");
            files.push_back({write.query,id.stage_id,id.task_id,id.attempt_id,file.uri,
                             file.rows,file.bytes,file.sha256,file.matched_rows});
        }
    }
    const auto job = fs::absolute(root / write.operation).lexically_normal();
    fs::create_directories(job);
    for (auto path = job; path != path.root_path(); path = path.parent_path())
        durable_metadata::sync_directory(path);
    WriteLock lock(job);
    std::ostringstream request;
    metadata_write(request, write); request << '\n';
    const auto selection = encode_metadata_seal_selection(files);
    // Persist both before the first remote mutation. A failed/unknown call never
    // authorizes deleting data or starting a new logical operation.
    immutable_record(job / "metadata-write.txt", request.str());
    immutable_record(job / "metadata-selected.txt", selection + '\n');
    MetadataClient client(endpoint);
    return resume_write(client, write, job);
}
std::optional<MetadataRead> recover_metadata_output(MetadataClient &client,
    const fs::path &job, MetadataRecoveryAction action) {
    require(fs::is_directory(job), "metadata recovery directory missing");
    WriteLock lock(job);
    auto write = read_metadata_write(job);
    switch (action) {
    case MetadataRecoveryAction::Resume:
        return resume_write(client, write, job);
    case MetadataRecoveryAction::Abort:
        client.abort(write);
        return std::nullopt;
    case MetadataRecoveryAction::Reclaim:
        client.reclaim(write);
        return std::nullopt;
    }
    throw std::invalid_argument("unknown metadata recovery action");
}
ManagedIcebergWriteTarget prepare_managed_iceberg_target(
    MetadataClient &client, const MetadataTable &table, const StatementPlan &statement,
    NativePlanningRuntime &planning_runtime, const std::string &operation, bool pg_receipt,
    const CancellationContext &check_cancelled) {
    const auto &target = *statement.insert_target;
    const auto catalog = client.describe_catalog_v2(table.catalog, check_cancelled);
    if (catalog.kind != "internal" || !catalog.catalog.managed)
        throw ClusterQueryError("0A000", "INSERT target is not a managed internal catalog");
    const auto description = client.describe_table_version(table, target.snapshot->metadata_uri, check_cancelled);
    const auto &base = description.table;
    require(base.table_id == target.snapshot->table_id && base.revision == target.snapshot->catalog_revision &&
            base.snapshot == target.snapshot->snapshot_id && base.schema == target.source_schema,
            "fixed Iceberg INSERT target changed");
    require(base.format == "iceberg" && base.ownership == "managed" &&
            description.layout.specs.size() == 1 &&
            description.layout.specs.front().spec_id == description.layout.default_spec_id,
            "Iceberg INSERT requires a managed table with one partition specification");
    uint32_t partition_source=0;
    const auto &partition_spec = description.layout.specs.front();
    const auto &partition_fields = partition_spec.fields;
    if(!partition_fields.empty()) {
        require(partition_fields.size() <= base.schema.size() && partition_spec.spec_id >= 0 &&
                std::all_of(partition_fields.begin(), partition_fields.end(), [](const auto &field) {
                    return (field.transform == "identity" || field.transform == "day") &&
                        field.source_id > 0 && field.field_id > 0;
                }), "unsupported Iceberg INSERT partition layout");
        partition_source = static_cast<uint32_t>(partition_fields.front().source_id);
    }
    if (partition_fields.size() > 1 && (statement.overwrite_scope || !statement.overwrite_partitions.empty() ||
            statement.cow_delete || statement.cow_update || statement.rewrite_partition))
        throw ClusterQueryError("0A000", "multi-field partition writes require append or file rewrite");
    const bool by_day = partition_fields.size() == 1 && partition_fields.front().transform == "day";
    if (by_day && (!statement.overwrite_partitions.empty() || statement.cow_delete ||
         statement.cow_update || statement.rewrite_partition))
        throw ClusterQueryError("0A000", "day partition writes require append, typed date overwrite or file rewrite");
    if (!statement.overwrite_partitions.empty() &&
        (!partition_source || std::none_of(base.schema.begin(), base.schema.end(), [&](const auto &field) {
            return field.id == partition_source && field.type.kind == LogicalTypeId::BigInt;
        })))
        throw ClusterQueryError("0A000","partition overwrite requires a BIGINT identity partition");
    std::optional<MetadataPartitionValues> overwrite_values;
    if (statement.overwrite_scope) {
        const auto field = std::find_if(base.schema.begin(), base.schema.end(),
            [&](const auto &column) { return column.id == partition_source; });
        if (!partition_source || field == base.schema.end())
            throw ClusterQueryError("0A000", "partition overwrite requires a supported partition specification");
        overwrite_values = MetadataPartitionValues{partition_source,
            bind_partition_values(*statement.overwrite_scope,
                by_day ? duckdb::LogicalType(duckdb::LogicalType::DATE) : decode_duckdb_type(field->type), planning_runtime)};
        normalize_overwrite_values(*overwrite_values);
    }
    std::optional<MetadataIntegerEquality> delete_equality;
    if (statement.cow_delete) {
        if (partition_source) throw ClusterQueryError("0A000", "COW DELETE requires an unpartitioned table");
        const auto *sources = bound_relations(statement.query);
        require(sources && sources->size() == 1 &&
            sources->front().definition.snapshot &&
            sources->front().definition.snapshot->table_id == target.snapshot->table_id &&
            sources->front().definition.snapshot->metadata_uri == target.snapshot->metadata_uri &&
            sources->front().definition.snapshot->catalog_revision == target.snapshot->catalog_revision &&
            sources->front().table == target.source_name, "DELETE source differs from the fixed target");
        delete_equality = MetadataIntegerEquality{statement.cow_delete->field_id,statement.cow_delete->value};
    }
    if (statement.rewrite_partition && !partition_source)
        throw ClusterQueryError("0A000", "file rewrite partition value must match the table layout");
    const auto make_write = [table, base, operation, keys=statement.overwrite_partitions,overwrite_values,pg_receipt,delete_equality,
        update=statement.cow_update,rewrite_files=statement.rewrite_files,rewrite_partition=statement.rewrite_partition](const std::string &query) {
        MetadataWrite write{table,operation,query,base.table_id,base.metadata,!keys.empty() || overwrite_values.has_value(),base.schema_id,base.schema};
        write.overwrite_values = overwrite_values;
        write.pg_receipt = pg_receipt;
        write.cow_delete = delete_equality;
        write.cow_update = update;
        write.rewrite_files = rewrite_files;
        write.rewrite_partition = rewrite_partition;
        if (!keys.empty()) write.overwrite_partitions = keys;
        return write;
    };
    return {base.schema, base.location, partition_spec, delete_equality, make_write, base.storage_schema};
}

PreparedClusterWrite make_cluster_metadata_write(
    CompiledQuery &&plan, const Endpoint &catalog_endpoint, const fs::path &metadata_writes,
    const std::string &operation, const std::function<MetadataWrite(const std::string &)> &make_write) {
    return PreparedClusterWrite{std::move(plan),
        [make_write,operation,catalog_endpoint,metadata_writes]
        (const std::vector<ResultManifest> &selected,const std::string &query) {
            const auto write = make_write(query);
            uint64_t rows = 0;
            for (const auto &manifest : selected) for(const auto &file:manifest.outputs) {
                require(file.rows <= UINT64_MAX - rows, "INSERT row count overflow");
                rows += file.rows;
            }
            try {
                const auto committed = commit_metadata_output(catalog_endpoint,metadata_writes,write,selected);
                require(!write.cow_delete || committed.deleted_rows.has_value(), "missing DELETE row count");
                return WriteResult{operation,committed.table_id,committed.metadata,
                    committed.deleted_rows.value_or(rows),committed.revision};
            } catch (const MetadataError &error) {
                const auto state = error.code == MetadataErrorCode::Conflict ? "40001" :
                    error.code == MetadataErrorCode::Unsupported ? "0A000" :
                    write.is_partition_overwrite() && error.code == MetadataErrorCode::Validation ? "22023" : "08007";
                throw ClusterQueryError(state, std::string(error.what()) + "; operation=" + operation +
                    "; recovery=" + (metadata_writes / operation).string());
            } catch (const std::exception &error) {
                throw ClusterQueryError("08007", std::string(error.what()) + "; operation=" + operation +
                    "; recovery=" + (metadata_writes / operation).string());
            }
        }, [make_write,operation,catalog_endpoint,metadata_writes](const std::string &query) {
            const auto write = make_write(query);
            try { prepare_metadata_output(catalog_endpoint,metadata_writes,write); }
            catch (const MetadataError &e) {
                const bool row_level = write.cow_delete.has_value() || write.row_delta.has_value();
                const auto state = e.code == MetadataErrorCode::Conflict &&
                        (!write.rewrite_files.empty() || row_level) ? "40001" :
                    e.code == MetadataErrorCode::Unsupported && row_level ? "0A000" : "08007";
                throw ClusterQueryError(state,std::string(e.what()) +
                    "; operation=" + operation + "; recovery=" + (metadata_writes/operation).string());
            }
            catch(const std::exception &e) {throw ClusterQueryError("08007",std::string(e.what()) +
                "; operation=" + operation + "; recovery=" + (metadata_writes/operation).string());}
        }, [make_write,catalog_endpoint](const TaskSpec &task,
            const SchedulingWorker &worker, const ResultManifest *result,
            const std::optional<SchedulingWorker> &previous, int timeout_ms,
            const CancellationContext &cancelled) {
            const auto &id = task.identity;
            const auto write = make_write(id.query_id);
            MetadataFile file{id.query_id,id.stage_id,id.task_id,id.attempt_id,
                table_candidate_uri(*task.table_output,id),0,0,{}};
            timeout_ms = metadata_client_detail::write_registration_timeout_ms(file.path, timeout_ms);
            const auto identity = [](const SchedulingWorker &value) {
                std::ostringstream encoded;
                encoded << std::quoted(value.endpoint.str()) << ' '
                        << std::quoted(value.incarnation) << ' ' << std::quoted(value.registration);
                return encoded.str();
            };
            try {
                const auto registered=identity(worker);
                MetadataClient client(catalog_endpoint);
                if(task.table_output->partition_source()) {
                    std::vector<MetadataFile> files;
                    if(result)for(const auto &output:result->outputs)
                        files.push_back({id.query_id,id.stage_id,id.task_id,id.attempt_id,
                                         output.uri,output.rows,output.bytes,output.sha256});
                    client.record_partition_attempt(write,file,registered,
                        previous ? identity(*previous) : std::string{},files,timeout_ms,cancelled);
                } else {
                    if(result) {
                        const auto &output=result->outputs.at(0);
                        file.rows=output.rows;file.bytes=output.bytes;file.sha256=output.sha256;file.matched_rows=output.matched_rows;
                    }
                    client.record_write_attempt(write,file,registered,result!=nullptr,
                        previous ? identity(*previous) : std::string{},timeout_ms,cancelled);
                }
            } catch (const MetadataError &error) {
                if (error.code == MetadataErrorCode::Unknown ||
                    error.code == MetadataErrorCode::IO)
                    throw NetworkError(error.what());
                throw;
            }
        }, [make_write,catalog_endpoint](const std::string &query) {
            const auto write = make_write(query);
            MetadataClient client(catalog_endpoint);
            try {
                client.abort(write, 1000);
                return;
            } catch (const NetworkError &) {
                // Retry the original immutable operation after an unknown response.
            } catch (const MetadataError &error) {
                if (error.code != MetadataErrorCode::Unknown) throw;
            }
            client.abort(write, 1000);
        }};
}

} // namespace lemo
