#include "lemo/common/temporary_cleanup.hpp"
#include "lemo/catalog/managed_types.hpp"
#include "lemo/common/iceberg_day.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/common/floating_point.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/common/startup_trace.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <set>
#include <string_view>
#include <unistd.h>

namespace lemo {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("scan planner: ") + message); }
std::optional<std::string_view> bytes_at(duckdb_vector vector, idx_t row) {
    const auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row)) return {};
    auto data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return std::string_view(duckdb_string_t_data(&data[row]), duckdb_string_t_length(data[row]));
}
std::string text(duckdb_data_chunk chunk, idx_t column, idx_t row) {
    const auto value = bytes_at(duckdb_data_chunk_get_vector(chunk, column), row);
    require(value.has_value(), "missing metadata field");
    return std::string(*value);
}
int64_t integer(const std::string &value) {
    int64_t number = 0; const auto result = std::from_chars(value.data(), value.data() + value.size(), number);
    require(result.ec == std::errc{} && result.ptr == value.data() + value.size() && number >= 0, "invalid metadata integer");
    return number;
}
// Iceberg LONG, INT and DATE bounds are signed little-endian values.
std::optional<int64_t> partition_bound(const std::string &hex, size_t width) {
    if (hex.size() != 2 * width) return std::nullopt;
    uint64_t bits = 0;
    for (size_t byte = 0; byte < width; ++byte) {
        unsigned value = 0;
        const auto start = hex.data() + byte * 2;
        const auto end = start + 2;
        const auto result = std::from_chars(start, end, value, 16);
        if (result.ec != std::errc{} || result.ptr != end) return std::nullopt;
        bits |= uint64_t(value) << (byte * 8);
    }
    const auto max = width == 4 ? uint64_t(INT32_MAX) : uint64_t(INT64_MAX);
    if (bits <= max) return static_cast<int64_t>(bits);
    return -1 - static_cast<int64_t>(2 * max + 1 - bits);
}
std::optional<__int128> decimal_bound(std::optional<std::string_view> bytes) {
    if (!bytes || bytes->empty() || bytes->size() > 16) return {};
    // Iceberg serializes a DECIMAL's unscaled integer as signed big-endian bytes.
    __int128 value = static_cast<unsigned char>(bytes->front());
    if (value >= 128) value -= 256;
    for (size_t i = 1; i < bytes->size(); ++i)
        value = value * 256 + static_cast<unsigned char>((*bytes)[i]);
    return value;
}
std::optional<__int128> uuid_bound(std::optional<std::string_view> bytes) {
    if (!bytes || bytes->size() != 16) return {};
    // Big-endian signed high, then signed low, matching the Iceberg UUID comparator.
    return *decimal_bound(bytes) ^ (__int128{1} << 63);
}
std::optional<__int128> numeric_bound(const std::string &hex, LogicalTypeId kind) {
    if (kind == LogicalTypeId::Boolean) {
        if (hex == "00") return 0;
        if (hex == "01") return 1;
        return {};
    }
    const bool wide = kind == LogicalTypeId::BigInt || kind == LogicalTypeId::Timestamp || kind == LogicalTypeId::TimestampTz || kind == LogicalTypeId::Time;
    return partition_bound(hex, wide ? 8 : 4);
}
__int128 decimal_partition_value(const void *data, idx_t row, duckdb_type physical_type) {
    if (physical_type == DUCKDB_TYPE_SMALLINT) return static_cast<const int16_t *>(data)[row];
    if (physical_type == DUCKDB_TYPE_INTEGER) return static_cast<const int32_t *>(data)[row];
    if (physical_type == DUCKDB_TYPE_BIGINT) return static_cast<const int64_t *>(data)[row];
    const auto value = static_cast<const duckdb_hugeint *>(data)[row];
    return static_cast<__int128>(value.upper) * (__int128{1} << 64) + value.lower;
}
struct ScanPartition {
    int64_t spec_id;
    LogicalType type;
    int64_t ordinal;
    std::optional<IcebergPartitionDomain> domain;

    bool uuid_partition() const { return type.kind == LogicalTypeId::Uuid; }
    bool binary_partition() const { return type.kind == LogicalTypeId::Blob; }
    bool bytes_partition() const { return binary_partition() || type.kind == LogicalTypeId::Varchar; }
    bool float_partition() const { return type.kind == LogicalTypeId::Float || type.kind == LogicalTypeId::Double; }
    bool timestamp_partition() const { return type.kind == LogicalTypeId::Timestamp || type.kind == LogicalTypeId::TimestampTz; }
    bool decimal_partition() const { return type.kind == LogicalTypeId::Decimal; }
};
StorageType iceberg_type(std::string type) {
    if (type == "int") return {StorageTypeId::Integer};
    if (type == "date") return {StorageTypeId::Date};
    if (type == "long") return {};
    if (type == "string") return {StorageTypeId::Varchar};
    if (type == "boolean") return {StorageTypeId::Boolean};
    if (type == "binary") return {StorageTypeId::Blob};
    if (type == "timestamp") return {StorageTypeId::Timestamp};
    if (type == "timestamptz") return {StorageTypeId::TimestampTz};
    if (type == "float") return {StorageTypeId::Float};
    if (type == "double") return {StorageTypeId::Double};
    if (type == "time") return {StorageTypeId::Time};
    if (type == "uuid") return {StorageTypeId::Uuid};
    type.erase(std::remove(type.begin(), type.end(), ' '), type.end());
    if (type.rfind("decimal(", 0) == 0 && type.back() == ')') {
        const auto comma = type.find(',');
        require(comma != std::string::npos, "invalid decimal");
        auto precision = integer(type.substr(8, comma - 8)), scale = integer(type.substr(comma + 1, type.size() - comma - 2));
        require(precision <= 38 && scale <= 38, "unsupported decimal");
        StorageType result{StorageTypeId::Decimal, static_cast<uint32_t>(precision), static_cast<uint32_t>(scale)};
        type_sql(result); return result;
    }
    throw std::runtime_error("scan planner: unsupported Iceberg type " + type);
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto name = (fs::temp_directory_path() / "lemo-iceberg-XXXXXX").string();
        require(mkdtemp(name.data()) != nullptr, "temporary directory failed"); path = name;
    }
    ~Temporary() { lemo::temporary_cleanup().remove(path); }
};
void validate_parquet_fields(DuckDBExecutor &executor, const std::string &file,
                             const LogicalSchema &schema, const StorageSchema &storage_schema,
                             const CancellationContext &check_cancelled) {
    size_t column = 0;
    executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(file) + ", int96_as='struct')", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            check_cancelled();
            require(column < schema.size() && text(chunk, 0, row) == schema[column].name &&
                    text(chunk, 1, row) == type_sql(storage_schema[column].type), "schema evolution requires field mapping");
            ++column;
        }
        return true;
    });
    require(column == schema.size(), "schema evolution requires field mapping");
    size_t ordinal = 0;
    executor.query("SELECT name, CAST(field_id AS VARCHAR) FROM parquet_schema(" + sql_string(file) +
                   ") WHERE type IS NOT NULL", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            check_cancelled();
            require(ordinal < schema.size() && text(chunk, 0, row) == schema[ordinal].name &&
                    integer(text(chunk, 1, row)) == schema[ordinal].id, "Parquet field ID mapping mismatch");
            ++ordinal;
        }
        return true;
    });
    require(ordinal == schema.size(), "Parquet field count mismatch");
}

struct FooterReader {
    Temporary temporary;
    std::unique_ptr<FileIO> io;
    DuckDBExecutor executor{(temporary.path / "spill").string()};
    std::shared_ptr<void> subscription, io_subscription;

    FooterReader(const CancellationContext &cancel, const std::string &scheme)
        : subscription(cancel.subscribe([this] { executor.request_stop(); })) {
        if (scheme.empty()) return;
        if (scheme == "hdfs") {
            const auto env = [](const char *key) {
                const auto value = get_environment(key);
                return std::string(value ? value : "");
            };
            auto hdfs = std::make_unique<HdfsFileIO>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),
                env("LEMO_STORAGE_HDFS_AUTHORITY"), env("LEMO_STORAGE_HDFS_USER"));
            io_subscription = cancel.subscribe([session = hdfs.get()] { session->request_stop(); });
            io = std::move(hdfs);
        } else {
            io = std::make_unique<S3FileIO>();
        }
        configure_file_io_engine(*io, executor);
    }
};
}

void collect_managed_row_groups(TableCatalog &tables, uint64_t target_bytes,
                                const CancellationContext &check_cancelled) {
    // Bound attempts across all sources, including failures. Avoid starting a
    // DuckDB instance at all when the manifest has no eligible files.
    constexpr uint64_t file_limit = 64, entry_limit = 10000;
    uint64_t attempts = 0, remaining = entry_limit, attached = 0, failed = 0;
    std::map<std::string, std::unique_ptr<FooterReader>> readers;
    for (auto &entry : tables) {
        auto &table = entry.second;
        if (!table.snapshot || table.empty_source || table.schema.empty() || table.schema.size() > 256 ||
            (!table.object_uris.empty() && !table.files.empty()) || !table.file_row_groups.empty()) continue;
        const auto storage = scalar_storage_schema(table.schema);
        if (!table.parquet_read_schema.empty() && table.parquet_read_schema != storage) continue;
        const bool remote = !table.object_uris.empty();
        const auto count = remote ? table.object_uris.size() : table.files.size();
        for (size_t index = 0; index < count; ++index) {
            if (attempts == file_limit || remaining < 2 * table.schema.size()) break;
            check_cancelled();
            const auto identity = remote ? table.object_uris[index] : table.files[index].string();
            std::string scheme;
            if (remote) {
                if (identity.rfind("hdfs://", 0) == 0) scheme = "hdfs";
                else if (identity.rfind("s3://", 0) == 0) scheme = "s3";
                else continue;
            } else if (!table.files[index].is_absolute()) continue;
            const auto it = table.file_statistics.find(identity);
            if (it == table.file_statistics.end() || !it->second.data_bytes_known ||
                it->second.data_bytes <= target_bytes ||
                identity.find_first_of("*?[") != std::string::npos || table.file_row_groups.count(identity)) continue;
            auto &fixed = it->second;
            ++attempts;
            try {
                if (!remote && (!fs::is_regular_file(fs::symlink_status(identity)) ||
                                fs::file_size(identity) != fixed.data_bytes)) {
                    ++failed;
                    continue;
                }
                auto &reader = readers[scheme];
                if (!reader) reader = std::make_unique<FooterReader>(check_cancelled, scheme);
                // Keep transport-specific scan locations out of the pinned plan.
                const auto file = remote ? reader->io->scan_location(identity) : identity;
                auto &executor = reader->executor;
                check_cancelled();
                uint64_t group_count = 0;
                auto footer = parquet_statistics(executor, file, &group_count);
                if (footer.data_bytes != fixed.data_bytes || (fixed.rows_known && fixed.rows != footer.rows) ||
                    (count == 1 && table.selected_file_rows && *table.selected_file_rows != footer.rows)) {
                    ++failed;
                    continue;
                }
                if (!footer.rows || group_count < 2 || group_count > remaining / table.schema.size()) continue;
                uint64_t columns = group_count * table.schema.size();
                remaining -= columns;
                check_cancelled();
                validate_parquet_fields(executor, file, table.schema, storage, check_cancelled);
                check_cancelled();
                auto groups = parquet_row_groups(executor, file, footer.rows, group_count);
                if (groups.size() != group_count) { ++failed; continue; }
                check_cancelled();
                collect_parquet_file_columns(executor, file, table.schema, footer, columns, &groups);
                check_cancelled();
                if (columns || footer.column_evidence.unavailable != StatisticsUnavailable::None) {
                    ++failed;
                    continue;
                }
                // Never promote the optional footer to whole-table optimizer facts.
                table.file_row_groups.emplace(identity, std::move(groups));
                fixed.rows = footer.rows;
                fixed.rows_known = true;
                ++attached;
            } catch (const Cancelled &) {
                throw;
            } catch (...) {
                check_cancelled();
                ++failed;
            }
        }
    }
    check_cancelled();
    log_planning_decision("planning", "managed_row_groups", [&](LogRecord &record) {
        record.field("attempted_files", attempts).field("attached_files", attached)
            .field("failed_files", failed).field("charged_columns", entry_limit - remaining);
    });
}
bool IcebergPartitionDomain::overlaps(__int128 lower, __int128 upper) const {
    const auto first = std::lower_bound(intervals.begin(), intervals.end(), lower,
        [](const auto &interval, __int128 bound) { return interval.second < bound; });
    return first != intervals.end() && first->first <= upper;
}

IcebergTableFormat::IcebergTableFormat(fs::path extensions) : extension_directory_(fs::absolute(extensions).lexically_normal()) {}
PlannedScan IcebergTableFormat::plan(const CatalogSnapshot &snapshot, const FileIO &io) const {
    return plan_impl(snapshot, io, std::nullopt, {}, false, {});
}
PlannedScan IcebergTableFormat::plan_pinned(const CatalogSnapshot &snapshot, int64_t snapshot_id,
                                          const FileIO &io, const IcebergPartitionDomains &domains,
                                          bool retain_partition_values, const CancellationContext &check_cancelled) const {
    require(snapshot_id >= 0, "invalid pinned snapshot ID");
    return plan_impl(snapshot, io, snapshot_id, domains, retain_partition_values, check_cancelled);
}
PlannedScan IcebergTableFormat::plan_impl(const CatalogSnapshot &snapshot, const FileIO &io,
                                        std::optional<int64_t> pinned_snapshot,
                                        const IcebergPartitionDomains &domains, bool retain_partition_values, const CancellationContext &check_cancelled) const {
    check_cancelled();
    require(snapshot.revision > 0 && !snapshot.table_id.empty(), "invalid Catalog snapshot");
    validate_schema(snapshot.schema);
    const auto metadata = io.read_metadata(snapshot.metadata_uri);
    check_cancelled();
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    // Drain this subscription before the query-owned executor is destroyed.
    // Permanent stop also fences subsequent statements after an engine reset.
    auto cancelled = check_cancelled.subscribe([&executor] { executor.request_stop(); });
    check_cancelled();
    require(DuckDBExecutor::version() == "v2.0.0", "unvalidated DuckDB version");
    configure_httpfs(executor);
    executor.query("LOAD " + sql_string((extension_directory_ / "avro.duckdb_extension").string()));
    configure_file_io_engine(io, executor);
    executor.query("CREATE TEMP TABLE metadata AS SELECT " + sql_string(metadata) + "::JSON AS doc");
    PlannedScan result; result.catalog_snapshot = snapshot;
    std::string managed_root;
    executor.query("SELECT json_extract_string(doc,'$.\"format-version\"'), json_extract_string(doc,'$.\"table-uuid\"'), "
                   "COALESCE(json_extract_string(doc,'$.\"current-snapshot-id\"'),'0'), "
                   "CAST(COALESCE(json_array_length(doc,'$.snapshots'),0) AS VARCHAR), "
                   "json_extract_string(doc,'$.location') FROM metadata", [&](duckdb_data_chunk chunk) {
        require(text(chunk, 0, 0) == "2", "only Iceberg v2 is supported");
        require(text(chunk, 1, 0) == snapshot.table_id, "table UUID differs from Catalog identity");
        const auto id = text(chunk, 2, 0);
        result.table_snapshot_id = id == "-1" ? 0 : integer(id);
        require(result.table_snapshot_id > 0 || integer(text(chunk, 3, 0)) == 0, "missing current snapshot with nonempty history");
        if (pinned_snapshot) {
            managed_root = io.canonical_uri(text(chunk, 4, 0));
            require(io.canonical_uri(snapshot.metadata_uri).rfind(managed_root + "/metadata/", 0) == 0,
                    "pinned metadata outside managed table location");
        }
        return true;
    });
    require(!pinned_snapshot || result.table_snapshot_id == *pinned_snapshot,
            "Iceberg snapshot differs from pinned read");
    LogicalSchema schema;
    StorageSchema storage_schema;
    executor.query("SELECT json_extract_string(f.value,'$.id'), json_extract_string(f.value,'$.name'), "
        "json_extract_string(f.value,'$.type'), json_extract_string(f.value,'$.required'), "
        "COALESCE(json_extract_string(f.value,'$.doc'),'') "
        "FROM metadata, json_each(doc,'$.schemas') s, json_each(s.value,'$.fields') f "
        "WHERE json_extract(s.value,'$.\"schema-id\"') = json_extract(doc,'$.\"current-schema-id\"') ORDER BY CAST(f.key AS BIGINT)",
        [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                check_cancelled();
                const auto id = integer(text(chunk, 0, row)); require(id > 0 && id <= UINT32_MAX, "invalid Iceberg field ID");
                const auto required = text(chunk, 3, row); require(required == "true" || required == "false", "invalid required flag");
                const auto storage_type = iceberg_type(text(chunk, 2, row));
                const auto logical_type = managed_logical_type(storage_type, text(chunk, 4, row));
                storage_schema.push_back({static_cast<uint32_t>(id), text(chunk, 1, row), storage_type, required == "false"});
                schema.push_back({static_cast<uint32_t>(id), text(chunk, 1, row),
                    logical_type, required == "false"});
            }
            return true;
        });
    require(schema == snapshot.schema, "Iceberg schema differs from Catalog schema");
    std::vector<ScanPartition> partitions;
    if (pinned_snapshot && (retain_partition_values || !domains.empty())) {
        executor.query("SELECT json_extract_string(s.value,'$.\"spec-id\"'), "
                       "json_extract_string(f.value,'$.\"source-id\"'), "
                       "json_extract_string(f.value,'$.transform'), f.key, CAST(json_array_length(s.value,'$.fields') AS VARCHAR) "
                       "FROM metadata, json_each(doc,'$.\"partition-specs\"') s, json_each(s.value,'$.fields') f "
                       "WHERE json_array_length(doc,'$.\"partition-specs\"')=1 "
                       "AND json_extract_string(f.value,'$.transform') IN ('identity','day')",
            [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    const auto id = integer(text(chunk, 1, row));
                    const bool by_day = text(chunk, 2, row) == "day";
                    const auto field = std::find_if(schema.begin(), schema.end(), [&](const auto &column) {
                        return column.id == id &&
                            (column.type.kind == LogicalTypeId::BigInt || column.type.kind == LogicalTypeId::Integer ||
                             column.type.kind == LogicalTypeId::Date || column.type.kind == LogicalTypeId::Varchar ||
                             column.type.kind == LogicalTypeId::Boolean || column.type.kind == LogicalTypeId::Decimal ||
                             column.type.kind == LogicalTypeId::Blob || column.type.kind == LogicalTypeId::Timestamp ||
                             column.type.kind == LogicalTypeId::TimestampTz || column.type.kind == LogicalTypeId::Float ||
                             column.type.kind == LogicalTypeId::Double || column.type.kind == LogicalTypeId::Time ||
                             column.type.kind == LogicalTypeId::Uuid);
                    });
                    if (field == schema.end()) continue;
                    const auto values = domains.find(field->id);
                    const auto ordinal = integer(text(chunk, 3, row)) + 1;
                    const bool scalar = text(chunk, 4, row) == "1";
                    const auto spec_id = integer(text(chunk, 0, row));
                    if (by_day) {
                        if (field->type.kind != LogicalTypeId::Timestamp && field->type.kind != LogicalTypeId::TimestampTz)
                            continue;
                        if (values == domains.end() || values->second.text_values) continue;
                        IcebergPartitionDomain day_domain;
                        day_domain.includes_null = values->second.includes_null;
                        for (const auto &[lower, upper] : values->second.intervals) {
                            const auto first = std::max<__int128>(lower, INT64_MIN);
                            const auto last = std::min<__int128>(upper, INT64_MAX);
                            if (first > last) continue;
                            const auto begin = iceberg_day(static_cast<int64_t>(first));
                            const auto end = iceberg_day(static_cast<int64_t>(last));
                            if (!day_domain.intervals.empty() && begin <= day_domain.intervals.back().second)
                                day_domain.intervals.back().second = std::max<__int128>(
                                    day_domain.intervals.back().second, end);
                            else
                                day_domain.intervals.emplace_back(begin, end);
                        }
                        partitions.push_back({spec_id, {LogicalTypeId::Date}, ordinal, std::move(day_domain)});
                    } else {
                        if (scalar && (field->type.kind == LogicalTypeId::BigInt || field->type.kind == LogicalTypeId::Integer))
                            result.integer_identity_partition = field->id;
                        const bool retain = retain_partition_values && result.integer_identity_partition.has_value();
                        const bool bytes = field->type.kind == LogicalTypeId::Blob || field->type.kind == LogicalTypeId::Varchar;
                        const bool prune = values != domains.end() && values->second.text_values.has_value() == bytes;
                        if (retain || prune)
                            partitions.push_back({spec_id, field->type, ordinal,
                                prune ? std::optional<IcebergPartitionDomain>(values->second) : std::nullopt});
                    }
                }
                return true;
            });
    }
    // Resolve every metadata edge through FileIO; never let an extension bypass
    // its URI mapping by recursively opening paths from the pinned JSON.
    const auto metadata_edge = [&](const std::string &uri) {
        auto path = io.canonical_uri(uri);
        if (pinned_snapshot) {
            require(path.rfind(managed_root + "/metadata/", 0) == 0, "manifest outside managed table");
            if (path.front() == '/') {
                require(!fs::is_symlink(path) && fs::weakly_canonical(fs::path(path).parent_path()).string()
                        == fs::path(path).parent_path().string(), "invalid local managed manifest");
            }
        }
        return path;
    };
    std::string summary_columns;
    std::vector<const ScanPartition *> summary_fields;
    for (const auto &partition : partitions) {
        // Float manifest ordering distinguishes signed zeros. Use entry equality instead.
        if (!partition.domain || partition.float_partition()) continue;
        const auto field = "(partitions[" + std::to_string(partition.ordinal) + "])";
        if (partition.bytes_partition() || partition.decimal_partition() || partition.uuid_partition())
            summary_columns += "," + field + ".lower_bound," + field + ".upper_bound";
        else
            summary_columns += ",coalesce(hex(" + field + ".lower_bound),''),coalesce(hex(" +
                field + ".upper_bound),'')";
        summary_columns += ",coalesce(CAST(" + field + ".contains_null AS VARCHAR),'')";
        summary_fields.push_back(&partition);
    }
    std::vector<std::pair<std::string, bool>> manifests;
    std::set<std::string> manifest_seen;
    if (result.table_snapshot_id > 0) {
        std::string list;
        executor.query("SELECT json_extract_string(s.value,'$.\"manifest-list\"') FROM metadata,json_each(doc,'$.snapshots') s "
            "WHERE json_extract_string(s.value,'$.\"snapshot-id\"')=" + sql_string(std::to_string(result.table_snapshot_id)),
            [&](duckdb_data_chunk chunk) {
                require(list.empty() && duckdb_data_chunk_get_size(chunk) == 1, "ambiguous current snapshot");
                list = metadata_edge(text(chunk, 0, 0)); return true;
            });
        require(!list.empty(), "current snapshot missing manifest list");
        executor.query("SELECT manifest_path,CAST(content AS VARCHAR)" +
            std::string(partitions.empty() ? "" : ",CAST(partition_spec_id AS VARCHAR)") + summary_columns +
            " FROM read_avro(" +
            sql_string(io.scan_location(list)) + ")", [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    check_cancelled();
                    require(text(chunk, 1, row) == "0", "delete manifests are not supported");
                    const auto manifest = io.canonical_uri(text(chunk, 0, row));
                    require(manifest_seen.insert(manifest).second, "duplicate manifest");
                    if (manifest_seen.size() > 10000)
                        throw IcebergManifestScanLimit("scan planner: too many manifests");
                    const bool matching_spec = !partitions.empty() &&
                        integer(text(chunk, 2, row)) == partitions.front().spec_id;
                    bool excluded = false;
                    for (size_t index = 0; matching_spec && index < summary_fields.size(); ++index) {
                        const auto &partition = *summary_fields[index];
                        const auto &domain = partition.domain;
                        const idx_t lower_column = 3 + 3 * index;
                        const idx_t upper_column = lower_column + 1;
                        const bool null_may_match = domain->includes_null && text(chunk, upper_column + 1, row) != "false";
                        bool value_may_match;
                        if (partition.bytes_partition()) {
                            const auto lower = bytes_at(duckdb_data_chunk_get_vector(chunk, lower_column), row);
                            const auto upper = bytes_at(duckdb_data_chunk_get_vector(chunk, upper_column), row);
                            if (lower && upper && *lower <= *upper) {
                                const auto value = domain->text_values->lower_bound(*lower);
                                value_may_match = value != domain->text_values->end() && *value <= *upper;
                            } else value_may_match = !domain->text_values->empty();
                        } else {
                            const auto lower = partition.uuid_partition()
                                ? uuid_bound(bytes_at(duckdb_data_chunk_get_vector(chunk, lower_column), row))
                                : partition.decimal_partition() ? decimal_bound(bytes_at(duckdb_data_chunk_get_vector(chunk, lower_column), row))
                                : numeric_bound(text(chunk, lower_column, row), partition.type.kind);
                            const auto upper = partition.uuid_partition()
                                ? uuid_bound(bytes_at(duckdb_data_chunk_get_vector(chunk, upper_column), row))
                                : partition.decimal_partition() ? decimal_bound(bytes_at(duckdb_data_chunk_get_vector(chunk, upper_column), row))
                                : numeric_bound(text(chunk, upper_column, row), partition.type.kind);
                            value_may_match = !domain->intervals.empty() &&
                                (!lower || !upper || *lower > *upper || domain->overlaps(*lower, *upper));
                        }
                        if (!null_may_match && !value_may_match) {
                            excluded = true;
                            break;
                        }
                    }
                    if (excluded) continue;
                    // One HDFS route is already occupied by the manifest list.
                    if (pinned_snapshot && list.rfind("hdfs://",0) == 0 && manifests.size() == 9999)
                        throw IcebergManifestScanLimit("scan planner: too many HDFS manifest routes");
                    manifests.emplace_back(metadata_edge(manifest), matching_spec);
                }
                return true;
            });
    }
    std::set<std::string> unique;
    std::vector<std::string> identities;
    size_t entries = 0;
    if (pinned_snapshot) result.table.statistics.emplace();
    for (const auto &entry : manifests) {
        check_cancelled();
        const auto &manifest = entry.first;
        const bool matching_spec = entry.second;
        std::string entry_columns;
        if (matching_spec) {
            entry_columns = ",data_file.partition IS NULL";
            for (const auto &partition : partitions) {
                const auto field = "struct_extract_at(data_file.partition," +
                    std::to_string(partition.ordinal) + ")";
                entry_columns += partition.uuid_partition() ? ",CAST(" + field + " AS BLOB)" : "," + field;
            }
        }
        executor.query("SELECT CAST(status AS VARCHAR),CAST(data_file.content AS VARCHAR),"
            "data_file.file_path,upper(data_file.file_format)" +
            std::string(pinned_snapshot ? ",CAST(data_file.file_size_in_bytes AS VARCHAR)" : "") +
            entry_columns +
            (pinned_snapshot ? ",CAST(data_file.record_count AS VARCHAR)" : "") +
            " FROM read_avro(" + sql_string(io.scan_location(manifest)) + ")",
            [&](duckdb_data_chunk chunk) {
                struct EntryPartition {
                    duckdb_vector value;
                    duckdb_type kind;
                    duckdb_type physical_type;
                    bool known_type;
                };
                std::vector<EntryPartition> entry_partitions;
                for (size_t index = 0; matching_spec && index < partitions.size(); ++index) {
                    const auto &partition = partitions[index];
                    auto value = duckdb_data_chunk_get_vector(chunk, 6 + index);
                    auto type = value ? duckdb_vector_get_column_type(value) : nullptr;
                    const auto kind = type ? duckdb_get_type_id(type) : DUCKDB_TYPE_INVALID;
                    auto physical_type = DUCKDB_TYPE_INVALID;
                    if (partition.decimal_partition() && kind == DUCKDB_TYPE_DECIMAL &&
                        duckdb_decimal_width(type) == partition.type.precision &&
                        duckdb_decimal_scale(type) == partition.type.scale)
                        physical_type = duckdb_decimal_internal_type(type);
                    if (type) duckdb_destroy_logical_type(&type);
                    const bool known_type =
                        ((partition.type.kind == LogicalTypeId::BigInt && kind == DUCKDB_TYPE_BIGINT) ||
                         ((partition.type.kind == LogicalTypeId::Integer || partition.type.kind == LogicalTypeId::Date) &&
                          kind == DUCKDB_TYPE_INTEGER) ||
                         (partition.type.kind == LogicalTypeId::Date && kind == DUCKDB_TYPE_DATE) ||
                         (partition.type.kind == LogicalTypeId::Boolean && kind == DUCKDB_TYPE_BOOLEAN) ||
                         (partition.decimal_partition() && (physical_type == DUCKDB_TYPE_SMALLINT ||
                          physical_type == DUCKDB_TYPE_INTEGER || physical_type == DUCKDB_TYPE_BIGINT ||
                          physical_type == DUCKDB_TYPE_HUGEINT)) ||
                         ((partition.binary_partition() || partition.uuid_partition()) && kind == DUCKDB_TYPE_BLOB) ||
                         (partition.type.kind == LogicalTypeId::Time &&
                          (kind == DUCKDB_TYPE_TIME || kind == DUCKDB_TYPE_BIGINT)) ||
                         (partition.bytes_partition() && !partition.binary_partition() && kind == DUCKDB_TYPE_VARCHAR) ||
                         (partition.timestamp_partition() && (kind == DUCKDB_TYPE_BIGINT || kind == DUCKDB_TYPE_TIMESTAMP ||
                                                  kind == DUCKDB_TYPE_TIMESTAMP_TZ)) ||
                         (partition.type.kind == LogicalTypeId::Float && kind == DUCKDB_TYPE_FLOAT) ||
                         (partition.type.kind == LogicalTypeId::Double && kind == DUCKDB_TYPE_DOUBLE));
                    entry_partitions.push_back({value, kind, physical_type, known_type});
                }
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    check_cancelled();
                    if (++entries > 100000)
                        throw IcebergManifestScanLimit("scan planner: too many manifest entries");
                    const auto status = text(chunk, 0, row);
                    require(status == "0" || status == "1" || status == "2", "unknown manifest status");
                    if (status == "2") continue;
                    require(text(chunk, 1, row) == "0", "delete files are not supported");
                    require(text(chunk, 3, row) == "PARQUET", "only Parquet data files supported");
                    bool known_partition = false;
                    std::optional<__int128> partition_value;
                    bool excluded = false;
                    for (size_t index = 0; index < entry_partitions.size(); ++index) {
                        const auto &[value, kind, physical_type, known_type] = entry_partitions[index];
                        if (!known_type) continue;
                        partition_value.reset();

                        const auto &partition = partitions[index];
                        const auto &domain = partition.domain;
                        const auto missing = duckdb_data_chunk_get_vector(chunk, 5);
                        known_partition = !static_cast<const bool *>(duckdb_vector_get_data(missing))[row];
                        if (known_partition && partition.bytes_partition()) {
                            const auto key = bytes_at(value, row);
                            if (domain && (key ? !domain->text_values->count(*key)
                                               : !domain->includes_null)) {
                                excluded = true;
                                break;
                            }
                        } else if (known_partition) {
                            const auto validity = duckdb_vector_get_validity(value);
                            if (!validity || duckdb_validity_row_is_valid(validity,row)) {
                                const auto *data = duckdb_vector_get_data(value);
                                if (partition.uuid_partition()) {
                                    partition_value = uuid_bound(bytes_at(value, row));
                                    require(partition_value.has_value(), "invalid UUID partition value");
                                }
                                else if (kind == DUCKDB_TYPE_DATE) partition_value = static_cast<const duckdb_date *>(data)[row].days;
                                else if (kind == DUCKDB_TYPE_INTEGER) partition_value = static_cast<const int32_t *>(data)[row];
                                else if (kind == DUCKDB_TYPE_BOOLEAN) partition_value = static_cast<const bool *>(data)[row];
                                else if (partition.decimal_partition()) partition_value = decimal_partition_value(data, row, physical_type);
                                else if (kind == DUCKDB_TYPE_TIME)
                                    partition_value = static_cast<const duckdb_time *>(data)[row].micros;
                                else if (kind == DUCKDB_TYPE_TIMESTAMP || kind == DUCKDB_TYPE_TIMESTAMP_TZ)
                                    partition_value = static_cast<const duckdb_timestamp *>(data)[row].micros;
                                else if (kind == DUCKDB_TYPE_FLOAT)
                                    partition_value = float_equality_key(static_cast<const float *>(data)[row]);
                                else if (kind == DUCKDB_TYPE_DOUBLE)
                                    partition_value = float_equality_key(static_cast<const double *>(data)[row]);
                                else partition_value = static_cast<const int64_t *>(data)[row];
                            }
                            if (domain && !(partition_value ? domain->overlaps(*partition_value, *partition_value)
                                                            : domain->includes_null)) {
                                excluded = true;
                                break;
                            }
                        }
                    }
                    if (excluded) continue;
                    const auto identity = io.canonical_uri(text(chunk, 2, row));
                    if (retain_partition_values && result.integer_identity_partition && known_partition)
                        result.file_partition_values.emplace(identity.front() == '/' ? "file://" + identity : identity,
                            partition_value ? std::optional<int64_t>(static_cast<int64_t>(*partition_value)) : std::nullopt);
                    require(unique.insert(identity).second, "duplicate live data file");
                    if (pinned_snapshot) {
                        require(identity.rfind(managed_root + "/data/", 0) == 0, "data file outside managed table");
                        TableStatistics statistics;
                        statistics.data_bytes = integer(text(chunk, 4, row));
                        statistics.rows = integer(text(chunk, matching_spec ? 6 + partitions.size() : 5, row));
                        add_statistics(*result.table.statistics, statistics);
                        require(statistics.data_bytes > 0, "invalid Iceberg data file size");
                        result.table.file_statistics.emplace(identity, std::move(statistics));
                    }
                    identities.push_back(identity);
                    if (identity.rfind("s3://", 0) == 0 || identity.rfind("hdfs://", 0) == 0) {
                        validate_object_uri(identity);
                        result.table.object_uris.push_back(identity);
                    } else result.table.files.push_back(identity);
                    if (identities.size() > 10000)
                        throw IcebergManifestScanLimit("scan planner: too many scan files");
                }
                return true;
            });
    }
    result.table.empty_source = identities.empty();
    result.table.schema = schema;
    result.table.parquet_read_schema = storage_schema;
    result.table.snapshot = SourceSnapshot{snapshot.table_id, snapshot.revision, snapshot.metadata_uri, result.table_snapshot_id};
    if (pinned_snapshot) {
        log_planning_decision("planning", "iceberg_partition_pruning", [&](LogRecord &record) {
            const bool applied = std::any_of(partitions.begin(), partitions.end(), [](const auto &field) {
                return field.domain.has_value();
            });
            record.field("source", snapshot.name).field("applied", uint64_t(applied))
                .field("manifest_count", uint64_t(manifest_seen.size())).field("manifests_read", uint64_t(manifests.size()))
                .field("files_selected", uint64_t(identities.size()));
        });
        check_cancelled();
        return result;
    }
    result.table.statistics = TableStatistics{};
    uint64_t remaining_columns = 10000;
    const bool local_columns = result.table.object_uris.empty() && scalar_storage_schema(schema) == storage_schema;
    uint64_t remaining_groups = 10000;
    for (const auto &identity : identities) {
        const auto file = io.scan_location(identity);
        const auto statistics = parquet_statistics(executor, file);
        result.table.file_statistics.emplace(identity, statistics);
        if (remaining_groups) {
            auto groups = parquet_row_groups(executor, file, statistics.rows, remaining_groups);
            if (groups.size() > 1) {
                remaining_groups -= groups.size();
                result.table.file_row_groups.emplace(identity, std::move(groups));
            }
        }
        add_statistics(*result.table.statistics, statistics);
        validate_parquet_fields(executor, file, schema, storage_schema, check_cancelled);
        // Keep file-local observations separate from full-table optimizer
        // facts. Only collect after name, type, order and Iceberg ID checks.
        if (local_columns) {
            check_cancelled();
            auto groups = result.table.file_row_groups.find(identity);
            collect_parquet_file_columns(executor, file, schema, result.table.file_statistics.at(identity),
                remaining_columns, groups == result.table.file_row_groups.end() ? nullptr : &groups->second);
        }
    }
    check_cancelled();
    return result;
}
ScanPlanner::ScanPlanner(CatalogClient &catalog, const TableFormat &format, const FileIO &io)
    : catalog_(catalog), format_(format), io_(io) {}
PlannedScan ScanPlanner::plan(const std::string &table, std::optional<int64_t> revision) const {
    return format_.plan(catalog_.load(table, revision), io_);
}
} // namespace lemo
