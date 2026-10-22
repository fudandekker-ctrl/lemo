#include "cspark/table/iceberg_write.hpp"
#include <set>

namespace cspark {
LocalFileReceipt write_iceberg_manifest_list(DuckDBExecutor &executor,
    const std::vector<IcebergManifest> &manifests, int64_t snapshot_id,
    std::optional<int64_t> parent_snapshot_id, int64_t sequence_number,
    const std::filesystem::path &staging, const std::filesystem::path &destination) {
    if (snapshot_id <= 0 || sequence_number <= 0 ||
        (parent_snapshot_id && (*parent_snapshot_id <= 0 || *parent_snapshot_id == snapshot_id)) ||
        manifests.size() > 10000)
        throw std::invalid_argument("invalid Iceberg manifest list identity or size");
    std::set<std::string> paths;
    std::string rows;
    for (const auto &m : manifests) {
        if (m.path.empty() || m.path.size() > 16384 || m.path.find('\0') != std::string::npos ||
            !paths.insert(m.path).second || m.length <= 0 || m.partition_spec_id < 0 ||
            m.sequence_number < 0 || m.sequence_number > sequence_number ||
            m.min_sequence_number < 0 || m.min_sequence_number > m.sequence_number ||
            m.added_snapshot_id <= 0 || m.added_files < 0 || m.existing_files < 0 || m.deleted_files < 0 ||
            m.added_rows < 0 || m.existing_rows < 0 || m.deleted_rows < 0 ||
            (m.sequence_number == sequence_number && m.added_snapshot_id != snapshot_id))
            throw std::invalid_argument("invalid or duplicate Iceberg manifest descriptor");
        if (!rows.empty()) rows += " UNION ALL ";
        rows += "SELECT " + sql_string(m.path) + "::VARCHAR AS manifest_path," +
            std::to_string(m.length) + "::BIGINT AS manifest_length," +
            std::to_string(m.partition_spec_id) + "::INTEGER AS partition_spec_id,0::INTEGER AS content," +
            std::to_string(m.sequence_number) + "::BIGINT AS sequence_number," +
            std::to_string(m.min_sequence_number) + "::BIGINT AS min_sequence_number," +
            std::to_string(m.added_snapshot_id) + "::BIGINT AS added_snapshot_id," +
            std::to_string(m.added_files) + "::INTEGER AS added_files_count," +
            std::to_string(m.existing_files) + "::INTEGER AS existing_files_count," +
            std::to_string(m.deleted_files) + "::INTEGER AS deleted_files_count," +
            std::to_string(m.added_rows) + "::BIGINT AS added_rows_count," +
            std::to_string(m.existing_rows) + "::BIGINT AS existing_rows_count," +
            std::to_string(m.deleted_rows) + "::BIGINT AS deleted_rows_count";
    }
    if (rows.empty()) rows = "SELECT ''::VARCHAR AS manifest_path,0::BIGINT AS manifest_length,"
        "0::INTEGER AS partition_spec_id,0::INTEGER AS content,0::BIGINT AS sequence_number,"
        "0::BIGINT AS min_sequence_number,0::BIGINT AS added_snapshot_id,0::INTEGER AS added_files_count,"
        "0::INTEGER AS existing_files_count,0::INTEGER AS deleted_files_count,0::BIGINT AS added_rows_count,"
        "0::BIGINT AS existing_rows_count,0::BIGINT AS deleted_rows_count WHERE false";
    const std::pair<const char *, int> fields[] = {{"manifest_path",500},{"manifest_length",501},
        {"partition_spec_id",502},{"content",517},{"sequence_number",515},{"min_sequence_number",516},
        {"added_snapshot_id",503},{"added_files_count",504},{"existing_files_count",505},
        {"deleted_files_count",506},{"added_rows_count",512},{"existing_rows_count",513},{"deleted_rows_count",514}};
    std::string ids;
    for (const auto &field : fields) {
        if (!ids.empty()) ids += ',';
        ids += std::string(field.first) + ":{__duckdb_field_id:" + std::to_string(field.second) + ",__duckdb_nullable:false}";
    }
    executor.query("COPY (" + rows + ") TO " + sql_string(staging.string()) +
        " (FORMAT AVRO, ROOT_NAME 'manifest_file', FIELD_IDS {" + ids +
        "}, METADATA {'snapshot-id':" + sql_string(std::to_string(snapshot_id)) +
        ",'parent-snapshot-id':" + sql_string(parent_snapshot_id ? std::to_string(*parent_snapshot_id) : "null") +
        ",'sequence-number':" + sql_string(std::to_string(sequence_number)) + ",'format-version':'2'})");
    return publish_local_file(staging, destination);
}
} // namespace cspark
