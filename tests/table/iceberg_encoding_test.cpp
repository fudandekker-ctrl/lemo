#include "../schema_fixture.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/table/iceberg_write.hpp"
#include "cspark/catalog/catalog.hpp"
#include "cspark/table/scan.hpp"
#include <fstream>
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <stdexcept>

namespace fs = std::filesystem;
int main(int argc, char **argv) {
    try {
        if (argc != 3) throw std::runtime_error("expected extensions and fresh output directory");
        const auto extensions = fs::absolute(argv[1]);
        const auto root = fs::absolute(argv[2]);
        if (!fs::create_directory(root)) throw std::runtime_error("output directory already exists");
        cspark::DuckDBExecutor executor((root / "spill").string());
        executor.query("SET autoinstall_known_extensions=false");
        executor.query("SET autoload_known_extensions=false");
        for (const auto &name : {"avro", "httpfs", "iceberg"})
            executor.query("LOAD " + cspark::sql_string((extensions / (std::string(name) + ".duckdb_extension")).string()));
        cspark::CatalogStore catalog(root / "catalog.sqlite");
        std::vector<cspark::IcebergManifest> manifests;
        std::vector<std::string> snapshots;
        const auto scalar = [&](const std::string &sql) {
            std::string value;
            executor.query(sql, [&](duckdb_data_chunk chunk) {
                if (duckdb_data_chunk_get_size(chunk) != 1) throw std::runtime_error("expected JSON scalar");
                auto strings = static_cast<duckdb_string_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
                value.assign(duckdb_string_t_data(strings), duckdb_string_t_length(strings[0]));
                return true;
            });
            return value;
        };
        std::string previous_metadata;
        for (int round = 0; round < 2; ++round) {
            const auto suffix = round ? "-2" : "";
            const auto data = root / (std::string("data") + suffix + ".parquet");
            const auto manifest_path = root / (std::string("manifest") + suffix + ".avro");
            const auto list_path = root / (std::string("list") + suffix + ".avro");
            const auto metadata_path = root / (std::string("table") + suffix + ".metadata.json");
            const int snapshot_id = 42 + round;
            const cspark::CatalogCommit request{"append-" + std::to_string(round),
                "6f76de2a-0933-48b2-91d3-2387328f8d50", "orders", round, metadata_path.string(), cspark::raw_schema()};
            catalog.begin_write(request);
            catalog.reserve_files(request.request_id, {data.string(), manifest_path.string(), list_path.string(), metadata_path.string()});

            const auto file = cspark::write_iceberg_parquet(executor,
                "SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(NULL,NULL)) t(user_id,amount)",
                cspark::raw_schema(), root / "data.staged", data);
            const std::string schema = R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"user_id","required":false,"type":"long"},{"id":2,"name":"amount","required":false,"type":"long"}]})";
            manifests.push_back(cspark::write_iceberg_data_manifest(executor, cspark::raw_schema(),
                0, 0, snapshot_id, round + 1, {file}, root / "manifest.staged", manifest_path));
            cspark::write_iceberg_manifest_list(executor, manifests, snapshot_id,
                round ? std::optional<int64_t>(42) : std::nullopt, round + 1, root / "list.staged", list_path);
            const auto timestamp = std::to_string(1700000000000LL + round);
            const auto snapshot = scalar("SELECT json_object('snapshot-id'," + std::to_string(snapshot_id) +
                (round ? ", 'parent-snapshot-id',42" : "") + ", 'sequence-number'," + std::to_string(round + 1) +
                ", 'timestamp-ms'," + timestamp + ", 'manifest-list'," + cspark::sql_string(list_path.string()) +
                ", 'schema-id',0, 'summary',json_object('operation','append','added-data-files','1','added-records','2'))");
            snapshots.push_back(snapshot);
            const cspark::IcebergAppendMetadata append_request{
                request.table_id, (root / "table.metadata.json").string(), 42, 1, 43, 1700000000001LL,
                list_path.string(), 1, 2};
            const auto metadata = round ? cspark::build_iceberg_append_metadata(executor, previous_metadata, append_request) : scalar("SELECT json_object('format-version',2, 'table-uuid','6f76de2a-0933-48b2-91d3-2387328f8d50',"
                "'location'," + cspark::sql_string(root.string()) + ", 'last-sequence-number'," + std::to_string(round + 1) +
                ", 'last-updated-ms'," + timestamp + ", 'last-column-id',2, 'schemas',json_array(json(" + cspark::sql_string(schema) +
                ")), 'current-schema-id',0, 'partition-specs',json('[{\"spec-id\":0,\"fields\":[]}]'),"
                "'default-spec-id',0, 'last-partition-id',999, 'properties',json('{\"owner\":\"test\"}'),'x-cspark-test',json('{\"nullable\":null,\"preserve\":[1,2]}'), 'current-snapshot-id'," + std::to_string(snapshot_id) +
                ", 'snapshots',json(" + cspark::sql_string("[" + snapshots[0] + (round ? "," + snapshots[1] : "") + "]") +
                "), 'snapshot-log',json(" + cspark::sql_string("[{\"timestamp-ms\":1700000000000,\"snapshot-id\":42}" +
                    std::string(round ? ",{\"timestamp-ms\":1700000000001,\"snapshot-id\":43}]" : "]")) +
                "), 'sort-orders',json('[{\"order-id\":0,\"fields\":[]}]'), 'default-sort-order-id',0,"
                "'refs',json_object('main',json_object('snapshot-id'," + std::to_string(snapshot_id) + ", 'type','branch','min-snapshots-to-keep',2),'audit',json_object('snapshot-id',42,'type','tag')))");
            previous_metadata = metadata;
            { std::ofstream out(root / "metadata.staged"); out.exceptions(std::ios::badbit | std::ios::failbit); out << metadata; out.close(); }
            cspark::publish_local_file(root / "metadata.staged", metadata_path);
            const auto committed = catalog.commit(request);
            if (catalog.commit(request).revision != committed.revision)
                throw std::runtime_error("commit replay changed revision");
            cspark::IcebergTableFormat format(extensions);
            cspark::LocalFileIO io;
            format.plan(committed, io);
            format.plan(catalog.load("orders", 1), io);
            fs::remove(root / "metadata.staged");
            fs::remove(root / "list.staged");
            fs::remove(root / "data.staged");
            fs::remove(root / "manifest.staged");
        }
        const cspark::Schema typed_schema{{10, "key\"id", {}, false},
            {20, "money", {cspark::TypeKind::Decimal, 38, 9}, false},
            {30, "flag", {cspark::TypeKind::Boolean}}, {40, "label", {cspark::TypeKind::Varchar}}};
        const std::string typed_sql = "SELECT * FROM (VALUES ('-9223372036854775808'::BIGINT,"
            "12345678901234567890.123456789::DECIMAL(38,9),TRUE,'a''b'),"
            "(7::BIGINT,-0.000000001::DECIMAL(38,9),NULL,NULL)) t(\"key\"\"id\",money,flag,label)";
        const auto typed_file = cspark::write_iceberg_parquet(executor, typed_sql, typed_schema,
            root / "typed.staged", root / "typed.parquet");
        const auto empty_file = cspark::write_iceberg_parquet(executor,
            "SELECT * FROM (" + typed_sql + ") t WHERE false", typed_schema,
            root / "typed-empty.staged", root / "typed-empty.parquet");
        if (typed_file.rows != 2 || empty_file.rows != 0) throw std::runtime_error("data descriptor row count wrong");
        const auto typed_digest = cspark::fingerprint_local_file(typed_file.path);
        const auto imported = cspark::import_iceberg_parquet(executor, typed_schema, typed_file.path,
            root / "imported.parquet", 2, typed_digest);
        const auto imported_empty = cspark::import_iceberg_parquet(executor, typed_schema, empty_file.path,
            root / "imported-empty.parquet", 0, cspark::fingerprint_local_file(empty_file.path));
        if (imported.rows != 2 || imported_empty.rows != 0 || imported.bytes != typed_file.bytes ||
            cspark::fingerprint_local_file(imported.path).sha256 != typed_digest.sha256)
            throw std::runtime_error("import changed selected bytes or counts");
        cspark::write_iceberg_data_manifest(executor, typed_schema, 7, 3, 101, 1,
            {imported, imported_empty}, root / "imported-manifest.staged", root / "imported-manifest.avro");
        const auto reject_import = [&](const cspark::Schema &schema, int64_t rows,
            const cspark::FileFingerprint &digest, const fs::path &source) {
            bool rejected = false;
            try { cspark::import_iceberg_parquet(executor, schema, source, root / "rejected-import.parquet", rows, digest); }
            catch (const std::exception &) { rejected = true; }
            if (!rejected || fs::exists(root / "rejected-import.parquet"))
                throw std::runtime_error("invalid selected file imported");
        };
        auto wrong_ids = typed_schema; wrong_ids[0].id = 11;
        reject_import(wrong_ids, 2, typed_digest, typed_file.path);
        auto wrong_type = typed_schema; wrong_type[1].type.scale = 8;
        reject_import(wrong_type, 2, typed_digest, typed_file.path);
        auto required_flag = typed_schema; required_flag[2].nullable = false;
        reject_import(required_flag, 2, typed_digest, typed_file.path);
        reject_import(typed_schema, 3, typed_digest, typed_file.path);
        auto wrong_digest = typed_digest; wrong_digest.sha256[0] = wrong_digest.sha256[0] == '0' ? '1' : '0';
        reject_import(typed_schema, 2, wrong_digest, typed_file.path);
        fs::create_symlink(typed_file.path, root / "linked.parquet");
        reject_import(typed_schema, 2, typed_digest, root / "linked.parquet");
        bool overwrite_rejected = false;
        try { cspark::import_iceberg_parquet(executor, typed_schema, typed_file.path, imported.path, 2, typed_digest); }
        catch (const std::exception &) { overwrite_rejected = true; }
        if (!overwrite_rejected || cspark::fingerprint_local_file(imported.path).sha256 != typed_digest.sha256)
            throw std::runtime_error("import overwrote existing publication");
        const auto typed_manifest = cspark::write_iceberg_data_manifest(executor, typed_schema, 7, 3, 99, 1,
            {typed_file, empty_file}, root / "typed-manifest.staged", root / "typed-manifest.avro");
        if (typed_manifest.added_files != 2 || typed_manifest.added_rows != 2)
            throw std::runtime_error("multi-file manifest counts wrong");
        bool null_rejected = false;
        try { cspark::write_iceberg_parquet(executor,
            "SELECT NULL::BIGINT AS \"key\"\"id\", 1::DECIMAL(38,9) AS money, TRUE AS flag, 'x' AS label",
            typed_schema, root / "invalid-null.staged", root / "invalid-null.parquet"); }
        catch (const std::invalid_argument &) { null_rejected = true; }
        if (!null_rejected || fs::exists(root / "invalid-null.parquet")) throw std::runtime_error("required NULL published");
        bool type_rejected = false;
        try { cspark::write_iceberg_parquet(executor,
            "SELECT 1::INTEGER AS user_id, 2::BIGINT AS amount", cspark::raw_schema(),
            root / "invalid-type.staged", root / "invalid-type.parquet"); }
        catch (const std::invalid_argument &) { type_rejected = true; }
        if (!type_rejected || fs::exists(root / "invalid-type.staged")) throw std::runtime_error("wrong type written");
        bool duplicate_rejected = false;
        try { cspark::write_iceberg_data_manifest(executor, typed_schema, 7, 3, 99, 1,
            {typed_file, typed_file}, root / "duplicate.staged", root / "duplicate.avro"); }
        catch (const std::invalid_argument &) { duplicate_rejected = true; }
        if (!duplicate_rejected || fs::exists(root / "duplicate.staged")) throw std::runtime_error("duplicate data file written");
        const auto replacement_manifest = cspark::write_iceberg_data_manifest(executor, typed_schema, 7, 3, 100, 2,
            {empty_file}, root / "typed-replacement.staged", root / "typed-replacement.avro", {{typed_file, 0, 1}});
        if (replacement_manifest.deleted_files != 1 || replacement_manifest.deleted_rows != 2 ||
            replacement_manifest.min_sequence_number != 2) throw std::runtime_error("overwrite manifest counts wrong");
        for (const auto &deleted : std::vector<std::vector<cspark::IcebergDeletedDataFile>>{
            {{empty_file, 0, 1}}, {{typed_file, 0, 1}, {typed_file, 0, 1}},
            {{typed_file, -1, 1}}, {{typed_file, 1, 2}}, {{typed_file, 1, 0}}}) {
            bool rejected = false;
            try { cspark::write_iceberg_data_manifest(executor, typed_schema, 7, 3, 100, 2,
                {empty_file}, root / "invalid-deletion.staged", root / "invalid-deletion.avro", deleted); }
            catch (const std::invalid_argument &) { rejected = true; }
            if (!rejected || fs::exists(root / "invalid-deletion.staged"))
                throw std::runtime_error("invalid deletion entries written");
        }
        const auto first_json = cspark::LocalFileIO().read_metadata((root / "table.metadata.json").string());
        const auto reference_metadata = root / "reference-check.metadata.json";
        const auto validate_references = [&](const std::string &json) {
            { std::ofstream out(reference_metadata); out << json; }
            return cspark::collect_iceberg_references(reference_metadata.string(),
                "6f76de2a-0933-48b2-91d3-2387328f8d50", extensions, cspark::LocalFileIO{});
        };
        for (const auto &patch : {R"({"format-version":3})", R"({"metadata-log":{}})",
            R"({"metadata-log":[{"timestamp-ms":1,"metadata-file":"/missing/cspark.metadata.json"}]})",
            R"({"statistics":[{}]})", R"({"refs":{"bad":{"snapshot-id":999,"type":"tag"}}})"}) {
            bool failed = false;
            try { validate_references(scalar("SELECT json_merge_patch(" + cspark::sql_string(first_json) +
                "::JSON," + cspark::sql_string(patch) + "::JSON)")); }
            catch (const std::exception &) { failed = true; }
            if (!failed) throw std::runtime_error("incomplete reference traversal accepted");
        }
        const auto stats_path = (root / "column-stats.puffin").string();
        const auto partition_stats_path = (root / "partition-stats.parquet").string();
        const auto with_stats = scalar("SELECT json_merge_patch(" + cspark::sql_string(first_json) +
            "::JSON,json_object('statistics',json_array(json_object('statistics-path'," + cspark::sql_string(stats_path) +
            ")), 'partition-statistics',json_array(json_object('statistics-path'," + cspark::sql_string(partition_stats_path) + "))))");
        const auto refs_with_stats = validate_references(with_stats);
        for (const auto &path : {stats_path, partition_stats_path})
            if (std::find(refs_with_stats.begin(), refs_with_stats.end(), path) == refs_with_stats.end())
                throw std::runtime_error("statistics reference omitted");
        const cspark::IcebergAppendMetadata valid_request{
            "6f76de2a-0933-48b2-91d3-2387328f8d50", (root / "table.metadata.json").string(),
            42, 1, 44, 1700000000002LL, (root / "new-list.avro").string(), 0, 0};
        const auto must_reject = [&](const std::string &json, const cspark::IcebergAppendMetadata &request) {
            bool rejected = false;
            try { cspark::build_iceberg_append_metadata(executor, json, request); }
            catch (const std::exception &) { rejected = true; }
            if (!rejected) throw std::runtime_error("invalid append metadata accepted");
        };
        const auto empty_base = scalar("SELECT json_merge_patch(" + cspark::sql_string(first_json) +
            "::JSON, '{\"last-sequence-number\":0,\"current-snapshot-id\":null,\"snapshots\":[],\"snapshot-log\":[],\"refs\":null}'::JSON)");
        auto empty_request = valid_request;
        empty_request.expected_snapshot_id = 0;
        empty_request.expected_sequence_number = 0;
        empty_request.manifest_list_uri = (root / "initial-empty-list.avro").string();
        cspark::write_iceberg_manifest_list(executor, {}, 44, std::nullopt, 1,
            root / "initial-empty-list.staged", root / "initial-empty-list.avro");
        const auto empty_metadata = cspark::build_iceberg_append_metadata(executor, empty_base, empty_request);
        { std::ofstream out(root / "initial-empty.metadata.json"); out << empty_metadata; }
        // A subsequent transformation must append to existing history, not replace it.
        auto subsequent_request = valid_request;
        subsequent_request.expected_snapshot_id = 43;
        subsequent_request.expected_sequence_number = 2;
        const auto subsequent = cspark::build_iceberg_append_metadata(executor, previous_metadata, subsequent_request);
        const auto history_count = scalar("SELECT CAST(json_array_length(" + cspark::sql_string(subsequent) +
            "::JSON, '$.\"metadata-log\"') AS VARCHAR)");
        if (history_count != "2") throw std::runtime_error("metadata history lost on subsequent append");
        auto invalid_request = valid_request;
        invalid_request.expected_sequence_number = 0; must_reject(first_json, invalid_request);
        invalid_request = valid_request; invalid_request.snapshot_id = 42; must_reject(first_json, invalid_request);
        invalid_request = valid_request; invalid_request.table_id = "wrong-table"; must_reject(first_json, invalid_request);
        invalid_request = valid_request; invalid_request.timestamp_ms = 1; must_reject(first_json, invalid_request);
        for (const auto &patch : {
            R"({"format-version":3})", R"({"last-sequence-number":"1"})",
            R"({"partition-specs":[{"spec-id":0,"fields":[{"name":"p"}]}]})",
            R"({"current-snapshot-id":999})", R"({"snapshot-log":{}})",
            R"({"refs":{"main":{"snapshot-id":999}}})"}) {
            const auto changed = scalar("SELECT json_merge_patch(" + cspark::sql_string(first_json) + "::JSON," + cspark::sql_string(patch) + "::JSON)");
            must_reject(changed, valid_request);
        }
        must_reject(first_json.substr(0, first_json.size()-1) + ",\"format-version\":2}", valid_request);
        cspark::write_iceberg_manifest_list(executor, {}, 44, 43, 3, root / "empty.staged", root / "empty-list.avro");
        fs::remove(root / "empty.staged");
        auto invalid = manifests;
        invalid.push_back(manifests[0]);
        bool rejected = false;
        try { cspark::write_iceberg_manifest_list(executor, invalid, 44, 43, 3, root / "bad.staged", root / "bad.avro"); }
        catch (const std::invalid_argument &) { rejected = true; }
        if (!rejected || fs::exists(root / "bad.staged")) throw std::runtime_error("duplicate manifest accepted");
        invalid = manifests;
        invalid[0].sequence_number = 4;
        rejected = false;
        try { cspark::write_iceberg_manifest_list(executor, invalid, 44, 43, 3, root / "bad.staged", root / "bad.avro"); }
        catch (const std::invalid_argument &) { rejected = true; }
        if (!rejected || fs::exists(root / "bad.staged")) throw std::runtime_error("future sequence accepted");
        std::cout << "PASS pinned offline Parquet and Avro encoding\n";
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
