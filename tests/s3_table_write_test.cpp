#include "cspark/catalog.hpp"
#include "cspark/insert_context.hpp"
#include <iostream>
#include <fstream>
#include <iomanip>
#include "cspark/append.hpp"
#include "cspark/catalog_publication.hpp"
int main(int argc, char **argv) {
    try {
        if (argc == 8 && std::string(argv[1]) == "recovery-fixture") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto target = catalog.load("orders");
            cspark::ExecutionPlan plan;
            cspark::PlanStage stage; stage.operation = cspark::TaskOperation::WriteTable;
            stage.output_schema = target.schema;
            stage.local_sql = "SELECT user_id, CAST(SUM(sin(i)) AS BIGINT) AS amount FROM input, range(100000000) r(i) WHERE i < amount GROUP BY user_id";
            stage.tasks = {{0, {{{}, {}, "s3://cspark-test/resume-fast.parquet", false}}, 0, 0},
                           {1, {{{}, {}, "s3://cspark-test/resume-slow.parquet", false}}, 1, 0}};
            plan.stages = {stage};
            cspark::NetworkCoordinator coordinator(argv[3], {cspark::Endpoint::parse(argv[4])});
            cspark::InsertRecoveryContext context{coordinator.query_id(), cspark::Endpoint::parse(argv[2]), target.table_id,
                {"orders", target.revision, "remote-resume", 117, std::stoll(argv[7]), "",
                 std::filesystem::absolute(argv[5]).lexically_normal(), std::filesystem::absolute(argv[6]).lexically_normal()},
                 "s3", "s3://cspark-test/remote-resume"};
            cspark::save_insert_context(argv[3], context, plan);
            auto callbacks = cspark::insert_publication_callbacks(context, plan, false);
            coordinator.execute_table_remote(plan, callbacks.prepare, callbacks.confirm);
            return 0;
        }
        if (argc == 12 && (std::string(argv[1]) == "files" || std::string(argv[1]) == "published" || std::string(argv[1]) == "published-early")) {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            cspark::LocalAppendRequest request{"orders", std::stoll(argv[3]), argv[4], std::stoll(argv[5]),
                std::stoll(argv[6]), "", argv[7], argv[8]};
            std::ifstream input(argv[10]);
            if (!input) throw std::runtime_error("missing selected descriptors");
            std::vector<cspark::TableInputFile> files;
            std::string source, digest; int64_t rows; uint64_t bytes;
            while (input >> std::quoted(source) >> rows >> bytes >> std::quoted(digest))
                files.push_back({source, rows, {bytes, digest}});
            if (!input.eof()) throw std::runtime_error("invalid selected descriptors");
            if (std::string(argv[1]) == "published" || std::string(argv[1]) == "published-early") {
                const auto old = catalog.load(request.table, request.expected_revision);
                const std::string prefix = argv[9];
                const bool fresh = !catalog.write_state(request.request_id).has_value();
                if (fresh) catalog.begin_write({request.request_id, old.table_id, old.name, old.revision,
                    prefix + "/table.metadata.json", old.schema});
                std::vector<cspark::PublishedTableInputFile> remote;
                for (size_t i = 0; i < files.size(); ++i) {
                    const auto uri = prefix + "/worker-" + std::to_string(i) + ".parquet";
                    if (fresh) {
                        catalog.reserve_files(request.request_id, {uri});
                        cspark::publish_reserved_s3_file(catalog, request.request_id, files[i].source, uri, files[i].fingerprint);
                    }
                    remote.push_back({uri, files[i].rows, files[i].fingerprint});
                }
                if (fresh && request.request_id == "published-orphan") {
                    // Model an acknowledged losing Attempt and an uncertain upload.
                    const auto unused = prefix + "/unselected.parquet";
                    catalog.reserve_files(request.request_id, {unused, prefix + "/unconfirmed.parquet"});
                    cspark::publish_reserved_s3_file(catalog, request.request_id, files.front().source,
                        unused, files.front().fingerprint);
                }
                if (std::string(argv[1]) == "published-early") {
                    catalog.reserve_files(request.request_id, {prefix + "/unconfirmed.parquet"});
                    return 0; // Simulate loss before Coordinator creates operation.txt.
                }
                const auto result = std::string(argv[11]) == "overwrite" ?
                    cspark::overwrite_published_s3(catalog, request, remote, prefix) :
                    cspark::append_published_s3(catalog, request, remote, prefix);
                std::cout << "committed revision=" << result.revision << '\n';
                return 0;
            }
            const auto result = std::string(argv[11]) == "overwrite" ?
                cspark::overwrite_files_s3(catalog, request, files, argv[9]) : cspark::append_files_s3(catalog, request, files, argv[9]);
            std::cout << "committed revision=" << result.revision << '\n';
            return 0;
        }
        if (argc != 4) throw std::runtime_error("expected database UUID metadata URI");
        cspark::CatalogStore store(argv[1]);
        store.commit({"seed", argv[2], "orders", 0, argv[3], cspark::raw_schema()});
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
