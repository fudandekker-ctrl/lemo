#include "cspark/catalog/catalog.hpp"
#include <iostream>
#include <fstream>
#include <iomanip>
#include "cspark/transaction/append.hpp"
#include "cspark/transaction/file_publication.hpp"
#include "cspark/table/scan.hpp"
int main(int argc, char **argv) {
    try {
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
