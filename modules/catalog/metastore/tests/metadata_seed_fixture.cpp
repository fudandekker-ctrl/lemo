#include "lemo/catalog/metadata_client.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <iostream>
#include <charconv>
#include <vector>
int main(int argc, char **argv) {
    try {
        if (argc < 4) throw std::invalid_argument("seed fixture expects ENDPOINT ROWS_PER_FILE FILE...");
        uint64_t rows = 0; const std::string text(argv[2]);
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), rows);
        if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) throw std::invalid_argument("invalid rows");
        lemo::MetadataClient client(lemo::Endpoint::parse(argv[1]));
        const lemo::MetadataTable table{"local", "default", "orders"};
        const auto read = client.begin_read_transaction(table, "console-seed");
        lemo::MetadataWrite write{table, "seed", "seed", read.table_id, read.metadata, false, read.schema_id,
                                  read.schema};
        std::vector<lemo::MetadataFile> files;
        for (int i = 3; i < argc; ++i) {
            const auto path = std::filesystem::absolute(argv[i]);
            const auto hash = lemo::fingerprint_local_file(path);
            files.push_back({"seed", 0, static_cast<uint32_t>(i - 3), 0, path.string(), rows, hash.bytes, hash.sha256});
        }
        client.begin(write);
        client.seal(write, files);
        client.commit(write); client.commit_read_transaction(table, read.transaction_id);
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
