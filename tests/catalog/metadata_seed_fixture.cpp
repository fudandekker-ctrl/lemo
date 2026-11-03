#include "cspark/catalog/metadata_client.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <iostream>
#include <charconv>
int main(int argc, char **argv) {
    try {
        if (argc != 4) throw std::invalid_argument("seed fixture expects ENDPOINT FILE ROWS");
        uint64_t rows = 0; const std::string text(argv[3]);
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), rows);
        if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) throw std::invalid_argument("invalid rows");
        cspark::MetadataClient client(cspark::Endpoint::parse(argv[1]));
        const cspark::MetadataTable table{"local", "default", "orders"};
        const auto read = client.begin_read_transaction(table, "console-seed");
        cspark::MetadataWrite write{table, "seed", "seed", read.table_id, read.metadata, false, read.schema_id, read.schema};
        const auto path = std::filesystem::absolute(argv[2]);
        const auto hash = cspark::fingerprint_local_file(path);
        client.begin(write);
        client.seal(write, {{"seed", 0, 0, 0, path.string(), rows, hash.bytes, hash.sha256}});
        client.commit(write); client.commit_read_transaction(table, read.transaction_id);
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
