#include "lemo/catalog/catalog_client.hpp"
#include "lemo/transaction/internal.hpp"
#include <iostream>
#include <unistd.h>

int main(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-transaction-admission-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        if (argc != 2) throw std::runtime_error("expected transaction admission case");
        lemo::CatalogClient client({"127.0.0.1", 1}, 100);
        lemo::InternalTransaction transaction(client, root);
        lemo::InternalWrite write;
        write.operation = "operation";
        write.query = "query";
        write.base.schema = {{1, "id", {}, false}};
        const std::string name = argv[1];
        std::string expected;
        if (name == "identity") {
            write.operation = "../escape";
            expected = "invalid operation/query identity";
        } else if (name == "mode") {
            write.mode = static_cast<lemo::InternalWriteMode>(99);
            expected = "invalid write mode";
        } else if (name == "revision") {
            write.base.revision = INT64_MAX;
            expected = "invalid base revision";
        } else throw std::runtime_error("unknown transaction admission case");
        for (const bool publication : {false, true}) {
            bool rejected = false;
            try {
                if (publication) transaction.prepare_for_commit(write);
                else transaction.prepare(write);
            } catch (const std::invalid_argument &error) {
                rejected = std::string(error.what()) == "internal transaction: " + expected;
            }
            if (!rejected || !std::filesystem::is_empty(root / "operations"))
                throw std::runtime_error("invalid transaction created an operation or abandonment record");
        }
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
