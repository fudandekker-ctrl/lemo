#include "service.hpp"
#include "sqlite_store.hpp"
#include "../../src/catalog/catalog_manager.hpp"
#include "cspark/transport/server.hpp"
#include <iceberg/arrow/arrow_io_internal.h>
#include <iceberg/catalog/sql/sql_catalog.h>
#include <iceberg/table.h>
#include <iceberg/update/update_properties.h>
#include <iceberg/table_identifier.h>
#include <unistd.h>
#include <iostream>
namespace {
template <class T> T take(iceberg::Result<T> r) {
    if (!r)
        throw std::runtime_error(r.error().message);
    return std::move(*r);
}
void take(iceberg::Status r) {
    if (!r)
        throw std::runtime_error(r.error().message);
}
} // namespace
int main(int argc, char **argv) {
    try {
        if (argc != 3)
            throw std::runtime_error("fault worker ROOT before|after|conflict");
        const std::string mode = argv[2];
        const auto root = std::filesystem::absolute(argv[1]);
        bool injected = false;
        cspark::metadata::Service service(root, [&](bool committed) {
            if (mode != "conflict") {
                if (committed == (mode == "after"))
                    _exit(74);
                return;
            }
            if (committed || injected)
                return;
            injected = true;
            // A separate real SqlCatalog writer advances the head between the
            // main transaction's metadata generation and its CAS. Only test
            // workers can bypass the normal single-service entry point.
            cspark::metadata::CatalogManager manager(root / "catalog.db");
            auto scope = manager.get("local").id;
            cspark::metadata::SqliteStore lookup(root / "catalog.db", scope);
            take(lookup.Initialize());
            auto id = take(lookup.table_identity("default", "orders"));
            cspark::metadata::CommitContext ctx{"concurrent-properties", "test-property-payload", id,
                                                "default", "orders"};
            auto store = std::make_shared<cspark::metadata::SqliteStore>(root / "catalog.db", scope, ctx);
            take(store->Initialize());
            take(store->begin_write(ctx));
            take(store->seal_write(ctx, "properties"));
            take(store->mark_committing(ctx));
            auto io = iceberg::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
            auto catalog = take(iceberg::sql::SqlCatalog::Make(
                {.name = "local", .uri = (root / "catalog.db").string(), .warehouse_location = root.string()},
                std::move(io), store));
            auto table = take(catalog->LoadTable({{{"default"}}, "orders"}));
            auto properties = take(table->NewUpdateProperties());
            properties->Set("cspark.concurrent-test", "yes");
            take(properties->Commit());
            std::cerr << "injected real concurrent SqlCatalog property commit\n";
        });
        cspark::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root,
                                     [&](const std::string &wire) { return service.request(wire); });
        server.start();
        std::cout << "metadata=" << server.endpoint().str() << std::endl;
        server.wait();
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
