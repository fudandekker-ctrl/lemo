#include "warehouse_fixture.hpp"
#include "sqlite_store.hpp"
#include "../src/catalog_manager.hpp"
#include "lemo/transport/server.hpp"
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
        auto serve = [](lemo::metadata::Service &service, const std::filesystem::path &scratch) {
            lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", scratch);
            service.install_rpc(server);
            server.start();
            std::cout << "metadata=" << server.endpoint().str() << std::endl;
            server.wait();
        };
        if (mode == "before" || mode == "after") {
            // Crash at the production publication boundary with the same
            // warehouse binding and persistent state as the restarted service.
            lemo::metadata::Service service(root, [&](bool committed) {
                if (committed == (mode == "after"))
                    _exit(74);
            });
            serve(service, root / "tmp");
            return 0;
        }
        if (mode != "conflict")
            throw std::runtime_error("invalid fault worker mode");
        bool injected = false;
        lemo::metadata::ServiceFixture service(root, [&](bool committed) {
            if (committed || injected)
                return;
            injected = true;
            // A separate real SqlCatalog writer advances the head between the
            // main transaction's metadata generation and its CAS. Only test
            // workers can bypass the normal single-service entry point.
            lemo::metadata::CatalogManager manager(root / "catalog.db");
            auto scope = manager.get("local").id;
            lemo::metadata::SqliteStore lookup(root / "catalog.db", scope);
            take(lookup.Initialize());
            auto id = take(lookup.table_identity("default", "orders"));
            lemo::metadata::CommitContext ctx{"concurrent-properties", "test-property-payload", id,
                                                "default", "orders"};
            auto store = std::make_shared<lemo::metadata::SqliteStore>(root / "catalog.db", scope, ctx);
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
            properties->Set("lemo.concurrent-test", "yes");
            take(properties->Commit());
            std::cerr << "injected real concurrent SqlCatalog property commit\n";
        });
        serve(service, root);
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
