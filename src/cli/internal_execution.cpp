#include "cspark/cli/internal_execution.hpp"
#include "cspark/transaction/internal.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <iostream>

namespace cspark {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}
} // namespace
void append_internal_table_sink(ExecutionPlan &plan, const Schema &schema) {
    plan_table_output(plan, schema);
}
namespace {
void print(const CatalogSnapshot &s) {
    std::cout << "committed table=" << s.table_id << " revision=" << s.revision << " metadata=" << s.metadata_uri << '\n';
}
}
bool run_internal_cli(int argc, char **argv) {
    if (argc < 2 || std::string(argv[1]).rfind("internal-", 0) != 0) return false;
    const std::string command = argv[1];
    require(argc >= 5, "internal command requires ENDPOINT WAREHOUSE and arguments");
    CatalogClient catalog(Endpoint::parse(argv[2]));
    InternalTransaction tx(catalog, argv[3]);
    if (command == "internal-create") {
        require(argc == 7, "internal-create ENDPOINT WAREHOUSE TABLE OPERATION SCHEMA_FILE");
        std::ifstream in(argv[6]);
        auto schema = metadata_schema(in);
        in >> std::ws; require(in.eof(), "trailing schema data");
        InternalWrite w{argv[5], argv[5], InternalWriteMode::Create,
                        {std::string("internal-") + argv[5], argv[4], 0, "", schema}, {}};
        tx.prepare(w); print(tx.commit(w.operation));
        return true;
    }
    if (command == "internal-resume" || command == "internal-status" ||
        command == "internal-abort" || command == "internal-reclaim") {
        require(argc == 5, "internal-resume|status|abort|reclaim ENDPOINT WAREHOUSE OPERATION");
        if (command == "internal-resume") print(tx.commit(argv[4]));
        else if (command == "internal-abort") { tx.abort(argv[4]); std::cout << "aborted\n"; }
        else if (command == "internal-reclaim") std::cout << "removed=" << tx.reclaim(argv[4]) << '\n';
        else {
            const auto state = tx.status(argv[4]);
            std::cout << (!state ? "absent" : *state == WriteState::Prepared ? "prepared" :
                         *state == WriteState::Committed ? "committed" : "aborted") << '\n';
        }
        return true;
    }
    throw std::invalid_argument("unknown administrative command; submit SQL through the master");
}
} // namespace cspark
