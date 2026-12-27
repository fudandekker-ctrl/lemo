#include "lemo/common/log_record.hpp"
#include "lemo/catalog/metadata_runtime.hpp"
#include <iostream>
#include "lemo/common/environment.hpp"
#include "lemo/common/runtime_sessions.hpp"
int main(int argc, char **argv) {
    try {
        if (argc != 3)
            throw std::invalid_argument("lemo-metadata init ROOT | lemo-metadata HOST:PORT ROOT");
        std::string bind = argv[1];
        if (bind == "init") {
            lemo::metadata::Runtime::initialize(argv[2]);
            return 0;
        }
        bool ephemeral = bind.size() > 2 && bind.substr(bind.size() - 2) == ":0";
        if (ephemeral)
            bind.back() = '1';
        auto endpoint = lemo::Endpoint::parse(bind);
        if (ephemeral)
            endpoint.port = 0;
        lemo::ProcessScratch scratch;
        scratch.open(argv[2]);
        lemo::metadata::Runtime server(endpoint, argv[2]);
        server.start();
        lemo::write_log_line(std::cout, "metadata=" + server.endpoint().str(), true);
        server.wait();
        return 0;
    } catch (const std::exception &e) {
        lemo::log_stderr("metadata", "main", "ERROR", "service_failed", e.what());
        return 1;
    }
}
