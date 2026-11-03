#include "cspark/common/log_record.hpp"
#include "service.hpp"
#include "cspark/transport/server.hpp"
#include <iostream>
int main(int argc, char **argv) {
    try {
        if (argc != 3)
            throw std::invalid_argument("cspark-metadata HOST:PORT ROOT");
        std::string bind = argv[1];
        bool ephemeral = bind.size() > 2 && bind.substr(bind.size() - 2) == ":0";
        if (ephemeral)
            bind.back() = '1';
        auto endpoint = cspark::Endpoint::parse(bind);
        if (ephemeral)
            endpoint.port = 0;
        cspark::metadata::Service service(argv[2]);
        cspark::NetworkServer server(endpoint, endpoint.host, argv[2]);
        service.install_rpc(server);
        server.start();
        cspark::write_log_line(std::cout, "metadata=" + server.endpoint().str(), true);
        server.wait();
        return 0;
    } catch (const std::exception &e) {
        cspark::log_stderr("metadata", "main", "ERROR", "service_failed", e.what());
        return 1;
    }
}
