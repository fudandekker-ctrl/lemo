#include "worker_host.hpp"

std::unique_ptr<cspark::WorkerServer> make_registered_worker(cspark::Endpoint bind, std::string advertise,
                                                         std::filesystem::path root) {
    return std::make_unique<cspark::WorkerServer>(std::move(bind), std::move(advertise), std::move(root));
}
