#pragma once
#include "cspark/worker/server.hpp"
std::unique_ptr<cspark::WorkerServer> make_registered_worker(cspark::Endpoint bind, std::string advertise, std::filesystem::path root);
