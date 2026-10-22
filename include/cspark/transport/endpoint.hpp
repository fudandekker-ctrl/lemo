#pragma once
#include <cstdint>
#include <string>
#include <stdexcept>

namespace cspark {
struct Endpoint {
    std::string host = "127.0.0.1";
    uint16_t port = 0;
    std::string str() const;
    static Endpoint parse(const std::string &value);
};

class NetworkError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class WorkerBusy : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
} // namespace cspark
