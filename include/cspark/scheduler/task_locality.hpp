/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <cstdint>
#include <stdexcept>
#include <string>
namespace cspark::scheduler {
class TaskLocality {
public:
    enum Value : int32_t { PROCESS_LOCAL=0, NODE_LOCAL=1, NO_PREF=2, RACK_LOCAL=3, ANY=4 };
    static bool is_allowed(Value constraint, Value condition) { return condition<=constraint; }
    static std::string to_string(Value value) {
        switch (value) {
        case PROCESS_LOCAL:return "PROCESS_LOCAL";case NODE_LOCAL:return "NODE_LOCAL";
        case NO_PREF:return "NO_PREF";case RACK_LOCAL:return "RACK_LOCAL";case ANY:return "ANY";
        }
        throw std::out_of_range("Unknown native TaskLocality value");
    }
    static Value with_name(const std::string &name) {
        for (int32_t i=0;i<=4;++i) if (to_string(static_cast<Value>(i))==name) return static_cast<Value>(i);
        throw std::out_of_range("No TaskLocality value named "+name);
    }
private:
    TaskLocality() = delete;
};
}
