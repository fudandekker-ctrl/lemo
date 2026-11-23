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
namespace cspark {
class TaskState {
public:
    enum Value : int32_t { LAUNCHING=0, RUNNING=1, FINISHED=2, FAILED=3, KILLED=4, LOST=5 };
    static bool is_failed(Value state) { return state==LOST || state==FAILED; }
    static bool is_finished(Value state) { return state==FINISHED || state==FAILED || state==KILLED || state==LOST; }
    static std::string to_string(Value state) {
        switch (state) {
        case LAUNCHING:return "LAUNCHING";case RUNNING:return "RUNNING";
        case FINISHED:return "FINISHED";case FAILED:return "FAILED";
        case KILLED:return "KILLED";case LOST:return "LOST";
        }
        throw std::out_of_range("Unknown native TaskState value");
    }
    static Value with_name(const std::string &name) {
        for (int32_t i=0;i<=5;++i) if (to_string(static_cast<Value>(i))==name) return static_cast<Value>(i);
        throw std::out_of_range("No TaskState value named "+name);
    }
private:
    TaskState() = delete;
};
}
