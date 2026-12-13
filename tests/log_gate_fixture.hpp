#pragma once
#include "lemo/common/async_log.hpp"
#include <future>
#include <chrono>
#include <stdexcept>

namespace lemo::test {
// A blocked file writer, with an owned callback and unconditional failure unwind.
class FileLogGate {
public:
    explicit FileLogGate(const std::filesystem::path &path) {
        auto entered=std::make_shared<std::promise<void>>();
        auto ready=release_.get_future().share();
        AsyncLogFile sink(path);
        if(!sink.append_deferred([entered,ready]{entered->set_value();ready.wait();return "gate";},128))
            throw std::runtime_error("cannot admit log gate");
        if(entered->get_future().wait_for(std::chrono::seconds(5))!=std::future_status::ready)
            throw std::runtime_error("file log gate did not start");
    }
    ~FileLogGate() {open();}
    void open() {if(!opened_){opened_=true;release_.set_value();}}
private:
    std::promise<void> release_;
    bool opened_=false;
};
} // namespace lemo::test
