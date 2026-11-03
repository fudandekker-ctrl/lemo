#pragma once
#include "cspark/common/async_log.hpp"
#include <future>
#include <stdexcept>

namespace cspark::test {
// A blocked file writer, with an owned callback and unconditional failure unwind.
class FileLogGate {
public:
    explicit FileLogGate(const std::filesystem::path &path) {
        auto entered=std::make_shared<std::promise<void>>();
        auto ready=release_.get_future().share();
        AsyncLogFile sink(path);
        if(!sink.append_deferred([entered,ready]{entered->set_value();ready.wait();return "gate";},128))
            throw std::runtime_error("cannot admit log gate");
        entered->get_future().wait();
    }
    ~FileLogGate() {open();}
    void open() {if(!opened_){opened_=true;release_.set_value();}}
private:
    std::promise<void> release_;
    bool opened_=false;
};
} // namespace cspark::test
