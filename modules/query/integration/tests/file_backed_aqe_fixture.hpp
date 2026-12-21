#pragma once
#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <string>

namespace lemo::test {
// Reuse the production file-backed output mode only during construction of
// the fault fixture's Workers. Query execution uses the restored environment.
struct FileBackedShuffleFixture {
    std::optional<std::string> memory,storage,local_reads;
    bool override_local_reads;
    bool active=true;
    explicit FileBackedShuffleFixture(std::optional<bool> borrow = {})
        : override_local_reads(borrow.has_value()) {
        if(const auto value=std::getenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES"))memory=value;
        if(const auto value=std::getenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE"))storage=value;
        if(const auto value=std::getenv("LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED"))local_reads=value;
        if(::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1)!=0 ||
            ::setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE","direct",1)!=0 ||
            (borrow && ::setenv("LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED",*borrow?"1":"0",1)!=0)) {
            restore();throw std::runtime_error("cannot configure native AQE file-loss fixture");
        }
    }
    void restore() {
        if(!active)return;
        if(memory)::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES",memory->c_str(),1);
        else ::unsetenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES");
        if(storage)::setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE",storage->c_str(),1);
        else ::unsetenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
        if(override_local_reads) {
            if(local_reads)::setenv("LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED",local_reads->c_str(),1);
            else ::unsetenv("LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED");
        }
        active=false;
    }
    ~FileBackedShuffleFixture(){restore();}
};
} // namespace lemo::test
