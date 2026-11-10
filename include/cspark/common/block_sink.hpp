#pragma once
#include "cspark/common/managed_buffer.hpp"

namespace cspark {
// Append-only encoded output. seal() makes all bytes immutable and readable;
// it does not promise disk persistence. Destruction aborts an unsealed output.
class BlockSink {
public:
    virtual ~BlockSink() = default;
    virtual void append(const void *source, uint64_t bytes) = 0;
    virtual std::shared_ptr<const ManagedBuffer> seal() = 0;
};
class BlockSinkFactory {
public:
    virtual ~BlockSinkFactory() = default;
    virtual void request_stop() {}
    // The hint is a Worker-local correlation label, not a required file path.
    virtual std::unique_ptr<BlockSink> create(const std::string &hint) = 0;
};
} // namespace cspark
