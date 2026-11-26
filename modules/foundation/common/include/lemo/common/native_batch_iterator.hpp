#pragma once
#include <memory>
namespace duckdb { class DataChunk; }
namespace lemo {
// A real single-pass native batch cursor. Returned batches own their buffers;
// neither a planning Borrow nor a callback into a planning owner may be held.
class NativeBatchIterator {
public:
    virtual ~NativeBatchIterator() = default;
    virtual bool has_next() = 0;
    virtual std::shared_ptr<duckdb::DataChunk> next() = 0;
    virtual void close() = 0;
};
using NativeBatchIteratorPtr = std::shared_ptr<NativeBatchIterator>;
} // namespace lemo
