// Spark 4.0.1 connector/write/WriterCommitMessage.java, fixed 29434ea.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include <cstddef>
#include <functional>
namespace lemo::connector {
// Source Serializable observation interface. Transport, encoding and commit
// selection belong to their existing owners; this role adds no wire format.
class WriterCommitMessage {
public:
    virtual ~WriterCommitMessage() = default;
    // Java Object defaults. Providers can override both observers together;
    // equality must not be hard-coded to shared_ptr identity by consumers.
    // Typed observation only, not a general Java Object/serialization domain.
    virtual bool equals(const WriterCommitMessage *other) const { return this == other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
};
}
