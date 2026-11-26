// Spark 4.0.1 connector/write/WriterCommitMessage.java, fixed 29434ea.
// Licensed under the Apache License, Version 2.0.
#pragma once
namespace lemo::connector {
// Source Serializable observation interface. Transport, encoding and commit
// selection belong to their existing owners; this role adds no wire format.
class WriterCommitMessage { public: virtual ~WriterCommitMessage() = default; };
}
