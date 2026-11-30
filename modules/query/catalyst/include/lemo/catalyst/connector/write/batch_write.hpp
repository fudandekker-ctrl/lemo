/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Spark 4.0.1 BatchWrite.java; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/write/physical_write_info.hpp"
#include "lemo/catalyst/connector/write/writer_commit_message_array.hpp"

namespace lemo::connector { class DataWriterFactory; }
namespace lemo::catalyst::connector {
// Source interface, independent of Write. Factory/message references below are
// transient runtime values, not retained native planning payloads.
class BatchWrite : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const BatchWrite>;
    virtual std::shared_ptr<lemo::connector::DataWriterFactory> create_batch_writer_factory(PhysicalWriteInfo::Ptr info) const = 0;
    virtual bool use_commit_coordinator() const { return true; }
    virtual void on_data_writer_commit(std::shared_ptr<lemo::connector::WriterCommitMessage>) const {}
    virtual void commit(lemo::connector::WriterCommitMessageArray::Ptr messages) const = 0;
    virtual void abort(lemo::connector::WriterCommitMessageArray::Ptr messages) const = 0;
protected:
    explicit BatchWrite(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::catalyst::connector
