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

// Spark 4.0.1 WriteToDataSourceV2Exec.scala:706-708; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/write/writer_commit_message.hpp"
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <utility>

namespace lemo::execution::datasources::v2 {
// Runtime result metadata only, not a PP/planning root or another Attempt
// selector. The source case class does not validate row counts or messages.
class DataWritingSparkTaskResult {
public:
    using Ptr = std::shared_ptr<DataWritingSparkTaskResult>;
    using Message = std::shared_ptr<lemo::connector::WriterCommitMessage>;
    DataWritingSparkTaskResult(int64_t num_rows, Message writer_commit_message)
        : num_rows_(num_rows), writer_commit_message_(std::move(writer_commit_message)) {}
    virtual ~DataWritingSparkTaskResult() = default;
    virtual int64_t num_rows() const { return num_rows_; }
    virtual Message writer_commit_message() const { return writer_commit_message_; }
    virtual bool can_equal(const DataWritingSparkTaskResult *other) const { return other != nullptr; }
    virtual bool equals(const DataWritingSparkTaskResult *other) const {
        if (this == other) return true;
        if (!other || num_rows() != other->num_rows()) return false;
        const auto message = writer_commit_message();
        const auto other_message = other->writer_commit_message();
        // Scala2.13.16 typed reference ==: a non-null left message always
        // calls provider equals, including same-reference and null-right cases.
        const bool same_message = message ? message->equals(other_message.get()) : !other_message;
        return same_message && other->can_equal(this);
    }
    bool operator==(const DataWritingSparkTaskResult &other) const { return equals(&other); }
    bool operator!=(const DataWritingSparkTaskResult &other) const { return !equals(&other); }
    virtual size_t hash_code() const {
        const auto rows_hash = std::hash<int64_t>{}(num_rows());
        const auto message = writer_commit_message();
        return rows_hash * 31U + (message ? message->hash_code() : 0U);
    }
    virtual Ptr copy(std::optional<int64_t> num_rows = std::nullopt,
                     std::optional<Message> writer_commit_message = std::nullopt) const {
        const auto copied_rows = num_rows ? *num_rows : this->num_rows();
        const auto copied_message = writer_commit_message ? *writer_commit_message : this->writer_commit_message();
        return std::make_shared<DataWritingSparkTaskResult>(copied_rows, copied_message);
    }
private:
    const int64_t num_rows_;
    const Message writer_commit_message_;
};
} // namespace lemo::execution::datasources::v2
