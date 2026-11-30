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

// Spark 4.0.1 WriterCommitMessage[] runtime reference adapter; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/write/writer_commit_message.hpp"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

namespace lemo::connector {
// A transient runtime array, never a planning-heap field or transport codec.
// Java arrays have identity equality, immutable length and mutable nullable slots.
class WriterCommitMessageArray final {
public:
    using Ptr = std::shared_ptr<WriterCommitMessageArray>;
    using Message = std::shared_ptr<WriterCommitMessage>;
    static Ptr create(int32_t length) {
        if (length < 0) throw std::invalid_argument("negative WriterCommitMessage array length");
        return Ptr(new WriterCommitMessageArray(length));
    }
    WriterCommitMessageArray(const WriterCommitMessageArray &) = delete;
    WriterCommitMessageArray &operator=(const WriterCommitMessageArray &) = delete;
    int32_t length() const noexcept { return static_cast<int32_t>(slots_.size()); }
    Message apply(int32_t index) const { return slots_.at(checked_index(index)); }
    void update(int32_t index, Message message) { slots_.at(checked_index(index)) = std::move(message); }
    Ptr clone_array() const {
        auto copy = create(length());
        copy->slots_ = slots_;
        return copy;
    }
    bool operator==(const WriterCommitMessageArray &other) const noexcept { return this == &other; }
    bool operator!=(const WriterCommitMessageArray &other) const noexcept { return !(*this == other); }
    size_t hash_code() const noexcept { return std::hash<const void *>{}(this); }
private:
    explicit WriterCommitMessageArray(int32_t length) : slots_(static_cast<size_t>(length)) {}
    size_t checked_index(int32_t index) const {
        if (index < 0 || index >= length()) throw std::out_of_range("WriterCommitMessage array index");
        return static_cast<size_t>(index);
    }
    std::vector<Message> slots_;
};
} // namespace lemo::connector
