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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/rdd/task_context.hpp"
#include <memory>

namespace cspark {
// Source Iterator[T] reference semantics, adapted to a native object/batch lease.
// No row/value conversion, SQL kernel, cache, materialization or buffering.
// Native equivalent of source Iterator[_]; downcasts retain the element type.
class IteratorNode {
public:
    virtual ~IteratorNode() = default;
};
template<class T> class Iterator : public IteratorNode {
public:
    virtual ~Iterator() = default;
    virtual bool has_next() = 0;
    virtual std::shared_ptr<T> next() = 0;
};
template<class T> class InterruptibleIterator : public Iterator<T> {
public:
    InterruptibleIterator(std::shared_ptr<TaskContext> context, std::shared_ptr<Iterator<T>> delegate)
        : context_(std::move(context)), delegate_(std::move(delegate)) {
        if (!context_ || !delegate_) throw std::invalid_argument("InterruptibleIterator requires context and delegate");
    }
    const std::shared_ptr<TaskContext> &context() const { return context_; }
    const std::shared_ptr<Iterator<T>> &delegate() const { return delegate_; }
    bool has_next() override {
        context_->kill_task_if_interrupted();
        return delegate_->has_next();
    }
    std::shared_ptr<T> next() override { return delegate_->next(); }
private:
    const std::shared_ptr<TaskContext> context_;
    const std::shared_ptr<Iterator<T>> delegate_;
};
} // namespace cspark
