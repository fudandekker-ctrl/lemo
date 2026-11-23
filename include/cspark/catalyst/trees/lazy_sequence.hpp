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
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace cspark::catalyst {
// Replayable, memoized LazyList equivalent. Constructing a sequence does not
// evaluate its producer; taking N values never probes value N+1.
template<class T> class LazySequence {
public:
    using Producer = std::function<std::optional<T>()>;
    explicit LazySequence(Producer next) : state_(std::make_shared<State>(std::move(next))) {}
    static LazySequence from_values(std::vector<T> values) {
        return LazySequence([values = std::move(values), index = size_t(0)]() mutable -> std::optional<T> {
            if (index == values.size()) return {};
            return values[index++];
        });
    }
    static LazySequence singleton(T value) { return from_values({std::move(value)}); }
    static LazySequence empty_sequence() { return from_values({}); }
    std::optional<T> at(size_t index) const {
        std::lock_guard<std::mutex> lock(state_->mutex);
        while (index >= state_->cache.size() && !state_->done && !state_->error) {
            try {
                auto next = state_->next();
                if (next) state_->cache.push_back(std::move(*next));
                else { state_->done = true; state_->next = {}; }
            } catch (...) { state_->error = std::current_exception(); state_->next = {}; }
        }
        if (index < state_->cache.size()) return state_->cache[index];
        if (state_->error) std::rethrow_exception(state_->error);
        return {};
    }
    bool empty() const { return !at(0); }
    std::vector<T> take(size_t count) const {
        std::vector<T> output;
        for (size_t index = 0; index < count; ++index) {
            auto value = at(index);
            if (!value) break;
            output.push_back(std::move(*value));
        }
        return output;
    }
    template<class U, class F> LazySequence<U> map(F function) const {
        return LazySequence<U>([input = *this, function = std::move(function), index = size_t(0)]() mutable -> std::optional<U> {
            auto value = input.at(index);
            if (!value) return {};
            auto result = function(*value);
            ++index;
            return result;
        });
    }
    template<class U, class F> LazySequence<U> flat_map(F function) const {
        return LazySequence<U>([input = *this, function = std::move(function), outer = size_t(0),
                inner_index = size_t(0), inner = std::optional<LazySequence<U>>()]() mutable -> std::optional<U> {
            for (;;) {
                if (!inner) {
                    auto value = input.at(outer);
                    if (!value) return {};
                    inner = function(*value);
                    inner_index = 0;
                }
                auto value = inner->at(inner_index);
                if (value) { ++inner_index; return value; }
                inner.reset();
                ++outer;
            }
        });
    }
private:
    struct State {
        explicit State(Producer producer) : next(std::move(producer)) {}
        Producer next;
        std::vector<T> cache;
        bool done = false;
        std::exception_ptr error;
        std::mutex mutex;
    };
    std::shared_ptr<State> state_;
};

// Matches Spark MultiTransform.generateCartesianProduct: tail alternatives
// form the outer loop; each head provider is invoked afresh for a new tail.
// This preserves correlated/non-cartesian generators and prunes empty tails
// without evaluating a potentially throwing head.
template<class T> LazySequence<std::vector<T>> generate_cartesian_product(
        std::vector<std::function<LazySequence<T>()>> providers) {
    if (providers.empty()) return LazySequence<std::vector<T>>::singleton({});
    auto head = providers.front();
    providers.erase(providers.begin());
    return generate_cartesian_product<T>(std::move(providers)).template flat_map<std::vector<T>>(
        [head = std::move(head)](const std::vector<T> &tail) {
            return head().template map<std::vector<T>>([tail](const T &element) {
                std::vector<T> result{element};
                result.insert(result.end(), tail.begin(), tail.end());
                return result;
            });
        });
}
} // namespace cspark::catalyst
