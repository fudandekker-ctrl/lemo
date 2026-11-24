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
#include <optional>
#include <string>
#include <vector>
#include <memory>
#include <utility>
#include <cstdint>

namespace cspark::catalyst {
class QueryContext;
// Supplied by the language/frontend boundary; no dependency on JVM stack types.
struct StackTraceElement {
    std::u16string method_name;
    std::u16string description;
};
// Spark SQL offsets address UTF-16 code units. PG byte/character positions
// must be mapped explicitly by the frontend adapter, never silently re-used.
struct Origin {
    std::optional<int64_t> line, start_position, start_index, stop_index;
    std::shared_ptr<const std::u16string> sql_text;
    std::optional<std::u16string> object_type, object_name;
    std::shared_ptr<const std::vector<StackTraceElement>> stack_trace;
    std::optional<std::pair<std::u16string, std::u16string>> foreign_error_context;
    std::shared_ptr<const QueryContext> context() const;
    std::vector<std::shared_ptr<const QueryContext>> get_query_context() const;
    bool valid_sql_context() const;
    std::u16string sql_fragment() const;
    std::u16string sql_summary() const;
};
// Preserve content while detaching caller-supplied shared control blocks.
// A custom deleter on either incoming attachment may otherwise retain a graph.
inline Origin prepare_origin(const Origin &source) {
    Origin result = source;
    if (source.sql_text) result.sql_text = std::make_shared<const std::u16string>(*source.sql_text);
    if (source.stack_trace) result.stack_trace = std::make_shared<const std::vector<StackTraceElement>>(*source.stack_trace);
    return result;
}
class CurrentOrigin {
public:
    static const Origin &get();
    static void set(Origin);
    static void reset();
    static void set_position(int64_t line, int64_t start);
    class Scope {
    public:
        explicit Scope(Origin next) : previous_(CurrentOrigin::get()) { CurrentOrigin::set(std::move(next)); }
        ~Scope() { CurrentOrigin::set(std::move(previous_)); }
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        Origin previous_;
    };
    template<class F> static decltype(auto) with_origin(Origin origin, F &&action) {
        Scope scope(std::move(origin));
        return std::forward<F>(action)();
    }
};
} // namespace cspark::catalyst
