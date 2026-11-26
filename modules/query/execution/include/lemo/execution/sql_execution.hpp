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
// C++ adaptation of Spark 4.0.1 SQLExecution.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/planning_heap.hpp"
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

namespace lemo::execution {
class QueryExecution;
class QueryExecutionSession;
// ExecutorService's submission role. The host supplies its existing executor;
// SQLExecution does not create a thread pool or schedule distributed work.
class SQLExecutionExecutor {
public:
    virtual ~SQLExecutionExecutor() = default;
    virtual void execute(std::function<void()>) = 0;
};
class SQLExecution final {
public:
    using QueryPtr = PlanningBorrow<const QueryExecution>;
    using SessionPtr = PlanningBorrow<const QueryExecutionSession>;
    inline static constexpr const char *EXECUTION_ID_KEY = "spark.sql.execution.id";
    inline static constexpr const char *EXECUTION_ROOT_ID_KEY = "spark.sql.execution.root.id";
    // Source executionIdToQueryExecution. The C++ map is a managed host service:
    // lookup is owner-local, and native global storage never retains a graph.
    static QueryPtr get_query_execution(int64_t);
    static void check_sql_execution_id(SessionPtr);
    template<class F, class R = std::invoke_result_t<F &&>>
    static R with_new_execution_id(QueryPtr query, std::optional<std::string> name, F &&body) {
        return invoke_result<R>([&](const auto &action) { run_new(query, std::move(name), action, {}); },
            std::forward<F>(body));
    }
    template<class F, class R = std::invoke_result_t<F &&>>
    static R with_new_execution_id(QueryPtr query, F &&body) {
        return with_new_execution_id(query, {}, std::forward<F>(body));
    }
    [[noreturn]] static void with_new_execution_id_on_error(QueryPtr, std::optional<std::string>, std::exception_ptr);
    template<class F, class R = std::invoke_result_t<F &&>>
    static R with_execution_id(SessionPtr session, std::string id, F &&body) {
        return invoke_result<R>([&](const auto &action) { run_existing(session, id, action); }, std::forward<F>(body));
    }
    template<class F, class R = std::invoke_result_t<F &&>>
    static R with_sql_conf_propagated(SessionPtr session, F &&body) {
        return invoke_result<R>([&](const auto &action) { run_conf(session, action); }, std::forward<F>(body));
    }
    // This explicit native attachment owns its exported Session Root until the
    // submitted action completes. It is never a managed field/qualified value.
    class CapturedThreadContext final {
        struct Impl;
        explicit CapturedThreadContext(std::shared_ptr<Impl>);
        friend class SQLExecution;
    public:
        void run(const std::function<void()> &) const;
    private:
        std::shared_ptr<Impl> impl_;
    };
    static CapturedThreadContext capture_thread_local(SessionPtr);
    template<class F, class R = std::invoke_result_t<F &&>>
    static std::future<R> with_thread_local_captured(SessionPtr session, SQLExecutionExecutor &executor, F &&body) {
        static_assert(PlanningOwnerResultTraits<R>::value && !std::is_pointer_v<R> && !std::is_reference_v<R>,
            "captured SQL execution may return only reviewed native values, never planning views");
        auto captured = capture_thread_local(session);
        auto request = std::make_unique<std::decay_t<F>>(std::forward<F>(body));
        auto task = std::make_shared<std::packaged_task<R()>>(
            [captured = std::move(captured), request = std::move(request)]() mutable -> R {
                // packaged_task/future do not retain query roots after completion.
                auto owned = std::move(request);
                auto scope = std::move(captured);
                return invoke_result<R>([&](const auto &action) { scope.run(action); }, [&]() -> R { return (*owned)(); });
            });
        auto future = task->get_future();
        executor.execute([task] { (*task)(); });
        return future;
    }
private:
    template<class R, class Run, class F> static R invoke_result(Run &&run, F &&body) {
        if constexpr (std::is_void_v<R>) {
            run([&] { std::forward<F>(body)(); });
        } else if constexpr (std::is_reference_v<R>) {
            std::remove_reference_t<R> *result = nullptr;
            run([&] { auto &&value = std::forward<F>(body)(); result = std::addressof(value); });
            return static_cast<R>(*result);
        } else {
            std::optional<R> result;
            run([&] { result.emplace(std::forward<F>(body)()); });
            return std::move(*result);
        }
    }
    static void run_new(QueryPtr, std::optional<std::string>, const std::function<void()> &, std::exception_ptr);
    static void run_existing(SessionPtr, const std::string &, const std::function<void()> &);
    static void run_conf(SessionPtr, const std::function<void()> &);
};
} // namespace lemo::execution
