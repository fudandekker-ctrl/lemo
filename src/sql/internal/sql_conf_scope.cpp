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
// C++ adaptation of fixed Spark 4.0.1 SQLConf.scala:146-241.
#include "cspark/sql/internal/sql_conf.hpp"
#include "cspark/sql/internal/sql_conf_module.hpp"
#include "cspark/sql/internal/read_only_sql_conf.hpp"
#include <exception>
namespace cspark::sql::internal {
namespace {
struct ScopeRuntime {
    std::mutex mutex;
    std::shared_ptr<const SQLConf::Getter> getter = std::make_shared<const SQLConf::Getter>([] { return SQLConf::get_fallback_conf(); });
    std::shared_ptr<const SQLConfRuntime> host;
};
ScopeRuntime &runtime() { static ScopeRuntime value; return value; }
}
thread_local SQLConf::Ptr SQLConf::existing_conf_;
SQLConf::ExistingScope::ExistingScope(Ptr conf) : previous_(std::move(existing_conf_)) { existing_conf_ = std::move(conf); }
SQLConf::ExistingScope::~ExistingScope() noexcept {
    // Restoring another thread's TLS would silently corrupt both scopes.
    if (thread_ != std::this_thread::get_id()) std::terminate();
    existing_conf_ = std::move(previous_);
}
SQLConf::Ptr SQLConf::get_fallback_conf() { (void)SQLConfModule::get(); thread_local auto conf = std::make_shared<SQLConf>(); return conf; }
void SQLConf::set_sql_conf_getter(Getter getter) {
    if (!getter) throw std::invalid_argument("SQLConf getter must not be empty");
    auto published = std::make_shared<const Getter>(std::move(getter));
    {
        std::lock_guard<std::mutex> lock(runtime().mutex);
        runtime().getter.swap(published);
    } // Release captured host objects outside the publication lock.
}
void SQLConf::set_runtime(std::shared_ptr<const SQLConfRuntime> host) {
    if (!host) throw std::invalid_argument("SQLConf runtime must not be null");
    {
        std::lock_guard<std::mutex> lock(runtime().mutex);
        runtime().host.swap(host);
    }
}
std::optional<bool> SQLConf::testing_mode() {
    std::shared_ptr<const SQLConfRuntime> host;
    { std::lock_guard<std::mutex> lock(runtime().mutex); host = runtime().host; }
    if (!host) return {};
    return host->is_testing(); // Call the host outside the publication lock.
}
SQLConf::Ptr SQLConf::get() {
    (void)SQLConfModule::get();
    if (auto *task = cspark::TaskContext::get()) {
        if (existing_conf_) return existing_conf_;
        auto owned = task->weak_from_this().lock();
        if (!owned) throw UnsupportedSQLConfPath("active TaskContext requires shared ownership");
        return std::make_shared<ReadOnlySQLConf>(std::move(owned));
    }
    std::shared_ptr<const SQLConfRuntime> host;
    {
        std::lock_guard<std::mutex> lock(runtime().mutex);
        host = runtime().host;
    }
    if (!host) throw UnsupportedSQLConfPath("scheduler event-thread observation host unavailable");
    const bool scheduler_thread = host->is_scheduler_event_loop_thread();
    if (existing_conf_) return existing_conf_;
    if (scheduler_thread && host->is_testing())
        throw UnsupportedSQLConfPath("cannot get SQLConf in scheduler event-loop thread without existing scope");
    std::shared_ptr<const Getter> getter;
    {
        std::lock_guard<std::mutex> lock(runtime().mutex);
        getter = runtime().getter;
    }
    return (*getter)(); // Execute the actual session getter outside the publication lock.
}
} // namespace cspark::sql::internal
