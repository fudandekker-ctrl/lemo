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
// C++ adaptation of fixed Spark 4.0.1 ReadOnlySQLConf.scala (31-68).
#include "cspark/sql/internal/read_only_sql_conf.hpp"
namespace cspark::sql::internal {
namespace {
std::shared_ptr<cspark::TaskContext> require_context(std::shared_ptr<cspark::TaskContext> context) {
    if (!context) throw std::invalid_argument("ReadOnlySQLConf requires TaskContext");
    return context;
}
std::shared_ptr<cspark::LocalProperties> properties(const std::shared_ptr<cspark::TaskContext> &context) {
    auto result = require_context(context)->get_local_properties();
    if (!result) throw UnsupportedSQLConfPath("null TaskContext local properties");
    return result;
}
[[noreturn]] void cannot_mutate() { throw UnsupportedSQLConfPath("cannot mutate read-only SQLConf"); }
[[noreturn]] void cannot_copy() { throw UnsupportedSQLConfPath("cannot clone or copy read-only SQLConf"); }
}
TaskContextConfigProvider::TaskContextConfigProvider(std::shared_ptr<cspark::TaskContext> context)
    : context_(require_context(std::move(context))) {}
std::optional<std::string> TaskContextConfigProvider::get(const std::string &key) const { return context_->get_local_property(key); }
ReadOnlySQLConf::ReadOnlySQLConf(std::shared_ptr<cspark::TaskContext> context)
    : properties_(properties(context)), task_reader_(std::make_shared<TaskContextConfigProvider>(std::move(context))) {}
void ReadOnlySQLConf::with_settings_lock(const std::function<void()> &action) const { properties_->with_lock(action); }
void ReadOnlySQLConf::set_conf_with_check(const std::string &, const std::string &) { cannot_mutate(); }
void ReadOnlySQLConf::unset_conf(const std::string &) { cannot_mutate(); }
void ReadOnlySQLConf::clear() { cannot_mutate(); }
SQLConf::Ptr ReadOnlySQLConf::clone() const { cannot_copy(); }
SQLConf::Ptr ReadOnlySQLConf::copy(const Overrides &) const { cannot_copy(); }
std::optional<std::string> ReadOnlySQLConf::raw_get(const std::string &key) const { return properties_->get_property(key); }
SQLConf::Entries ReadOnlySQLConf::raw_snapshot() const { return properties_->snapshot(); }
const config::ConfigReader &ReadOnlySQLConf::config_reader() const { return task_reader_; }
} // namespace cspark::sql::internal
