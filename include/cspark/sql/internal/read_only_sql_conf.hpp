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
#pragma once
#include "cspark/sql/internal/sql_conf.hpp"
#include "cspark/rdd/task_context.hpp"
namespace cspark::sql::internal {
class TaskContextConfigProvider : public config::ConfigProvider {
public:
    explicit TaskContextConfigProvider(std::shared_ptr<cspark::TaskContext>);
    std::optional<std::string> get(const std::string &key) const override;
private:
    const std::shared_ptr<cspark::TaskContext> context_;
};
class ReadOnlySQLConf : public SQLConf {
public:
    explicit ReadOnlySQLConf(std::shared_ptr<cspark::TaskContext>);
    using SQLConf::unset_conf;
    void unset_conf(const std::string &) override;
    void clear() override;
    Ptr clone() const override;
    Ptr copy(const Overrides &) const override;
protected:
    void with_settings_lock(const std::function<void()> &) const override;
    void set_conf_with_check(const std::string &, const std::string &) override;
    std::optional<std::string> raw_get(const std::string &) const override;
    Entries raw_snapshot() const override;
    const config::ConfigReader &config_reader() const override;
private:
    const std::shared_ptr<cspark::LocalProperties> properties_;
    const config::ConfigReader task_reader_;
};
} // namespace cspark::sql::internal
