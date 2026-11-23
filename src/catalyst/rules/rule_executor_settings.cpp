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
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/sql/internal/sql_conf.hpp"
#include "cspark/sql/internal/sql_conf_module.hpp"
namespace cspark::catalyst {
RuleExecutorSettings rule_executor_settings_from_sql_conf(
    std::shared_ptr<cspark::sql::internal::SQLConf> conf,
    std::function<void(PlanChangeLogLevel, const std::string &)> sink) {
    if (!conf) throw std::invalid_argument("RuleExecutor settings require actual SQLConf");
    const auto testing = cspark::sql::internal::SQLConf::testing_mode();
    if (!testing) throw cspark::sql::internal::UnsupportedSQLConfPath("RuleExecutor testing observation host unavailable");
    const auto &fields = cspark::sql::internal::SQLConfModule::get();
    RuleExecutorSettings result;
    result.testing = *testing;
    const auto level = conf->get_conf(*fields.plan_change_log_level);
    if (level == "TRACE") result.plan_change_log.level = PlanChangeLogLevel::Trace;
    else if (level == "DEBUG") result.plan_change_log.level = PlanChangeLogLevel::Debug;
    else if (level == "INFO") result.plan_change_log.level = PlanChangeLogLevel::Info;
    else if (level == "WARN") result.plan_change_log.level = PlanChangeLogLevel::Warn;
    else if (level == "ERROR") result.plan_change_log.level = PlanChangeLogLevel::Error;
    else throw std::logic_error("invalid validated plan change log level");
    const auto filter = [](const std::optional<std::string> &text) -> std::optional<std::set<std::string>> {
        if (!text) return {};
        const auto names = cspark::internal::config::ConfigHelpers::string_to_seq(*text);
        return std::set<std::string>(names.begin(), names.end());
    };
    result.plan_change_log.rules = filter(conf->get_conf(*fields.plan_change_log_rules));
    result.plan_change_log.batches = filter(conf->get_conf(*fields.plan_change_log_batches));
    result.plan_change_log.sink = std::move(sink);
    result.full_validation = conf->get_conf(*fields.plan_change_validation);
    result.lightweight_validation_provider = [conf = std::move(conf)] {
        return conf->get_conf(*cspark::sql::internal::SQLConfModule::get().lightweight_plan_change_validation);
    };
    return result;
}
} // namespace cspark::catalyst
