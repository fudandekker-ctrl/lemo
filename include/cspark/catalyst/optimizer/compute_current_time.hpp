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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class CurrentTimeSnapshot {
public:
    virtual ~CurrentTimeSnapshot() = default;
    virtual duckdb::Value timestamp() const = 0;
    virtual duckdb::Value timezone() const = 0;
    virtual duckdb::Value date(const std::string &) const = 0;
    virtual duckdb::Value local_timestamp(const std::string &) const = 0;
};
class CurrentTimeProvider {
public:
    virtual ~CurrentTimeProvider() = default;
    virtual std::shared_ptr<const CurrentTimeSnapshot> capture() const = 0;
};
class ComputeCurrentTime final : public Rule<LogicalPlan> {
public:
    explicit ComputeCurrentTime(std::shared_ptr<const CurrentTimeProvider> provider)
        : Rule("org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime"),provider_(std::move(provider)) {
        if (!provider_) throw std::invalid_argument("current time requires native provider");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const CurrentTimeProvider> provider_;
};
} // namespace cspark::catalyst
