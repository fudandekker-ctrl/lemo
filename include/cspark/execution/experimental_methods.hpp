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
// Fixed Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <memory>
#include <vector>
namespace cspark::catalyst { class LogicalPlan; template<class> class Rule; }
namespace cspark::execution { class SparkStrategy; }
namespace cspark::sql {
// Source sql.ExperimentalMethods; owned by the SQL execution composition layer,
// not the lower-level sql/internal configuration module.
class ExperimentalMethods {
public:
    using Strategies = std::vector<std::shared_ptr<const execution::SparkStrategy>>;
    using Optimizations = std::vector<std::shared_ptr<const catalyst::Rule<catalyst::LogicalPlan>>>;
    ExperimentalMethods() = default;
    ExperimentalMethods(const ExperimentalMethods &) = delete;
    ExperimentalMethods &operator=(const ExperimentalMethods &) = delete;
    Strategies extra_strategies() const;
    void set_extra_strategies(Strategies);
    Optimizations extra_optimizations() const;
    void set_extra_optimizations(Optimizations);
    std::shared_ptr<ExperimentalMethods> clone() const;
private:
    std::shared_ptr<const Strategies> strategies_ = std::make_shared<const Strategies>();
    std::shared_ptr<const Optimizations> optimizations_ = std::make_shared<const Optimizations>();
};
} // namespace cspark::sql
