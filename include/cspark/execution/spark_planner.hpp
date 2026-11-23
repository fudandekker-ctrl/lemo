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
#include "cspark/execution/spark_strategies.hpp"
namespace cspark::execution {
// Source collector and pruning hooks, with the source SparkStrategies plan
// path. Remains abstract until session/config and default strategies migrate.
// No alternate strategy order or old DuckDB global-planner fallback is supplied.
class SparkPlanner : public SparkStrategies {
protected:
    Placeholders collect_placeholders(const PhysicalPtr &) const override;
    Plans prune_plans(Plans plans) const override { return plans; }
};
} // namespace cspark::execution
