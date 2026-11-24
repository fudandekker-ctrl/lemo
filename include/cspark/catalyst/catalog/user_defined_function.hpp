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
#include "cspark/catalyst/function_identifier.hpp"
#include "cspark/execution/planning_heap.hpp"
#include <map>
#include <memory>
#include <cstdint>
namespace cspark::catalyst {
class CatalogFunction;
class ExpressionInfo;
enum class RoutineLanguage { SQL };
class UserDefinedFunction {
public:
    virtual ~UserDefinedFunction() = default;
    virtual const FunctionIdentifier &name() const = 0;
    virtual const std::map<std::string,std::string> &properties() const = 0;
    virtual const std::optional<std::string> &owner() const = 0;
    virtual int64_t create_time_ms() const = 0;
    virtual RoutineLanguage language() const = 0;
    virtual std::shared_ptr<const CatalogFunction> to_catalog_function() const = 0;
    virtual execution::PlanningBorrow<const ExpressionInfo> to_expression_info() const = 0;
    std::map<std::string,std::string> get_sql_configs() const {
        std::map<std::string,std::string> result;
        for (const auto &entry:properties()) if (entry.first.compare(0,10,"sqlConfig.")==0)
            result.emplace(entry.first.substr(10),entry.second);
        return result;
    }
};
} // namespace cspark::catalyst
