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
#include <map>
#include <stdexcept>
#include <string>
namespace cspark::catalyst {
// QueryExecutionErrors.ruleIdNotFoundForRuleError. Preserve the existing
// C++ invalid_argument category while retaining the upstream error identity.
class RuleIdNotFoundError final : public std::invalid_argument {
public:
    explicit RuleIdNotFoundError(const std::string &name)
        : std::invalid_argument("Catalyst RuleId not registered: " + name), parameters_{{"ruleName", name}} {}
    const std::string &error_class() const { return error_class_; }
    const std::map<std::string, std::string> &parameters() const { return parameters_; }
private:
    const std::string error_class_ = "RULE_ID_NOT_FOUND";
    const std::map<std::string, std::string> parameters_;
};
} // namespace cspark::catalyst
