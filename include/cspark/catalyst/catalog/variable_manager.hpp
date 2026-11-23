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
#include "cspark/catalyst/catalog/identifier.hpp"
#include <mutex>
#include <optional>
#include <unordered_map>
namespace cspark::catalyst {
class Literal;
class ResolvedIdentifier;
// VariableManager.scala: values remain DuckDB-owned Literal expressions.
struct VariableDefinition {
    std::shared_ptr<const Identifier> identifier;
    std::string default_value_sql;
    std::shared_ptr<const Literal> current_value;
};
// Names are case-sensitive. Callers perform query-configured name normalization.
class VariableManager {
public:
    virtual ~VariableManager() = default;
    virtual void create(const std::vector<std::string> &, VariableDefinition, bool override_if_exists) = 0;
    virtual void set(const std::vector<std::string> &, VariableDefinition) = 0;
    virtual std::optional<VariableDefinition> get(const std::vector<std::string> &) const = 0;
    virtual bool remove(const std::vector<std::string> &) = 0;
    virtual std::shared_ptr<const ResolvedIdentifier> qualify(const std::string &) const = 0;
    virtual void clear() = 0;
    virtual bool is_empty() const = 0;
};
class TempVariableManager : public VariableManager {
public:
    void create(const std::vector<std::string> &, VariableDefinition, bool override_if_exists) override;
    void set(const std::vector<std::string> &, VariableDefinition) override;
    std::optional<VariableDefinition> get(const std::vector<std::string> &) const override;
    bool remove(const std::vector<std::string> &) override;
    std::shared_ptr<const ResolvedIdentifier> qualify(const std::string &) const override;
    void clear() override;
    bool is_empty() const override;
private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, VariableDefinition> variables_;
};
} // namespace cspark::catalyst
