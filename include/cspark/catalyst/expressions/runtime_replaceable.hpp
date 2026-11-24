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
#include "cspark/catalyst/expressions/expression.hpp"

namespace cspark::catalyst {
// Planning properties only. Local evaluation/code generation remains native.
class RuntimeReplaceable : public Expression {
public:
    virtual Ptr replacement() const = 0;
    bool nullable() const override { return replacement()->nullable(); }
    duckdb::LogicalType data_type() const override { return replacement()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return replacement()->type_annotations(); }
protected:
    RuntimeReplaceable(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Expression(access, std::move(origin)) {}
    Ptr compute_canonicalized() const override { return replacement()->canonicalized(); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::RUNTIME_REPLACEABLE}; }
};
class InheritAnalysisRules : public UnaryLike<RuntimeReplaceable> {
public:
    Ptr replacement() const final { return child(); }
    virtual Children parameters() const = 0;
    virtual std::string make_sql_string(const std::vector<std::string> &parameters_sql) const {
        std::string result = pretty_name() + "(";
        for (size_t i = 0; i < parameters_sql.size(); ++i) {
            if (i) result += ", ";
            result += parameters_sql[i];
        }
        return result + ')';
    }
    std::string sql() const final {
        std::vector<std::string> parameters_sql;
        for (const auto &parameter : parameters()) parameters_sql.push_back(parameter->sql());
        return make_sql_string(parameters_sql);
    }
    std::string arg_string(size_t fields) const override {
        std::string result;
        const auto arguments = parameters();
        for (size_t i = 0; i < arguments.size(); ++i) {
            if (i) result += ", ";
            result += arguments[i]->simple_string(fields);
        }
        return result;
    }
protected:
    InheritAnalysisRules(PlanningOwnerAccess &access, PreparedOrigin &&origin,
            PreparedChildren &&children) noexcept
        : UnaryLike<RuntimeReplaceable>(access, std::move(origin), std::move(children)) {}
};
} // namespace cspark::catalyst
