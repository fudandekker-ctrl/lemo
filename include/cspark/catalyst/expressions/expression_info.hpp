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
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
namespace cspark::catalyst {
class ExpressionInfoError : public std::invalid_argument {
public:
    ExpressionInfoError(std::string condition, std::map<std::string, std::string> parameters)
        : std::invalid_argument(condition), condition(std::move(condition)), parameters(std::move(parameters)) {}
    const std::string condition;
    const std::map<std::string, std::string> parameters;
};
// Documentation metadata only: no signature, binding proof or computation.
class ExpressionInfo : public execution::PlanningHeapObject {
    using Fields = PlanningFields<std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::string, std::string, std::string, std::string, std::string, std::string, std::string, std::string, std::string>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<ExpressionInfo>;
    static GCArgs prepare(PlanningOwnerAccess &, std::optional<std::string>, std::optional<std::string>, std::string,
        std::optional<std::string>, std::string, std::string, std::string, std::string, std::string, std::string, std::string);
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> cls, std::string name) {
        return prepare(access, std::move(cls), {}, std::move(name), {}, "", "", "", "", "", "", "");
    }
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> cls, std::optional<std::string> db, std::string name) {
        return prepare(access, std::move(cls), std::move(db), std::move(name), {}, "", "", "", "", "", "", "");
    }
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> cls, std::optional<std::string> db,
            std::string name, std::optional<std::string> usage, std::string extended) {
        return prepare(access, std::move(cls), std::move(db), std::move(name), std::move(usage), std::move(extended), "", "", "", "", "", "");
    }
public:
    ExpressionInfo(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    const auto &get_class_name() const { return fields_.get<0>(); }
    const auto &get_db() const { return fields_.get<1>(); }
    const auto &get_name() const { return fields_.get<3>(); }
    std::string get_usage() const { return replace_function_name(fields_.get<2>()); }
    std::string get_extended() const { return replace_function_name(fields_.get<11>()); }
    const auto &get_arguments() const { return fields_.get<4>(); }
    const auto &get_original_examples() const { return fields_.get<5>(); }
    std::string get_examples() const { return replace_function_name(fields_.get<5>()); }
    const auto &get_note() const { return fields_.get<6>(); }
    const auto &get_group() const { return fields_.get<7>(); }
    const auto &get_since() const { return fields_.get<8>(); }
    const auto &get_deprecated() const { return fields_.get<9>(); }
    const auto &get_source() const { return fields_.get<10>(); }
private:
    std::string replace_function_name(const std::optional<std::string> &) const;
    const Fields fields_;
};
} // namespace cspark::catalyst
