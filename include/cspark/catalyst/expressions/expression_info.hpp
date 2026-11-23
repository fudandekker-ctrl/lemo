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
class ExpressionInfo {
public:
    ExpressionInfo(std::optional<std::string> class_name, std::optional<std::string> db, std::string name,
        std::optional<std::string> usage, std::string arguments, std::string examples, std::string note,
        std::string group, std::string since, std::string deprecated, std::string source);
    ExpressionInfo(std::optional<std::string> class_name, std::string name)
        : ExpressionInfo(std::move(class_name), {}, std::move(name), {}, "", "", "", "", "", "", "") {}
    ExpressionInfo(std::optional<std::string> class_name, std::optional<std::string> db, std::string name)
        : ExpressionInfo(std::move(class_name), std::move(db), std::move(name), {}, "", "", "", "", "", "", "") {}
    ExpressionInfo(std::optional<std::string> class_name, std::optional<std::string> db, std::string name,
        std::optional<std::string> usage, std::string extended)
        : ExpressionInfo(std::move(class_name), std::move(db), std::move(name), std::move(usage), std::move(extended), "", "", "", "", "", "") {}
    const auto &get_class_name() const { return class_name_; }
    const auto &get_db() const { return db_; }
    const auto &get_name() const { return name_; }
    std::string get_usage() const { return replace_function_name(usage_); }
    std::string get_extended() const { return replace_function_name(extended_); }
    const auto &get_arguments() const { return arguments_; }
    const auto &get_original_examples() const { return examples_; }
    std::string get_examples() const { return replace_function_name(examples_); }
    const auto &get_note() const { return note_; }
    const auto &get_group() const { return group_; }
    const auto &get_since() const { return since_; }
    const auto &get_deprecated() const { return deprecated_; }
    const auto &get_source() const { return source_; }
private:
    std::string replace_function_name(const std::optional<std::string> &) const;
    const std::optional<std::string> class_name_, db_, usage_;
    const std::string name_, arguments_, examples_, note_, group_, since_, deprecated_, source_;
    std::string extended_;
};
} // namespace cspark::catalyst
