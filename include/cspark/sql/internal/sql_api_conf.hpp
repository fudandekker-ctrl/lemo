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
// Fixed Spark 4.0.1 SqlApiConf.scala; actual native type remains opaque here.
#pragma once
#include "cspark/sql/internal/legacy_behavior_policy.hpp"
#include "cspark/sql/internal/sql_api_conf_helper.hpp"
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
namespace duckdb { class LogicalType; }
namespace cspark::sql::internal {
class SqlApiConf {
public:
    using Ptr = std::shared_ptr<const SqlApiConf>;
    // Owned reference to the actual engine type, never a parallel Spark type hierarchy.
    using NativeType = std::shared_ptr<const duckdb::LogicalType>;
    virtual ~SqlApiConf() = default;
    static Ptr get();
    inline static constexpr const char *ANSI_ENABLED_KEY = SqlApiConfHelper::ANSI_ENABLED_KEY;
    inline static constexpr const char *LEGACY_TIME_PARSER_POLICY_KEY = SqlApiConfHelper::LEGACY_TIME_PARSER_POLICY_KEY;
    inline static constexpr const char *CASE_SENSITIVE_KEY = SqlApiConfHelper::CASE_SENSITIVE_KEY;
    inline static constexpr const char *SESSION_LOCAL_TIMEZONE_KEY = SqlApiConfHelper::SESSION_LOCAL_TIMEZONE_KEY;
    inline static constexpr const char *LOCAL_RELATION_CACHE_THRESHOLD_KEY = SqlApiConfHelper::LOCAL_RELATION_CACHE_THRESHOLD_KEY;
    inline static constexpr const char *ARROW_EXECUTION_USE_LARGE_VAR_TYPES = SqlApiConfHelper::ARROW_EXECUTION_USE_LARGE_VAR_TYPES;
    virtual bool ansi_enabled() const = 0;
    virtual bool case_sensitive_analysis() const = 0;
    virtual int32_t max_to_string_fields() const = 0;
    virtual bool set_ops_precedence_enforced() const = 0;
    virtual bool exponent_literal_as_decimal_enabled() const = 0;
    virtual bool enforce_reserved_keywords() const = 0;
    virtual bool double_quoted_identifiers() const = 0;
    virtual NativeType timestamp_type() const = 0;
    virtual bool allow_negative_scale_of_decimal_enabled() const = 0;
    virtual bool char_varchar_as_string() const = 0;
    virtual bool preserve_char_varchar_type_info() const = 0;
    virtual bool datetime_java8_api_enabled() const = 0;
    virtual std::string session_local_time_zone() const = 0;
    virtual LegacyBehaviorPolicy legacy_time_parser_policy() const = 0;
    virtual int32_t stack_traces_in_dataframe_context() const = 0;
    virtual bool dataframe_query_context_enabled() const = 0;
    virtual bool legacy_allow_untyped_scala_udfs() const = 0;
};
class DefaultSqlApiConf final : public SqlApiConf {
public:
    static Ptr get();
    bool ansi_enabled() const override;
    bool case_sensitive_analysis() const override;
    int32_t max_to_string_fields() const override;
    bool set_ops_precedence_enforced() const override;
    bool exponent_literal_as_decimal_enabled() const override;
    bool enforce_reserved_keywords() const override;
    bool double_quoted_identifiers() const override;
    NativeType timestamp_type() const override;
    bool allow_negative_scale_of_decimal_enabled() const override;
    bool char_varchar_as_string() const override;
    bool preserve_char_varchar_type_info() const override;
    bool datetime_java8_api_enabled() const override;
    std::string session_local_time_zone() const override;
    LegacyBehaviorPolicy legacy_time_parser_policy() const override;
    int32_t stack_traces_in_dataframe_context() const override;
    bool dataframe_query_context_enabled() const override;
    bool legacy_allow_untyped_scala_udfs() const override;
private:
    DefaultSqlApiConf() = default;
};
} // namespace cspark::sql::internal
