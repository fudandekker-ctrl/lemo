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
#include "cspark/catalyst/trees/origin.hpp"

namespace cspark::catalyst {
enum class QueryContextType { SQL, DataFrame };
class QueryContext {
public:
    virtual ~QueryContext() = default;
    virtual QueryContextType context_type() const = 0;
    virtual std::u16string object_type() const = 0;
    virtual std::u16string object_name() const = 0;
    virtual int64_t start_index() const = 0;
    virtual int64_t stop_index() const = 0;
    virtual std::u16string fragment() const = 0;
    virtual std::u16string call_site() const = 0;
    virtual std::u16string summary() const = 0;
};
class SQLQueryContext final : public QueryContext {
public:
    explicit SQLQueryContext(Origin origin) : origin_(prepare_origin(origin)) {}
    QueryContextType context_type() const override { return QueryContextType::SQL; }
    std::u16string object_type() const override { return origin_.object_type.value_or(u""); }
    std::u16string object_name() const override { return origin_.object_name.value_or(u""); }
    int64_t start_index() const override { return origin_.start_index.value_or(-1); }
    int64_t stop_index() const override { return origin_.stop_index.value_or(-1); }
    bool is_valid() const { return origin_.valid_sql_context(); }
    std::u16string fragment() const override { return origin_.sql_fragment(); }
    std::u16string summary() const override { return origin_.sql_summary(); }
    std::u16string call_site() const override;
private:
    const Origin origin_;
};
class DataFrameQueryContext final : public QueryContext {
public:
    DataFrameQueryContext(const std::vector<StackTraceElement> &stack_trace,
        const std::optional<std::pair<std::u16string, std::u16string>> &foreign_error_context);
    QueryContextType context_type() const override { return QueryContextType::DataFrame; }
    std::u16string object_type() const override;
    std::u16string object_name() const override;
    int64_t start_index() const override;
    int64_t stop_index() const override;
    std::u16string fragment() const override { return fragment_; }
    std::u16string call_site() const override { return call_site_; }
    std::u16string summary() const override;
private:
    std::u16string fragment_, call_site_;
};
} // namespace cspark::catalyst
