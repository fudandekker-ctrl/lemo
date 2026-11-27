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
// Spark 4.0.1 DataTypeErrorsBase.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/trees/query_context.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>
namespace lemo::sql::types { class AbstractDataType; }
namespace lemo::unsafe::types { class UTF8String; }
namespace lemo::sql::errors {
// Stateless diagnostic helper, not a SparkPlan role or a SQL value/type engine.
// Opaque source formatter domains remain declarations until a native adapter
// exists; their formatting methods fail explicitly rather than fabricate text.
class DataTypeErrorsBase {
public:
    using ContextPtr = std::shared_ptr<const catalyst::QueryContext>;
    virtual ~DataTypeErrorsBase() = default;
    virtual std::string to_sql_id(const std::string &) const;
    virtual std::string to_sql_id(const std::vector<std::string> &) const;
    virtual std::string to_sql_stmt(const std::string &) const;
    virtual std::string to_sql_conf(const std::string &) const;
    virtual std::string to_sql_type(const std::string &) const;
    virtual std::string to_sql_type(const types::AbstractDataType &) const;
    virtual std::string to_sql_value(const std::optional<std::string> &) const;
    virtual std::string to_sql_value(const unsafe::types::UTF8String &) const;
    virtual std::string to_sql_value(int16_t) const;
    virtual std::string to_sql_value(int32_t) const;
    virtual std::string to_sql_value(int64_t) const;
    virtual std::string to_sql_value(float) const;
    virtual std::string to_sql_value(double) const;
    // Match the existing QueryContext's UTF-16 diagnostic string domain.
    virtual std::u16string get_summary(const ContextPtr &) const;
    virtual std::vector<ContextPtr> get_query_context(const ContextPtr &) const;
    virtual std::string to_ds_option(const std::string &) const;
protected:
    DataTypeErrorsBase() = default;
    virtual std::string quote_by_default(const std::string &) const;
};
} // namespace lemo::sql::errors
