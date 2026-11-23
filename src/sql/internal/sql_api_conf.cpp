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
// Fixed Spark 4.0.1 SqlApiConf/Helper: separate holder, then explicit core bootstrap.
#include "cspark/sql/internal/sql_api_conf.hpp"
#include "cspark/sql/internal/sql_conf.hpp"
#include "cspark/sql/internal/sql_conf_module.hpp"
namespace cspark::sql::internal {
namespace {
struct GetterHolder {
    std::mutex mutex;
    std::shared_ptr<const SqlApiConfHelper::Getter> getter = std::make_shared<const SqlApiConfHelper::Getter>([] { return DefaultSqlApiConf::get(); });
};
GetterHolder &holder() { static GetterHolder value; return value; }
}
std::shared_ptr<const SqlApiConfHelper::Getter> SqlApiConfHelper::get_conf_getter() {
    std::lock_guard<std::mutex> lock(holder().mutex);
    return holder().getter;
}
void SqlApiConfHelper::set_conf_getter(Getter getter) {
    if (!getter) throw std::invalid_argument("SqlApiConf getter must not be empty");
    auto published = std::make_shared<const Getter>(std::move(getter));
    {
        std::lock_guard<std::mutex> lock(holder().mutex);
        holder().getter.swap(published);
    } // Callback captures are destroyed outside the publication lock.
}
SqlApiConf::Ptr SqlApiConf::get() {
    // This batch binary always links the core. Do not manufacture a class-loader
    // miss or silently fall back when the known SQLConf module failed to load.
    (void)SQLConfModule::get(); // Ensures once; does not reinstall the bridge on later calls.
    const auto getter = SqlApiConfHelper::get_conf_getter();
    return (*getter)();
}
SqlApiConf::Ptr DefaultSqlApiConf::get() {
    static const auto value = Ptr(new DefaultSqlApiConf());
    return value;
}
bool DefaultSqlApiConf::ansi_enabled() const { return false; }
bool DefaultSqlApiConf::case_sensitive_analysis() const { return false; }
int32_t DefaultSqlApiConf::max_to_string_fields() const { return 50; }
bool DefaultSqlApiConf::set_ops_precedence_enforced() const { return false; }
bool DefaultSqlApiConf::exponent_literal_as_decimal_enabled() const { return false; }
bool DefaultSqlApiConf::enforce_reserved_keywords() const { return false; }
bool DefaultSqlApiConf::double_quoted_identifiers() const { return false; }
SqlApiConf::NativeType DefaultSqlApiConf::timestamp_type() const { throw UnsupportedSQLConfPath("native SQL API default TIMESTAMP_LTZ type is not connected"); }
bool DefaultSqlApiConf::allow_negative_scale_of_decimal_enabled() const { return false; }
bool DefaultSqlApiConf::char_varchar_as_string() const { return false; }
bool DefaultSqlApiConf::preserve_char_varchar_type_info() const { return false; }
bool DefaultSqlApiConf::datetime_java8_api_enabled() const { return false; }
std::string DefaultSqlApiConf::session_local_time_zone() const { throw UnsupportedSQLConfPath("native SQL API default time zone is not connected"); }
LegacyBehaviorPolicy DefaultSqlApiConf::legacy_time_parser_policy() const { return LegacyBehaviorPolicy::CORRECTED; }
int32_t DefaultSqlApiConf::stack_traces_in_dataframe_context() const { return 1; }
bool DefaultSqlApiConf::dataframe_query_context_enabled() const { return true; }
bool DefaultSqlApiConf::legacy_allow_untyped_scala_udfs() const { return false; }
} // namespace cspark::sql::internal
