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
// Fixed Spark 4.0.1 SqlApiConfHelper.scala: independent getter holder avoids init cycles.
#pragma once
#include <functional>
#include <memory>
#include <string>
namespace cspark::sql::internal {
class SqlApiConf;
class SqlApiConfHelper {
public:
    using Getter = std::function<std::shared_ptr<const SqlApiConf>()>;
    static std::shared_ptr<const Getter> get_conf_getter();
    static void set_conf_getter(Getter);
    inline static constexpr const char *ANSI_ENABLED_KEY = "spark.sql.ansi.enabled";
    inline static constexpr const char *LEGACY_TIME_PARSER_POLICY_KEY = "spark.sql.legacy.timeParserPolicy";
    inline static constexpr const char *CASE_SENSITIVE_KEY = "spark.sql.caseSensitive";
    inline static constexpr const char *SESSION_LOCAL_TIMEZONE_KEY = "spark.sql.session.timeZone";
    inline static constexpr const char *LOCAL_RELATION_CACHE_THRESHOLD_KEY = "spark.sql.session.localRelationCacheThreshold";
    inline static constexpr const char *ARROW_EXECUTION_USE_LARGE_VAR_TYPES = "spark.sql.execution.arrow.useLargeVarTypes";
};
} // namespace cspark::sql::internal
