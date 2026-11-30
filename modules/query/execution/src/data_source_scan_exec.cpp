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

// Spark 4.0.1 DataSourceScanExec.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/data_source_scan_exec.hpp"
#include <stdexcept>
namespace lemo::execution {
DataSourceScanExec::PreparedScan DataSourceScanExec::prepare_scan(PlanningOwnerAccess &access,
        sql::sources::BaseRelation::Ptr relation, const std::optional<catalyst::TableIdentifier> &identifier) {
    if (!relation) throw std::invalid_argument("DataSourceScanExec requires its actual relation");
    auto session = QueryExecutionSession::active_session();
    auto name = "Scan " + relation->to_string() + " " + (identifier ? identifier->unquoted_string() : "");
    auto conf = session ? session->sql_conf() : sql::internal::SQLConf::get();
    if (!conf) throw std::logic_error("DataSourceScanExec requires the actual SQLConf");
    return {std::move(name), conf->max_metadata_string_length(), access.member(session)};
}
std::string DataSourceScanExec::simple_string(int32_t) const {
    throw std::logic_error("DataSourceScanExec.simpleString is definition-only");
}
std::string DataSourceScanExec::verbose_string_with_operator_id(int32_t) const {
    throw std::logic_error("DataSourceScanExec.verboseStringWithOperatorId is definition-only");
}
std::string DataSourceScanExec::redact(const std::string &) const {
    throw std::logic_error("DataSourceScanExec.redact is definition-only");
}
} // namespace lemo::execution
