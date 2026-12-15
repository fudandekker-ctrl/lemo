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
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/stream_source_aware_spark_plan.hpp"
#include "lemo/execution/datasources/base_relation.hpp"
#include "lemo/catalyst/table_identifier.hpp"
#include <map>

namespace lemo::catalyst {
template<> struct NativeQualification<TableIdentifier> {
    static TableIdentifier prepare(TableIdentifier value) { return TableIdentifier(value.table, value.database, value.catalog); }
    static void validate(const TableIdentifier &value) { (void)TableIdentifier(value.table, value.database, value.catalog); }
};
}
namespace lemo::execution {
class DataSourceScanExec : public LeafExecNode, public StreamSourceAwareSparkPlan {
public:
    using Metadata = std::map<std::string, std::string>;
    inline static constexpr const char *num_output_rows_key = "numOutputRows";
    virtual sql::sources::BaseRelation::Ptr relation() const = 0;
    virtual std::optional<catalyst::TableIdentifier> table_identifier() const = 0;
    virtual std::vector<PlanningRDD::Ptr> input_rdds() const = 0;
    std::string node_name() const override { return fields_.get<1>(); }
    std::string simple_string(int32_t max_fields = 25) const override;
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    struct PreparedScan {
        std::string node_name;
        int32_t max_metadata_value_length;
        cppgc::Member<const QueryExecutionSession> session;
    };
    // Derived prepare supplies the same actual relation/identifier as its source
    // fields. Capture eager vals before allocation; never call a derived virtual
    // getter from a partially constructed C++ base.
    static PreparedScan prepare_scan(PlanningOwnerAccess &, sql::sources::BaseRelation::Ptr,
        const std::optional<catalyst::TableIdentifier> &);
    DataSourceScanExec(PlanningOwnerAccess &access, GCBase &&base, PreparedScan &&scan) noexcept
        : LeafExecNode(access, std::move(base)), fields_(std::make_tuple(std::string{}, std::move(scan.node_name),
            scan.max_metadata_value_length, scan.session)) {}
    virtual const std::string &node_name_prefix() const { return fields_.get<0>(); }
    virtual int32_t max_metadata_value_length() const { return fields_.get<2>(); }
    virtual Metadata metadata() const = 0;
    virtual std::string redact(const std::string &) const;
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(fields_.get<3>());
    }
private:
    const catalyst::PlanningFields<std::string, std::string, int32_t,
        cppgc::Member<const QueryExecutionSession>> fields_;
};
} // namespace lemo::execution
