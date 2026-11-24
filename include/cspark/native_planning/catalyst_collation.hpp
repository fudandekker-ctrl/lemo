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
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/expressions/collation_key.hpp"
#include "cspark/catalyst/analysis/collation_type_casts.hpp"
#include <duckdb.hpp>
namespace cspark {
// Query-local typed semantic adapter. Its closed captures retain only the
// controlled native Connection lease; no caller-owned callback/control block
// or raw Connection reference is stored. Returned nodes retain owned facts.
// The initial read-query domain and explicit unsupported paths are unchanged.
catalyst::CollationTypeCasts::NativeCoercion make_native_collation_type_coercion(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection);

execution::PlanningBorrow<const catalyst::CollationKey> bind_native_collation_key(duckdb::Connection &,const execution::PlanningBorrow<const catalyst::CollationKey> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_collation_key(duckdb::Connection &,const catalyst::CollationKey &);
class NativeCollationJoinBackend final : public catalyst::CollationJoinBackend {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&value) noexcept : fields(std::move(value)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<NativeCollationJoinBackend>;
    static Prepared prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection owner) {
        if (!owner) throw std::invalid_argument("missing collation native connection");
        return {GCArgs(Fields(std::make_tuple(catalyst::qualify_native(std::move(owner)))))};
    }
public:
    NativeCollationJoinBackend(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : catalyst::CollationJoinBackend(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::CollationJoinBackend::Trace(visitor); fields_.Trace(visitor); }
    bool is_binary_stable(const catalyst::AnnotatedType &) const override;
    catalyst::Expression::Ptr collation_key(catalyst::Expression::Ptr) const override;
    catalyst::Expression::Ptr create_struct(catalyst::Expression::Children) const override;
    execution::PlanningBorrow<const catalyst::BinaryComparison> bind_equality(const execution::PlanningBorrow<const catalyst::BinaryComparison> &) const override;
private:
    const Fields fields_;
    std::shared_ptr<duckdb::Connection> owner() const { return fields_.get<0>().get().get(); }
};
} // namespace cspark
