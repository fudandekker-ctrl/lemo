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
#include "cspark/catalyst/expressions/collation_key.hpp"
#include "cspark/catalyst/analysis/collation_type_casts.hpp"
#include <duckdb.hpp>
namespace cspark {
// Query-local semantic adapter for the permanent CollationTypeCasts traversal.
// The caller owns connection and its binding environment for the entire callback
// lifetime; the callback borrows it and must not escape that query/session.
// Bound comparisons retain owned type facts, not this connection or callback.
// This initial domain binds same-type native comparisons and validates ordinary
// read-query leaves/boolean wrappers. Other semantics fail explicitly.
catalyst::CollationTypeCasts::NativeCoercion make_native_collation_type_coercion(duckdb::Connection &);

execution::PlanningBorrow<const catalyst::CollationKey> bind_native_collation_key(duckdb::Connection &,const execution::PlanningBorrow<const catalyst::CollationKey> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_collation_key(duckdb::Connection &,const catalyst::CollationKey &);
class NativeCollationJoinBackend final : public catalyst::CollationJoinBackend {
public:
    explicit NativeCollationJoinBackend(std::shared_ptr<duckdb::Connection> owner) : owner_(std::move(owner)) {
        if(!owner_)throw std::invalid_argument("missing collation native connection");
    }
    bool is_binary_stable(const catalyst::AnnotatedType &) const override;
    catalyst::Expression::Ptr collation_key(catalyst::Expression::Ptr) const override;
    catalyst::Expression::Ptr create_struct(catalyst::Expression::Children) const override;
    execution::PlanningBorrow<const catalyst::BinaryComparison> bind_equality(const execution::PlanningBorrow<const catalyst::BinaryComparison> &) const override;
private:const std::shared_ptr<duckdb::Connection> owner_;
};
} // namespace cspark
