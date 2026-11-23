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
#include "cspark/catalyst/plans/logical/as_of_join.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeAsOfJoinBackend final : public catalyst::AsOfJoinBackend {
public:
    explicit NativeAsOfJoinBackend(std::shared_ptr<duckdb::Connection> owner) : owner_(std::move(owner)) {
        if(!owner_)throw std::invalid_argument("missing AsOfJoin native connection");
    }
    catalyst::Expression::Ptr add(catalyst::Expression::Ptr,catalyst::Expression::Ptr) const override;
    catalyst::Expression::Ptr subtract(catalyst::Expression::Ptr,catalyst::Expression::Ptr) const override;
    catalyst::Expression::Ptr default_value(const catalyst::Expression::Ptr &) const override;
    catalyst::Expression::Ptr create_struct(const catalyst::LogicalPlan::Attributes &) const override;
    std::shared_ptr<const catalyst::AggregateFunction> min_by(catalyst::Expression::Ptr,catalyst::Expression::Ptr) const override;
    // Bind comparisons, then fold the source tolerance assertion with DuckDB.
    // No engine connection/evaluator is retained by the returned plan.
    std::shared_ptr<const catalyst::AsOfJoin> bind(const std::shared_ptr<const catalyst::AsOfJoin> &) const;
private:const std::shared_ptr<duckdb::Connection> owner_;
};
} // namespace cspark
