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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"

namespace cspark::catalyst {
struct SetOperationOptions;
class ResolveUnion final : public Rule<LogicalPlan> {
public:
    using BindNamedStruct = std::function<std::shared_ptr<const CreateNamedStruct>(const std::shared_ptr<const CreateNamedStruct> &)>;
    struct Options { bool case_sensitive = false; };
    explicit ResolveUnion(BindNamedStruct binder = {}) : ResolveUnion(Options{}, std::move(binder)) {}
    ResolveUnion(Options options, BindNamedStruct binder = {})
        : Rule("org.apache.spark.sql.catalyst.analysis.ResolveUnion"), options_(options), binder_(std::move(binder)) {}
    Ptr apply(const Ptr &) const override;
private:
    using NamedList = std::vector<std::shared_ptr<const NamedExpression>>;
    bool name_equal(const std::string &, const std::string &) const;
    Expression::Ptr merge_fields(const Expression::Ptr &, const AnnotatedType &, bool allow_missing) const;
    Expression::Ptr add_fields(const Expression::Ptr &, const AnnotatedType &, bool allow_missing) const;
    Expression::Ptr transform_array(const Expression::Ptr &, const AnnotatedType &, bool allow_missing) const;
    std::pair<NamedList, NamedList> compare_and_add_fields(const Ptr &, const Ptr &, bool allow_missing) const;
    Ptr union_two_sides(const Ptr &, const Ptr &, bool allow_missing, SetOperationOptions options) const;
    void check_column_names(const Ptr &, const Ptr &) const;
    const Options options_;
    const BindNamedStruct binder_;
};
} // namespace cspark::catalyst
