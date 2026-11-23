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
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"

namespace cspark::catalyst {
struct CollapseProjectOptions {
    bool always_inline = false;
    ConstantFolding::Evaluator constant_evaluator;
    CaseKeyWhen::EqualityFactory equality;
    SimplifyConditionals::EqualityFactory null_safe_equality;
    SimplifyExtractValueOps::MapKeyProof map_keys;
};
class CollapseProject final : public Rule<LogicalPlan>, public AliasHelper {
public:
    using NamedList = std::vector<std::shared_ptr<const NamedExpression>>;
    using ProducerMap = AttributeMap<Expression::Ptr>;
    using ProducerAliases = AttributeMap<std::shared_ptr<const Alias>>;
    explicit CollapseProject(CollapseProjectOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.CollapseProject"), options_(std::move(options)) {}
    Ptr apply(const Ptr &) const override;
    Ptr apply(const Ptr &, bool always_inline) const;
    bool can_collapse_expressions(const Expression::Children &, const NamedList &, bool always_inline) const;
    bool can_collapse_expressions(const Expression::Children &, const ProducerMap &, bool always_inline = false) const;
    bool can_collapse_expressions(const Expression::Children &, const ProducerAliases &, bool always_inline = false) const;
    static bool is_cheap(const Expression::Ptr &);
    static NamedList build_cleaned_project_list(const NamedList &, const NamedList &);
private:
    Expression::Ptr simplify_extract_values(const Expression::Ptr &) const;
    bool find_noncheap_accesses(const Expression::Ptr &, const AttributePtr &, const Expression::Ptr &, bool &) const;
    static bool is_renaming(const NamedList &, const NamedList &);
    const CollapseProjectOptions options_;
};
} // namespace cspark::catalyst
