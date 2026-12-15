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
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "lemo/catalyst/expressions/alias_helper.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"

namespace lemo::catalyst {
struct CollapseProjectOptions {
    bool always_inline = false;
    ConstantFolding::Evaluator constant_evaluator;
    SimplifyExtractValueOps::EqualityFactory equality;
    SimplifyConditionals::EqualityFactory null_safe_equality;
    SimplifyExtractValueOps::MapKeyProof map_keys;
};
class CollapseProjectOptionsStored {
    using Values = std::tuple<bool, typename FieldCodec<ConstantFolding::Evaluator>::Stored,
        typename FieldCodec<SimplifyExtractValueOps::EqualityFactory>::Stored,
        typename FieldCodec<SimplifyConditionals::EqualityFactory>::Stored,
        typename FieldCodec<SimplifyExtractValueOps::MapKeyProof>::Stored>;
    using Fields = PlanningFields<bool, typename FieldCodec<ConstantFolding::Evaluator>::Stored,
        typename FieldCodec<SimplifyExtractValueOps::EqualityFactory>::Stored,
        typename FieldCodec<SimplifyConditionals::EqualityFactory>::Stored,
        typename FieldCodec<SimplifyExtractValueOps::MapKeyProof>::Stored>;
    friend struct FieldCodec<CollapseProjectOptions>;
    friend struct FieldRead<CollapseProjectOptionsStored>;
    explicit CollapseProjectOptionsStored(Values &&values) noexcept : fields_(std::move(values)) {}
public:
    CollapseProjectOptionsStored(CollapseProjectOptionsStored &&) noexcept = default;
    CollapseProjectOptionsStored(const CollapseProjectOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<CollapseProjectOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const CollapseProjectOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const CollapseProjectOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<CollapseProjectOptions> {
    using Stored = CollapseProjectOptionsStored;
    static Stored store(PlanningOwnerAccess &access, CollapseProjectOptions value) {
        return Stored({value.always_inline, FieldCodec<ConstantFolding::Evaluator>::store(access, value.constant_evaluator),
            FieldCodec<SimplifyExtractValueOps::EqualityFactory>::store(access, value.equality),
            FieldCodec<SimplifyConditionals::EqualityFactory>::store(access, value.null_safe_equality),
            FieldCodec<SimplifyExtractValueOps::MapKeyProof>::store(access, value.map_keys)});
    }
};
template<> struct FieldRead<CollapseProjectOptionsStored> {
    using Local = CollapseProjectOptions;
    static SimplifyExtractValueOps::EqualityFactory extract_value_equality(PlanningOwnerAccess &access, const CollapseProjectOptionsStored &value) {
        return FieldRead<typename FieldCodec<SimplifyExtractValueOps::EqualityFactory>::Stored>::read(access, value.fields_.get<2>());
    }
    static SimplifyExtractValueOps::MapKeyProof map_key_proof(PlanningOwnerAccess &access, const CollapseProjectOptionsStored &value) {
        return FieldRead<typename FieldCodec<SimplifyExtractValueOps::MapKeyProof>::Stored>::read(access, value.fields_.get<4>());
    }
    static SimplifyConditionals::EqualityFactory null_safe_equality(PlanningOwnerAccess &access, const CollapseProjectOptionsStored &value) {
        return FieldRead<typename FieldCodec<SimplifyConditionals::EqualityFactory>::Stored>::read(access, value.fields_.get<3>());
    }
    static Local read(PlanningOwnerAccess &access, const CollapseProjectOptionsStored &value) {
        value.pin_into(access);
        return {value.fields_.get<0>(),
            FieldRead<typename FieldCodec<ConstantFolding::Evaluator>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<SimplifyExtractValueOps::EqualityFactory>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<SimplifyConditionals::EqualityFactory>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<SimplifyExtractValueOps::MapKeyProof>::Stored>::read(access, value.fields_.get<4>())};
    }
};
class CollapseProject final : public Rule<LogicalPlan>, public AliasHelper {
public:
    using NamedList = std::vector<PlanningBorrow<const NamedExpression>>;
    using ProducerMap = AttributeMap<Expression::Ptr>;
    using ProducerAliases = AttributeMap<PlanningBorrow<const Alias>>;
private:
    struct GCArgs { std::string rule_name; std::tuple<CollapseProjectOptionsStored> fields; };
    friend struct NodeFactory<CollapseProject>;
    static GCArgs prepare(PlanningOwnerAccess &access, CollapseProjectOptions options = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.CollapseProject");
        return {std::move(rule_name), {FieldCodec<CollapseProjectOptions>::store(access, std::move(options))}};
    }
public:
    CollapseProject(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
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
    CollapseProjectOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<CollapseProjectOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<CollapseProjectOptionsStored> fields_;
};
} // namespace lemo::catalyst
