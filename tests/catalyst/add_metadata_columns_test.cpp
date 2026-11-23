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
#include "cspark/catalyst/analysis/add_metadata_columns.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/resolve_natural_and_using_join.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
const LogicalPlan::Resolver exact = [](const std::string &a, const std::string &b) { return a == b; };

// A descriptor fixture, not an executable scan or a type binder. Deliberately
// use another PlanBase instantiation: ExposesMetadataColumns<LeafNode> RTTI
// cannot recognize the Scala trait through this composition.
class DescriptorBase : public LeafNode {};
class MetadataSource final : public ExposesMetadataColumns<DescriptorBase> {
public:
    MetadataSource(Attributes normal, Attributes metadata, bool exposed = false)
        : normal_(std::move(normal)), metadata_(std::move(metadata)), exposed_(exposed) {}
    Attributes output() const override {
        auto result = normal_;
        if (exposed_) result.insert(result.end(), metadata_.begin(), metadata_.end());
        return result;
    }
    Attributes metadata_output() const override { return metadata_; }
    Ptr with_metadata_columns() const override {
        if (exposed_) return self();
        return std::make_shared<MetadataSource>(normal_, metadata_, true);
    }
    bool exposed() const { return exposed_; }
    std::string node_name() const override { return "MetadataSource"; }
    std::string arg_string(size_t) const override { return exposed_ ? "exposed" : "hidden"; }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("descriptor has no expressions");
        return std::make_shared<MetadataSource>(normal_, metadata_, exposed_);
    }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("descriptor has no children");
        return std::make_shared<MetadataSource>(normal_, metadata_, exposed_);
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &source = static_cast<const MetadataSource &>(other);
        return exposed_ == source.exposed_ && normal_ == source.normal_ &&
            metadata_ == source.metadata_;
    }
    size_t parameter_hash() const override {
        size_t hash = exposed_;
        for (const auto &a : normal_) hash ^= ExprIdHash{}(a->expr_id());
        for (const auto &a : metadata_) hash ^= ExprIdHash{}(a->expr_id());
        return hash;
    }
private:
    const Attributes normal_, metadata_;
    const bool exposed_;
};
class MetadataExecutor final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "MetadataExecutor"; }
    std::vector<Batch> batches() const override {
        return {{"metadata", fixed_point(8, true), {std::make_shared<AddMetadataColumns>()}}};
    }
    RuleExecutorSettings settings() const override {
        RuleExecutorSettings settings;
        settings.testing = true;
        return settings;
    }
};
class Checker final : public CheckAnalysis {
public:
    Checker() : CheckAnalysis({}, checks()) {}
private:
    static CheckAnalysisSettings checks() { CheckAnalysisSettings s; s.name_comparator = exact; return s; }
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("metadata fixture has no view catalog"); }
};
void missing_input_rejected(const LogicalPlan::Ptr &plan,
    const std::string &condition = "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT") {
    try { Checker().check_analysis0(plan); }
    catch (const AnalysisException &e) {
        check(e.condition == condition, "original plan rejects missing hidden input"); return;
    }
    throw std::runtime_error("missing hidden input accepted before propagation");
}
struct Fixture {
    AttributePtr data = std::make_shared<AttributeReference>("data", duckdb::LogicalType::BIGINT);
    AttributePtr index = MetadataAttribute::create("index", duckdb::LogicalType::BIGINT);
    AttributePtr partition = MetadataAttribute::create("partition", duckdb::LogicalType::VARCHAR);
    std::shared_ptr<MetadataSource> source = std::make_shared<MetadataSource>(
        LogicalPlan::Attributes{data}, LogicalPlan::Attributes{index, partition});
};
auto project_of(const LogicalPlan::Ptr &plan) {
    const auto project = std::dynamic_pointer_cast<const Project>(plan);
    check(bool(project), "expected actual Project");
    return project;
}
auto source_of(const LogicalPlan::Ptr &plan) {
    const auto source = std::dynamic_pointer_cast<const MetadataSource>(plan);
    check(bool(source), "expected descriptor source");
    return source;
}
void project_propagation_and_fixed_point() {
    Fixture f;
    Origin origin; origin.line = 17;
    auto hidden_index = MetadataColumnHelper(f.index).mark_as_qualified_access_only();
    auto hidden_partition = MetadataColumnHelper(f.partition).mark_as_qualified_access_only();
    auto middle = CurrentOrigin::with_origin(origin, [&] {
        return std::make_shared<Project>(Project::ProjectList{f.data}, f.source);
    });
    middle->set_tag_value(Project::hidden_output_tag, LogicalPlan::Attributes{hidden_index, hidden_partition});
    middle->set_tag_value(LogicalPlan::plan_id_tag, int64_t(91));
    Origin outer_origin; outer_origin.line = 23;
    auto query = CurrentOrigin::with_origin(outer_origin, [&] {
        return std::make_shared<Project>(Project::ProjectList{f.index}, middle);
    });
    missing_input_rejected(query);
    auto result = project_of(MetadataExecutor().execute(query));
    Checker().check_analysis0(result);
    check(result->project_list().size() == 1 && result->output()[0]->expr_id() == f.index->expr_id(),
        "unchanged original Project schema requires no new top wrapper");
    check(result->origin().line == 23, "outer operator rewrite retains its source Origin");
    const auto appended = project_of(result->child());
    check(appended->output().size() == 3 && source_of(appended->child())->exposed(),
        "one required metadata id appends ALL metadata and dispatches custom PlanBase trait");
    check(appended->output()[1]->expr_id() == f.index->expr_id() &&
        appended->output()[2]->expr_id() == f.partition->expr_id(), "appended metadata retains source order and identity");
    for (size_t i = 1; i < appended->output().size(); ++i) {
        check(!MetadataColumnHelper(appended->output()[i]).qualified_access_only() &&
            MetadataColumnHelper(appended->output()[i]).is_metadata_col(),
            "normal outputs remove qualified-only restriction but retain metadata annotation");
    }
    check(appended->get_tag_value(LogicalPlan::plan_id_tag) == int64_t(91) &&
        appended->metadata_output().size() == 2 &&
        MetadataColumnHelper(appended->metadata_output()[0]).qualified_access_only(),
        "Project copy preserves tags and qualified-only hidden output");
    check(MetadataColumnHelper(middle->metadata_output()[0]).qualified_access_only() && !f.source->exposed(),
        "source and intermediate snapshots remain unchanged");
    check(AddMetadataColumns().apply(result) == result && MetadataExecutor().execute(result) == result,
        "actual fixed-point executor converges and reexecution is idempotent");

}
void filter_schema_and_annotation_recovery() {
    Fixture f;
    const auto boolean_metadata = MetadataAttribute::create("accepted", duckdb::LogicalType::BOOLEAN);
    auto source = std::make_shared<MetadataSource>(LogicalPlan::Attributes{f.data}, LogicalPlan::Attributes{boolean_metadata});
    // The originating Dataset's reference predates the metadata annotation.
    const auto old_reference = std::make_shared<AttributeReference>(boolean_metadata->name(), boolean_metadata->data_type(),
        boolean_metadata->nullable(), Metadata{}, boolean_metadata->expr_id());
    auto query = std::make_shared<Filter>(old_reference, source);
    check(query->resolved() && !MetadataColumnHelper(old_reference).is_metadata_col(), "resolved old reference has lost metadata annotation");
    missing_input_rejected(query);
    auto result = project_of(AddMetadataColumns().apply(query));
    Checker().check_analysis0(result);
    auto rewritten_filter = std::dynamic_pointer_cast<const Filter>(result->child());
    check(rewritten_filter && source_of(rewritten_filter->child())->exposed() && rewritten_filter->output().size() == 2,
        "Filter condition recovers metadata by child ExprId and exposes its input");
    check(result->same_output(*query) && result->output().size() == 1 && rewritten_filter->condition() == old_reference,
        "top Project restores Filter schema without replacing already resolved condition");
    check(AddMetadataColumns().apply(result) == result, "schema wrapper stable on repeated application");

    auto other_metadata = MetadataAttribute::create("unrelated", duckdb::LogicalType::BOOLEAN);
    auto other_data = std::make_shared<AttributeReference>("other", duckdb::LogicalType::BIGINT);
    auto other = std::make_shared<MetadataSource>(LogicalPlan::Attributes{other_data}, LogicalPlan::Attributes{other_metadata});
    auto join = std::make_shared<Join>(source, other, std::make_shared<Inner>(), old_reference);
    auto join_result = project_of(AddMetadataColumns().apply(join));
    auto rewritten_join = std::dynamic_pointer_cast<const Join>(join_result->child());
    check(rewritten_join && source_of(rewritten_join->left())->exposed() && rewritten_join->right() == other,
        "first matching child recovers lost annotation while unrelated metadata source remains hidden");
    check(join_result->same_output(*join), "Join output restored after condition adds first-child metadata");
}
void guards_and_existing_input() {
    Fixture f;
    AddMetadataColumns rule;
    auto normal = std::make_shared<Project>(Project::ProjectList{f.data}, f.source);
    check(rule.apply(normal) == normal && rule.apply(f.source) == f.source, "unused metadata and leaf stay hidden");
    auto already = f.source->with_metadata_columns();
    auto direct = std::make_shared<Project>(Project::ProjectList{f.index}, already);
    check(rule.apply(direct) == direct, "metadata already in input is not appended again");
    auto marked = std::make_shared<Project>(Project::ProjectList{f.index}, f.source); marked->set_analyzed();
    check(rule.apply(marked) == marked, "analyzed plan skipped");
    auto unresolved = std::make_shared<Project>(Project::ProjectList{f.index, std::make_shared<Alias>(
        UnresolvedAttribute::quoted("pending"), "pending")}, f.source);
    check(rule.apply(unresolved) == unresolved, "unresolved plan waits for resolution");
    auto hint = std::make_shared<UnresolvedHint>("hint", LogicalPlan::Expressions{f.index}, f.source);
    check(hint->resolved() && rule.apply(hint) == hint, "UnresolvedHint metadata parameters never trigger child exposure");
}
void using_hidden_keys_do_not_expose_scan_metadata() {
    Fixture f;
    auto left_key = std::make_shared<AttributeReference>("key", duckdb::LogicalType::BIGINT, false,
        Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"l"});
    auto right_key = std::make_shared<AttributeReference>("key", duckdb::LogicalType::BIGINT, false,
        Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"r"});
    auto left = std::make_shared<MetadataSource>(LogicalPlan::Attributes{left_key}, LogicalPlan::Attributes{f.index});
    auto right_metadata = MetadataAttribute::create("index", duckdb::LogicalType::BIGINT);
    auto right = std::make_shared<MetadataSource>(LogicalPlan::Attributes{right_key}, LogicalPlan::Attributes{right_metadata});
    auto using_join = std::make_shared<Join>(left, right, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"key"}));
    auto lowered = project_of(ResolveNaturalAndUsingJoin(exact).apply(using_join));
    auto join = std::dynamic_pointer_cast<const Join>(lowered->child());
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq(LogicalPlan::Attributes{left_key, right_key}));
    auto equality = compiler.bind_equality(std::dynamic_pointer_cast<const BinaryComparison>(*join->condition()));
    auto bound_join = std::make_shared<Join>(left, right, join->join_type(), equality, join->hint());
    auto bound = std::make_shared<Project>(lowered->project_list(), bound_join);
    bound->set_tag_value(Project::hidden_output_tag, lowered->metadata_output());
    auto query = std::make_shared<Project>(Project::ProjectList{right_key}, bound);
    check(query->resolved(), "USING equality uses real DuckDB binding before metadata propagation");
    missing_input_rejected(query, "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION");
    auto result = project_of(AddMetadataColumns().apply(query));
    Checker().check_analysis0(result);
    auto inner = project_of(result->child());
    auto final_join = std::dynamic_pointer_cast<const Join>(inner->child());
    check(result->project_list().size() == 1 && inner->output().size() == 2 &&
        inner->output()[1]->expr_id() == right_key->expr_id() && !MetadataColumnHelper(inner->output()[1]).qualified_access_only(),
        "qualified hidden USING key becomes normal output with no extra Project wrapper");
    check(final_join && final_join->left() == left && final_join->right() == right && !left->exposed() && !right->exposed(),
        "hidden join-key request does not expose either scan's unrelated metadata");
}
} // namespace
int main() {
    try {
        project_propagation_and_fixed_point();
        filter_schema_and_annotation_recovery();
        guards_and_existing_input();
        using_hidden_keys_do_not_expose_scan_metadata();
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
