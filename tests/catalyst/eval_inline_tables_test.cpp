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
#include "cspark/native_planning/catalyst_inline_table.hpp"
#include "cspark/catalyst/optimizer/eval_inline_tables.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/catalyst/expressions/eval_helper.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <algorithm>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto integer(int value) { return NodeFactory<Literal>::make(CurrentAccess::get(), d::Value::INTEGER(value)); }
class RuntimeFixture final : public InheritAnalysisRules {
    struct GCArgs{PreparedOrigin origin;UnaryLike<RuntimeReplaceable>::PreparedChildren children;};friend struct cspark::catalyst::NodeFactory<RuntimeFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child){auto origin=capture_origin();return {std::move(origin),UnaryLike<RuntimeReplaceable>::prepare_children(access,Children{std::move(child)})};}
public:
    RuntimeFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:InheritAnalysisRules(access,std::move(args.origin),std::move(args.children)){}
    void Trace(cppgc::Visitor *v)const override{InheritAnalysisRules::Trace(v);}
    Children parameters() const override { return {child()}; }
    std::string node_name() const override { return "RuntimeFixture"; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return NodeFactory<RuntimeFixture>::make(CurrentAccess::get(), children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
PlanningBorrow<const LocalRelationData> expected_data(cspark::NativePlanningConnection owner,
        d::vector<d::LogicalType> types, const std::vector<std::vector<d::Value>> &rows) {
    auto connection=owner.get();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    std::vector<std::reference_wrapper<d::DataChunk>> references;
    for (size_t start = 0; start < rows.size(); start += STANDARD_VECTOR_SIZE) {
        auto chunk = d::make_uniq<d::DataChunk>(); chunk->Initialize(*connection->context, types);
        const auto count = std::min<size_t>(STANDARD_VECTOR_SIZE, rows.size() - start);
        for (size_t r = start; r < start + count; ++r)
            for (size_t col = 0; col < rows[r].size(); ++col) chunk->data[col].Append(rows[r][col]);
        chunk->SetChildCardinality(count); references.push_back(*chunk); chunks.push_back(std::move(chunk));
    }
    return cspark::catalyst_local_relation_data(std::make_shared<cspark::NativeLocalRelationData>(owner, types, references));
}
void contracts(cspark::NativePlanningConnection owner) {
    auto connection=owner.get();
    auto evaluator = NodeFactory<cspark::NativeInlineTableEvaluator>::make(CurrentAccess::get(),owner);
    auto rule=NodeFactory<EvalInlineTables>::make(CurrentAccess::get(),evaluator);
    auto a = NodeFactory<AttributeReference>::make(CurrentAccess::get(), "a", d::LogicalType::BIGINT, true);
    auto text = NodeFactory<Literal>::make(CurrentAccess::get(), d::Value("2"));
    cspark::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
    auto cast = compiler.bind_cast(NodeFactory<Cast>::make(CurrentAccess::get(), text, d::LogicalType::BIGINT));
    auto one = NodeFactory<RuntimeFixture>::make(CurrentAccess::get(), NodeFactory<Literal>::make(CurrentAccess::get(), d::Value::BIGINT(1)));
    auto null_value = NodeFactory<Literal>::make(CurrentAccess::get(), d::Value(d::LogicalType::BIGINT));
    auto aliased = NodeFactory<Alias>::make(CurrentAccess::get(), cast, "cell");
    auto table = NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(), ResolvedInlineTable::Rows{{one},{aliased},{null_value},{one}}, LogicalPlan::Attributes{a});
    check(table->resolved() && table->tree_pattern_bits().contains_pattern(TreePattern::INLINE_TABLE_EVAL), "resolved expression table and source pattern");
    table->set_analyzed();
    auto result = CurrentAccess::get().cast<const LocalRelation>(rule->apply(table));
    check(result && result->output()[0] == a && result->max_rows() == 4 && !result->is_streaming(),
        "retain output identity and nullable type in native LocalRelation");
    auto expected = expected_data(owner, {d::LogicalType::BIGINT},
        {{d::Value::BIGINT(1)},{d::Value::BIGINT(2)},{d::Value(d::LogicalType::BIGINT)},{d::Value::BIGINT(1)}});
    check(result->data() && result->data()->equals(*expected), "DuckDB-generated exact ordered values, NULL and duplicates");
    check(rule->apply(result) == result && table->rows()[0][0] == one, "idempotent result and immutable source table");
    auto prepared = EvalHelper::prepare_for_eval(NodeFactory<Alias>::make(CurrentAccess::get(), one, "runtime"));
    check(!prepared->tree_pattern_bits().contains_pattern(TreePattern::RUNTIME_REPLACEABLE), "prepareForEval rewrites nested runtime wrappers");
    auto i = NodeFactory<AttributeReference>::make(CurrentAccess::get(), "i", d::LogicalType::INTEGER);
    auto rewritable = NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(), ResolvedInlineTable::Rows{{integer(1)},{integer(2)}}, LogicalPlan::Attributes{i});
    auto mapped = CurrentAccess::get().cast<const ResolvedInlineTable>(rewritable->transform_all_expressions([](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto literal = CurrentAccess::get().cast<const Literal>(e); literal && literal->value() == d::Value::INTEGER(1)) return integer(3);
        return {};
    }));
    check(mapped && mapped->rows().size() == 2 && mapped->output()[0] == i && mapped->rows()[0][0]->fast_equals(*integer(3)) &&
        rewritable->rows()[0][0]->fast_equals(*integer(1)), "row-wise expression reconstruction preserves table shape and attributes");
    auto exists = NodeFactory<Exists>::make(CurrentAccess::get(), table);
    auto host = NodeFactory<Project>::make(CurrentAccess::get(), Project::ProjectList{NodeFactory<Alias>::make(CurrentAccess::get(), exists,"exists")}, NodeFactory<OneRowRelation>::make(CurrentAccess::get()));
    auto rewritten_host = CurrentAccess::get().cast<const Project>(rule->apply(host));
    auto rewritten_exists = CurrentAccess::get().cast<const Exists>(CurrentAccess::get().cast<const Alias>(rewritten_host->project_list()[0])->child());
    auto nested = CurrentAccess::get().cast<const LocalRelation>(rewritten_exists->plan());
    check(nested && nested->data()->equals(*expected) && rewritten_exists->expr_id() == exists->expr_id(), "source traversal enters held subquery and preserves expression identity");
    auto empty = rule->eval(*NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(),ResolvedInlineTable::Rows{},LogicalPlan::Attributes{a}));
    check(empty->max_rows() == 0 && empty->output()[0] == a && empty->data(), "empty table retains native typed collection");
    auto no_columns = rule->eval(*NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(),ResolvedInlineTable::Rows{{},{}},LogicalPlan::Attributes{}));
    check(no_columns->max_rows() == 2 && no_columns->output().empty(), "zero-column rows preserve row multiplicity");
    ResolvedInlineTable::Rows many_rows;
    std::vector<std::vector<d::Value>> many_expected;
    for (size_t row = 0; row < STANDARD_VECTOR_SIZE + 3; ++row) {
        auto value = d::Value::INTEGER(static_cast<int>(row % 7));
        many_rows.push_back({NodeFactory<Literal>::make(CurrentAccess::get(), value)}); many_expected.push_back({value});
    }
    auto many = rule->eval(*NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(),std::move(many_rows),LogicalPlan::Attributes{i}));
    check(many->data()->equals(*expected_data(owner, {d::LogicalType::INTEGER}, many_expected)), "native batch boundary preserves exact ordered table values");
    auto bad = compiler.bind_cast(NodeFactory<Cast>::make(CurrentAccess::get(), NodeFactory<Literal>::make(CurrentAccess::get(), d::Value("XXX")), d::LogicalType::BIGINT));
    bool failed = false;
    try { rule->eval(*NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(),ResolvedInlineTable::Rows{{bad}},LogicalPlan::Attributes{a})); }
    catch (const AnalysisException &error) {
        bool cause_rethrown=false;
        if(error.cause)try{error.cause.rethrow();}catch(const std::exception &cause){cause_rethrown=std::string(cause.what())==error.what();}
        failed = cause_rethrown && error.condition == "INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION" && error.sql_state == "42000" &&
            error.cause && error.parameters.at("sqlExpr") == AnyTreeNode::quote_json(bad->sql());
    }
    check(failed, "native evaluation error wraps original SQL expression and retains cause");
    auto after_failure = rule->eval(*NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(),ResolvedInlineTable::Rows{{NodeFactory<Literal>::make(CurrentAccess::get(),d::Value::BIGINT(9))}},LogicalPlan::Attributes{a}));
    check(after_failure->data()->equals(*expected_data(owner,{d::LogicalType::BIGINT},{{d::Value::BIGINT(9)}})), "no partial publication or poisoned next evaluation");
    bool malformed = false;
    try { rule->eval(*NodeFactory<ResolvedInlineTable>::make(CurrentAccess::get(),ResolvedInlineTable::Rows{{integer(1),integer(2)}},LogicalPlan::Attributes{i})); } catch (const CatalystInternalError &) { malformed = true; }
    check(malformed, "reject corrupt resolved row width without inventing implicit casts");
}
}
int main() {
    try { d::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));cspark::execution::PlanningHeapHost host;host.invoke([&](PlanningOwnerAccess &){contracts(owner);}); }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
    return 0;
}
