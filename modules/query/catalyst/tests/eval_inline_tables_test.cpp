#include "gtest_runner.hpp"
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
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/catalyst/optimizer/eval_inline_tables.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/expressions/eval_helper.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <algorithm>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto integer(int value) { return make_node<Literal>(d::Value::INTEGER(value)); }
class RuntimeFixture final : public InheritAnalysisRules {
    struct GCArgs{PreparedOrigin origin;UnaryLike<RuntimeReplaceable>::PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<RuntimeFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child){auto origin=capture_origin();return {std::move(origin),UnaryLike<RuntimeReplaceable>::prepare_children(access,Children{std::move(child)})};}
public:
    RuntimeFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:InheritAnalysisRules(access,std::move(args.origin),std::move(args.children)){}
    void Trace(cppgc::Visitor *v)const override{InheritAnalysisRules::Trace(v);}
    Children parameters() const override { return {child()}; }
    std::string node_name() const override { return "RuntimeFixture"; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make_node<RuntimeFixture>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
PlanningBorrow<const LocalRelationData> expected_data(lemo::NativePlanningConnection owner,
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
    return lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(owner, types, references));
}
void contracts(lemo::NativePlanningConnection owner) {
    auto connection=owner.get();
    auto evaluator = make_node<lemo::NativeInlineTableEvaluator>(owner);
    auto rule=make_node<EvalInlineTables>(evaluator);
    auto a = make_node<AttributeReference>("a", d::LogicalType::BIGINT, true);
    auto text = make_node<Literal>(d::Value("2"));
    lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
    auto cast = compiler.bind_cast(make_node<Cast>(text, d::LogicalType::BIGINT));
    auto one = make_node<RuntimeFixture>(make_node<Literal>(d::Value::BIGINT(1)));
    auto null_value = make_node<Literal>(d::Value(d::LogicalType::BIGINT));
    auto aliased = make_node<Alias>(cast, "cell");
    auto table = make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{{one},{aliased},{null_value},{one}}, LogicalPlan::Attributes{a});
    check(table->resolved() && table->tree_pattern_bits().contains_pattern(TreePattern::INLINE_TABLE_EVAL), "resolved expression table and source pattern");
    table->set_analyzed();
    auto result = CurrentAccess::get().cast<const LocalRelation>(rule->apply(table));
    check(result && result->output().at(0) == a && result->max_rows() == 4 && !result->is_streaming(),
        "retain output identity and nullable type in native LocalRelation");
    auto expected = expected_data(owner, {d::LogicalType::BIGINT},
        {{d::Value::BIGINT(1)},{d::Value::BIGINT(2)},{d::Value(d::LogicalType::BIGINT)},{d::Value::BIGINT(1)}});
    check(result->data() && result->data()->equals(*expected), "DuckDB-generated exact ordered values, NULL and duplicates");
    check(rule->apply(result) == result && table->rows().at(0).at(0) == one, "idempotent result and immutable source table");
    auto prepared = EvalHelper::prepare_for_eval(make_node<Alias>(one, "runtime"));
    check(!prepared->tree_pattern_bits().contains_pattern(TreePattern::RUNTIME_REPLACEABLE), "prepareForEval rewrites nested runtime wrappers");
    auto i = make_node<AttributeReference>("i", d::LogicalType::INTEGER);
    auto rewritable = make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{{integer(1)},{integer(2)}}, LogicalPlan::Attributes{i});
    auto mapped = CurrentAccess::get().cast<const ResolvedInlineTable>(rewritable->transform_all_expressions([](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto literal = CurrentAccess::get().cast<const Literal>(e); literal && literal->value() == d::Value::INTEGER(1)) return integer(3);
        return {};
    }));
    check(mapped && mapped->rows().size() == 2 && mapped->output().at(0) == i && mapped->rows().at(0).at(0)->fast_equals(*integer(3)) &&
        rewritable->rows().at(0).at(0)->fast_equals(*integer(1)), "row-wise expression reconstruction preserves table shape and attributes");
    auto exists = make_node<Exists>(table);
    auto host = make_node<Project>(Project::ProjectList{make_node<Alias>(exists,"exists")}, make_node<OneRowRelation>());
    auto rewritten_host = CurrentAccess::get().cast<const Project>(rule->apply(host));
    auto rewritten_exists = CurrentAccess::get().cast<const Exists>(CurrentAccess::get().cast<const Alias>(rewritten_host->project_list()[0])->child());
    auto nested = CurrentAccess::get().cast<const LocalRelation>(rewritten_exists->plan());
    check(nested && nested->data()->equals(*expected) && rewritten_exists->expr_id() == exists->expr_id(), "source traversal enters held subquery and preserves expression identity");
    auto empty = rule->eval(*make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{},LogicalPlan::Attributes{a}));
    check(empty->max_rows() == 0 && empty->output().at(0) == a && empty->data(), "empty table retains native typed collection");
    auto no_columns = rule->eval(*make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{{},{}},LogicalPlan::Attributes{}));
    check(no_columns->max_rows() == 2 && no_columns->output().empty(), "zero-column rows preserve row multiplicity");
    ResolvedInlineTable::Rows many_rows;
    std::vector<std::vector<d::Value>> many_expected;
    for (size_t row = 0; row < STANDARD_VECTOR_SIZE + 3; ++row) {
        auto value = d::Value::INTEGER(static_cast<int>(row % 7));
        many_rows.push_back({make_node<Literal>(value)}); many_expected.push_back({value});
    }
    auto many = rule->eval(*make_node<ResolvedInlineTable>(std::move(many_rows),LogicalPlan::Attributes{i}));
    check(many->data()->equals(*expected_data(owner, {d::LogicalType::INTEGER}, many_expected)), "native batch boundary preserves exact ordered table values");
    auto bad = compiler.bind_cast(make_node<Cast>(make_node<Literal>(d::Value("XXX")), d::LogicalType::BIGINT));
    bool failed = false;
    try { rule->eval(*make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{{bad}},LogicalPlan::Attributes{a})); }
    catch (const AnalysisException &error) {
        bool cause_rethrown=false;
        if(error.cause)try{error.cause.rethrow();}catch(const std::exception &cause){cause_rethrown=std::string(cause.what())==error.what();}
        failed = cause_rethrown && error.condition == "INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION" && error.sql_state == "42000" &&
            error.cause && error.parameters.at("sqlExpr") == AnyTreeNode::quote_json(bad->sql());
    }
    check(failed, "native evaluation error wraps original SQL expression and retains cause");
    auto after_failure = rule->eval(*make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{{make_node<Literal>(d::Value::BIGINT(9))}},LogicalPlan::Attributes{a}));
    check(after_failure->data()->equals(*expected_data(owner,{d::LogicalType::BIGINT},{{d::Value::BIGINT(9)}})), "no partial publication or poisoned next evaluation");
    bool malformed = false;
    try { rule->eval(*make_node<ResolvedInlineTable>(ResolvedInlineTable::Rows{{integer(1),integer(2)}},LogicalPlan::Attributes{i})); } catch (const CatalystInternalError &) { malformed = true; }
    check(malformed, "reject corrupt resolved row width without inventing implicit casts");
}
}

TEST(CatalystEvalInlineTables, NativeConstantEvaluationAndRejection) {
    d::DuckDB database(nullptr);
    auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    lemo::execution::PlanningHeapHost host;
    host.invoke([&](PlanningOwnerAccess &){contracts(owner);});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
