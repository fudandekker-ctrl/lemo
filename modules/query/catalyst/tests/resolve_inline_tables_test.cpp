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
#include "lemo/catalyst/analysis/resolve_inline_tables.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/optimizer/eval_inline_tables.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst; namespace d=duckdb;
void check(bool v,const char *s) { if(!v) throw std::runtime_error(s); }
auto lit(d::Value v) { return make_node<Literal>(std::move(v)); }
auto integer(int n) { return lit(d::Value::INTEGER(n)); }
class CurrentLikeFixture final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<CurrentLikeFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{})};}
public:
    CurrentLikeFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "CurrentLikeFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return make_node<CurrentLikeFixture>(); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CURRENT_LIKE}; }
};
void values(lemo::NativePlanningConnection owner,const PlanningBorrow<const LocalRelation> &table,
    d::LogicalType type,const std::vector<d::Value> &expected) {
    auto connection=owner.get();
    d::DataChunk chunk; chunk.Initialize(*connection->context,{type});
    for(const auto &v:expected) chunk.data[0].Append(v); chunk.SetChildCardinality(expected.size());
    auto native=std::make_shared<lemo::NativeLocalRelationData>(owner,d::vector<d::LogicalType>{type},
        std::vector<std::reference_wrapper<d::DataChunk>>{chunk});
    if (!table) throw std::runtime_error("native values missing LocalRelation");
    if (!table->output().at(0)->data_type().EqualsIncludingCollation(type))
        throw std::runtime_error("native result type: actual="+table->output().at(0)->data_type().ToString()+", expected="+type.ToString());
    check(table->data()->equals(*lemo::catalyst_local_relation_data(native)), "exact ordered native values");
}
void contracts(lemo::NativePlanningConnection owner) {
    auto connection=owner.get();
    auto backend=make_node<lemo::NativeInlineTableEvaluator>(owner);
    auto rule=make_node<ResolveInlineTables>(backend,backend); auto helper=make_node<EvaluateUnresolvedInlineTable>(backend,backend);
    lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    auto typed_long=compiler.bind_cast(make_node<Cast>(integer(2),d::LogicalType::BIGINT));
    auto table=make_node<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(1)},{typed_long}});
    check(!table->resolved() && table->expressions_resolved(),"unresolved table identity separate from resolved expressions");
    auto result=CurrentAccess::get().cast<const LocalRelation>(rule->apply(table));
    values(owner,result,d::LogicalType::BIGINT,{d::Value::BIGINT(1),d::Value::BIGINT(2)});
    check(result->output().at(0)->name()=="c" && result->output().at(0)->nullable(),"source column naming preserves conservative native Cast nullable");
    check(rule->apply(result)==result,"early native table result stable");
    auto small_constants=make_node<UnresolvedInlineTable>(std::vector<std::string>{"c"},
        UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value::BIGINT(2))}});
    auto small=CurrentAccess::get().cast<const LocalRelation>(rule->apply(small_constants));
    values(owner,small,d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(2)});
    check(!small->output().at(0)->nullable(),"all non-null source literals retain non-nullable output despite width normalization");
    auto aliases=make_node<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{make_node<Alias>(integer(4),"a")},{lit(d::Value(d::LogicalType::SQLNULL))}});
    auto nullable=CurrentAccess::get().cast<const LocalRelation>(rule->apply(aliases));
    values(owner,nullable,d::LogicalType::INTEGER,{d::Value::INTEGER(4),d::Value(d::LogicalType::INTEGER)});
    check(nullable->output().at(0)->nullable(),"source nullability from all original cells; Alias evaluable");
    auto pending=make_node<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{UnresolvedAttribute::quoted("missing")}});
    check(rule->apply(pending)==pending && helper->evaluate(pending)==pending,"unresolved cell leaves node untouched");
    bool dimensions=false;
    try { helper->validate_input_dimension(*make_node<UnresolvedInlineTable>(std::vector<std::string>{"a"},UnresolvedInlineTable::Rows{{integer(1)},{integer(1),integer(2)}})); }
    catch(const AnalysisException &e) { dimensions=e.condition=="INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH" &&
        e.parameters.at("rowIndex")=="1" && e.parameters.at("expectedNumCols")=="1" && e.parameters.at("actualNumCols")=="2"; }
    check(dimensions,"source dimensions include exact zero-based failing row");
    bool invalid=false;
    auto column=make_node<AttributeReference>("a",d::LogicalType::INTEGER);
    try { helper->validate_input_evaluable(*make_node<UnresolvedInlineTable>(std::vector<std::string>{"a"},UnresolvedInlineTable::Rows{{column}})); }
    catch(const AnalysisException &e) { invalid=e.condition=="INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE"; }
    check(invalid,"resolved nonfoldable column rejected before native evaluation");
    auto clock=make_node<CurrentLikeFixture>();
    auto deferred=make_node<UnresolvedInlineTable>(std::vector<std::string>{"time"},UnresolvedInlineTable::Rows{{clock},{clock}});
    auto resolved=CurrentAccess::get().cast<const ResolvedInlineTable>(rule->apply(deferred));
    check(resolved && resolved->rows().at(0).at(0)==clock,"CURRENT_LIKE source pattern defers evaluation without invoking missing clock backend");
    // Fixture only verifies deferred-stage handoff; this is not ComputeCurrentTime.
    auto fixed=resolved->transform_all_expressions([](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        if(dynamic_cast<const CurrentLikeFixture *>(&*e)) return integer(10); return {};
    });
    values(owner,CurrentAccess::get().cast<const LocalRelation>(make_node<EvalInlineTables>(backend)->apply(fixed)),d::LogicalType::INTEGER,
        {d::Value::INTEGER(10),d::Value::INTEGER(10)});
    auto literal_types=make_node<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value("2"))}});
    auto native_values=connection->Query("SELECT * FROM (VALUES (1), ('2')) v(c)");
    check(!native_values->HasError(),"native VALUES literal type oracle");
    auto native_chunk=native_values->Fetch();
    check(native_chunk && native_chunk->size() == 2 && native_chunk->ColumnCount() == 1, "native VALUES oracle has two rows and one column");
    auto normalized=CurrentAccess::get().cast<const LocalRelation>(rule->apply(literal_types));
    values(owner,normalized,native_chunk->data[0].GetType(),{native_chunk->GetValue(0,0),native_chunk->GetValue(0,1)});
    auto incompatible=make_node<UnresolvedInlineTable>(std::vector<std::string>{"bad`name"},
        UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value::DATE(d::date_t(0)))}});
    check(connection->Query("SELECT * FROM (VALUES (1), (DATE '1970-01-01')) v(c)")->HasError(), "native incompatible-type oracle");
    bool rejected_type=false;
    try { rule->apply(incompatible); } catch(const AnalysisException &e) {
        rejected_type=e.condition=="INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE" && e.parameters.at("colName")=="`bad``name`";
    }
    check(rejected_type,"native incompatible types preserve source error category and quoted column name");
    auto analyzed=make_node<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(8)}}); analyzed->set_analyzed();
    check(rule->apply(analyzed)==analyzed,"resolution traversal preserves analyzed barrier");
}
}

static int run_contract() {
    try { d::DuckDB database(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));lemo::execution::PlanningHeapHost host;host.invoke([&](PlanningOwnerAccess &){contracts(owner);}); }
    catch(const std::exception &e) { ADD_FAILURE() <<e.what()<<'\n'; return 1; } return 0;
    return 0;
}

TEST(CatalystResolveInlineTables, InlineValueCoercionAndResolvedSchema) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
