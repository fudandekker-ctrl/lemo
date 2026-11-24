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
#include "cspark/catalyst/analysis/resolve_inline_tables.hpp"
#include "cspark/native_planning/catalyst_inline_table.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/optimizer/eval_inline_tables.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst; namespace d=duckdb;
void check(bool v,const char *s) { if(!v) throw std::runtime_error(s); }
auto lit(d::Value v) { return NodeFactory<Literal>::make(CurrentAccess::get(), std::move(v)); }
auto integer(int n) { return lit(d::Value::INTEGER(n)); }
class CurrentLikeFixture final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;};friend struct cspark::catalyst::NodeFactory<CurrentLikeFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{})};}
public:
    CurrentLikeFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "CurrentLikeFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return NodeFactory<CurrentLikeFixture>::make(CurrentAccess::get()); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CURRENT_LIKE}; }
};
void values(cspark::NativePlanningConnection owner,const PlanningBorrow<const LocalRelation> &table,
    d::LogicalType type,const std::vector<d::Value> &expected) {
    auto connection=owner.get();
    d::DataChunk chunk; chunk.Initialize(*connection->context,{type});
    for(const auto &v:expected) chunk.data[0].Append(v); chunk.SetChildCardinality(expected.size());
    auto native=std::make_shared<cspark::NativeLocalRelationData>(owner,d::vector<d::LogicalType>{type},
        std::vector<std::reference_wrapper<d::DataChunk>>{chunk});
    if (!table) throw std::runtime_error("native values missing LocalRelation");
    if (!table->output()[0]->data_type().EqualsIncludingCollation(type))
        throw std::runtime_error("native result type: actual="+table->output()[0]->data_type().ToString()+", expected="+type.ToString());
    check(table->data()->equals(*cspark::catalyst_local_relation_data(native)), "exact ordered native values");
}
void contracts(cspark::NativePlanningConnection owner) {
    auto connection=owner.get();
    auto backend=NodeFactory<cspark::NativeInlineTableEvaluator>::make(CurrentAccess::get(),owner);
    auto rule=NodeFactory<ResolveInlineTables>::make(CurrentAccess::get(),backend,backend); auto helper=NodeFactory<EvaluateUnresolvedInlineTable>::make(CurrentAccess::get(),backend,backend);
    cspark::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    auto typed_long=compiler.bind_cast(NodeFactory<Cast>::make(CurrentAccess::get(), integer(2),d::LogicalType::BIGINT));
    auto table=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(1)},{typed_long}});
    check(!table->resolved() && table->expressions_resolved(),"unresolved table identity separate from resolved expressions");
    auto result=CurrentAccess::get().cast<const LocalRelation>(rule->apply(table));
    values(owner,result,d::LogicalType::BIGINT,{d::Value::BIGINT(1),d::Value::BIGINT(2)});
    check(result->output()[0]->name()=="c" && result->output()[0]->nullable(),"source column naming preserves conservative native Cast nullable");
    check(rule->apply(result)==result,"early native table result stable");
    auto small_constants=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"c"},
        UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value::BIGINT(2))}});
    auto small=CurrentAccess::get().cast<const LocalRelation>(rule->apply(small_constants));
    values(owner,small,d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(2)});
    check(!small->output()[0]->nullable(),"all non-null source literals retain non-nullable output despite width normalization");
    auto aliases=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{NodeFactory<Alias>::make(CurrentAccess::get(), integer(4),"a")},{lit(d::Value(d::LogicalType::SQLNULL))}});
    auto nullable=CurrentAccess::get().cast<const LocalRelation>(rule->apply(aliases));
    values(owner,nullable,d::LogicalType::INTEGER,{d::Value::INTEGER(4),d::Value(d::LogicalType::INTEGER)});
    check(nullable->output()[0]->nullable(),"source nullability from all original cells; Alias evaluable");
    auto pending=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{UnresolvedAttribute::quoted("missing")}});
    check(rule->apply(pending)==pending && helper->evaluate(pending)==pending,"unresolved cell leaves node untouched");
    bool dimensions=false;
    try { helper->validate_input_dimension(*NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(),std::vector<std::string>{"a"},UnresolvedInlineTable::Rows{{integer(1)},{integer(1),integer(2)}})); }
    catch(const AnalysisException &e) { dimensions=e.condition=="INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH" &&
        e.parameters.at("rowIndex")=="1" && e.parameters.at("expectedNumCols")=="1" && e.parameters.at("actualNumCols")=="2"; }
    check(dimensions,"source dimensions include exact zero-based failing row");
    bool invalid=false;
    auto column=NodeFactory<AttributeReference>::make(CurrentAccess::get(), "a",d::LogicalType::INTEGER);
    try { helper->validate_input_evaluable(*NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(),std::vector<std::string>{"a"},UnresolvedInlineTable::Rows{{column}})); }
    catch(const AnalysisException &e) { invalid=e.condition=="INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE"; }
    check(invalid,"resolved nonfoldable column rejected before native evaluation");
    auto clock=NodeFactory<CurrentLikeFixture>::make(CurrentAccess::get());
    auto deferred=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"time"},UnresolvedInlineTable::Rows{{clock},{clock}});
    auto resolved=CurrentAccess::get().cast<const ResolvedInlineTable>(rule->apply(deferred));
    check(resolved && resolved->rows()[0][0]==clock,"CURRENT_LIKE source pattern defers evaluation without invoking missing clock backend");
    // Fixture only verifies deferred-stage handoff; this is not ComputeCurrentTime.
    auto fixed=resolved->transform_all_expressions([](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        if(dynamic_cast<const CurrentLikeFixture *>(&*e)) return integer(10); return {};
    });
    values(owner,CurrentAccess::get().cast<const LocalRelation>(NodeFactory<EvalInlineTables>::make(CurrentAccess::get(),backend)->apply(fixed)),d::LogicalType::INTEGER,
        {d::Value::INTEGER(10),d::Value::INTEGER(10)});
    auto literal_types=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value("2"))}});
    auto native_values=connection->Query("SELECT * FROM (VALUES (1), ('2')) v(c)");
    check(!native_values->HasError(),"native VALUES literal type oracle");
    auto native_chunk=native_values->Fetch();
    auto normalized=CurrentAccess::get().cast<const LocalRelation>(rule->apply(literal_types));
    values(owner,normalized,native_chunk->data[0].GetType(),{native_chunk->GetValue(0,0),native_chunk->GetValue(0,1)});
    auto incompatible=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"bad`name"},
        UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value::DATE(d::date_t(0)))}});
    check(connection->Query("SELECT * FROM (VALUES (1), (DATE '1970-01-01')) v(c)")->HasError(), "native incompatible-type oracle");
    bool rejected_type=false;
    try { rule->apply(incompatible); } catch(const AnalysisException &e) {
        rejected_type=e.condition=="INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE" && e.parameters.at("colName")=="`bad``name`";
    }
    check(rejected_type,"native incompatible types preserve source error category and quoted column name");
    auto analyzed=NodeFactory<UnresolvedInlineTable>::make(CurrentAccess::get(), std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(8)}}); analyzed->set_analyzed();
    check(rule->apply(analyzed)==analyzed,"resolution traversal preserves analyzed barrier");
}
}
int main() {
    try { d::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));cspark::execution::PlanningHeapHost host;host.invoke([&](PlanningOwnerAccess &){contracts(owner);}); }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; } return 0;
}
