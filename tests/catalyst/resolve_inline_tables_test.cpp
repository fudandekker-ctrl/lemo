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
auto lit(d::Value v) { return std::make_shared<Literal>(std::move(v)); }
auto integer(int n) { return lit(d::Value::INTEGER(n)); }
class CurrentLikeFixture final : public LeafExpression {
public:
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "CurrentLikeFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return std::make_shared<CurrentLikeFixture>(); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CURRENT_LIKE}; }
};
void values(const std::shared_ptr<d::Connection> &connection,const std::shared_ptr<const LocalRelation> &table,
    d::LogicalType type,const std::vector<d::Value> &expected) {
    d::DataChunk chunk; chunk.Initialize(*connection->context,{type});
    for(const auto &v:expected) chunk.data[0].Append(v); chunk.SetChildCardinality(expected.size());
    auto native=std::make_shared<cspark::NativeLocalRelationData>(connection,d::vector<d::LogicalType>{type},
        std::vector<std::reference_wrapper<d::DataChunk>>{chunk});
    if (!table) throw std::runtime_error("native values missing LocalRelation");
    if (!table->output()[0]->data_type().EqualsIncludingCollation(type))
        throw std::runtime_error("native result type: actual="+table->output()[0]->data_type().ToString()+", expected="+type.ToString());
    check(table->data()->equals(*cspark::catalyst_local_relation_data(native)), "exact ordered native values");
}
void contracts(std::shared_ptr<d::Connection> connection) {
    auto backend=std::make_shared<cspark::NativeInlineTableEvaluator>(connection);
    ResolveInlineTables rule(backend,backend); EvaluateUnresolvedInlineTable helper(backend,backend);
    cspark::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    auto typed_long=compiler.bind_cast(std::make_shared<Cast>(integer(2),d::LogicalType::BIGINT));
    auto table=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(1)},{typed_long}});
    check(!table->resolved() && table->expressions_resolved(),"unresolved table identity separate from resolved expressions");
    auto result=std::dynamic_pointer_cast<const LocalRelation>(rule.apply(table));
    values(connection,result,d::LogicalType::BIGINT,{d::Value::BIGINT(1),d::Value::BIGINT(2)});
    check(result->output()[0]->name()=="c" && result->output()[0]->nullable(),"source column naming preserves conservative native Cast nullable");
    check(rule.apply(result)==result,"early native table result stable");
    auto small_constants=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"c"},
        UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value::BIGINT(2))}});
    auto small=std::dynamic_pointer_cast<const LocalRelation>(rule.apply(small_constants));
    values(connection,small,d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(2)});
    check(!small->output()[0]->nullable(),"all non-null source literals retain non-nullable output despite width normalization");
    auto aliases=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{std::make_shared<Alias>(integer(4),"a")},{lit(d::Value(d::LogicalType::SQLNULL))}});
    auto nullable=std::dynamic_pointer_cast<const LocalRelation>(rule.apply(aliases));
    values(connection,nullable,d::LogicalType::INTEGER,{d::Value::INTEGER(4),d::Value(d::LogicalType::INTEGER)});
    check(nullable->output()[0]->nullable(),"source nullability from all original cells; Alias evaluable");
    auto pending=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{UnresolvedAttribute::quoted("missing")}});
    check(rule.apply(pending)==pending && helper.evaluate(pending)==pending,"unresolved cell leaves node untouched");
    bool dimensions=false;
    try { helper.validate_input_dimension(UnresolvedInlineTable({"a"},{{integer(1)},{integer(1),integer(2)}})); }
    catch(const AnalysisException &e) { dimensions=e.condition=="INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH" &&
        e.parameters.at("rowIndex")=="1" && e.parameters.at("expectedNumCols")=="1" && e.parameters.at("actualNumCols")=="2"; }
    check(dimensions,"source dimensions include exact zero-based failing row");
    bool invalid=false;
    auto column=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER);
    try { helper.validate_input_evaluable(UnresolvedInlineTable({"a"},{{column}})); }
    catch(const AnalysisException &e) { invalid=e.condition=="INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE"; }
    check(invalid,"resolved nonfoldable column rejected before native evaluation");
    auto clock=std::make_shared<CurrentLikeFixture>();
    auto deferred=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"time"},UnresolvedInlineTable::Rows{{clock},{clock}});
    auto resolved=std::dynamic_pointer_cast<const ResolvedInlineTable>(rule.apply(deferred));
    check(resolved && resolved->rows()[0][0]==clock,"CURRENT_LIKE source pattern defers evaluation without invoking missing clock backend");
    // Fixture only verifies deferred-stage handoff; this is not ComputeCurrentTime.
    auto fixed=resolved->transform_all_expressions([](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        if(dynamic_cast<const CurrentLikeFixture *>(e.get())) return integer(10); return {};
    });
    values(connection,std::dynamic_pointer_cast<const LocalRelation>(EvalInlineTables(backend).apply(fixed)),d::LogicalType::INTEGER,
        {d::Value::INTEGER(10),d::Value::INTEGER(10)});
    auto literal_types=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value("2"))}});
    auto native_values=connection->Query("SELECT * FROM (VALUES (1), ('2')) v(c)");
    check(!native_values->HasError(),"native VALUES literal type oracle");
    auto native_chunk=native_values->Fetch();
    auto normalized=std::dynamic_pointer_cast<const LocalRelation>(rule.apply(literal_types));
    values(connection,normalized,native_chunk->data[0].GetType(),{native_chunk->GetValue(0,0),native_chunk->GetValue(0,1)});
    auto incompatible=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"bad`name"},
        UnresolvedInlineTable::Rows{{integer(1)},{lit(d::Value::DATE(d::date_t(0)))}});
    check(connection->Query("SELECT * FROM (VALUES (1), (DATE '1970-01-01')) v(c)")->HasError(), "native incompatible-type oracle");
    bool rejected_type=false;
    try { rule.apply(incompatible); } catch(const AnalysisException &e) {
        rejected_type=e.condition=="INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE" && e.parameters.at("colName")=="`bad``name`";
    }
    check(rejected_type,"native incompatible types preserve source error category and quoted column name");
    auto analyzed=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"c"},UnresolvedInlineTable::Rows{{integer(8)}}); analyzed->set_analyzed();
    check(rule.apply(analyzed)==analyzed,"resolution traversal preserves analyzed barrier");
}
}
int main() {
    try { d::DuckDB database(nullptr); contracts(std::make_shared<d::Connection>(database)); }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; } return 0;
}
