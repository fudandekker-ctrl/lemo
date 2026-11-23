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
#include "cspark/catalyst/optimizer/convert_to_local_relation.hpp"
#include "cspark/catalyst/optimizer/propagate_empty_relation.hpp"
#include "cspark/catalyst/analysis/update_attribute_nullability.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/current_context.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected, message);
}
auto attribute(std::string name, d::LogicalType type = d::LogicalType::INTEGER, bool nullable = true) {
    return std::make_shared<AttributeReference>(std::move(name), std::move(type), nullable);
}
auto alias(Expr e, std::string name = "value") { return std::make_shared<Alias>(std::move(e), std::move(name)); }
std::shared_ptr<const LocalRelationData> sql_data(const std::shared_ptr<d::Connection> &connection, const std::string &sql) {
    auto result = connection->Query(sql); if (result->HasError()) throw std::runtime_error(result->GetError());
    const auto types = result->GetTypes();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (auto &chunk : chunks) refs.push_back(*chunk);
    return cspark::catalyst_local_relation_data(std::make_shared<cspark::NativeLocalRelationData>(connection, types, refs));
}
void equals_sql(const std::shared_ptr<d::Connection> &connection, const std::shared_ptr<const LocalRelation> &relation, const std::string &sql, const char *message) {
    check(relation && relation->data() && relation->data()->equals(*sql_data(connection, sql)), message);
}
class LocalBatch final : public RuleExecutor<LogicalPlan> {
public:
    explicit LocalBatch(std::shared_ptr<const LocalRelationEvaluator> evaluator) : evaluator_(std::move(evaluator)) {}
protected:
    std::string name() const override { return "LocalRelationSourceBatchFixture"; }
    std::vector<Batch> batches() const override {
        return {{"LocalRelation", fixed_point(100), {std::make_shared<ConvertToLocalRelation>(evaluator_),
            std::make_shared<PropagateEmptyRelation>(), std::make_shared<UpdateAttributeNullability>()}}};
    }
    RuleExecutorSettings settings() const override { RuleExecutorSettings s; s.testing = true; return s; }
private:
    const std::shared_ptr<const LocalRelationEvaluator> evaluator_;
};
class NullEvaluator final : public LocalRelationEvaluator {
public:
    std::shared_ptr<const LocalRelationData> project(const Project &, const LocalRelation &) const override { return {}; }
    std::shared_ptr<const LocalRelationData> filter(const Filter &, const LocalRelation &) const override { return {}; }
    std::shared_ptr<const LocalRelationData> limit(const LocalRelation &, int32_t) const override { return {}; }
};
class UnknownData final : public LocalRelationData {
public:
    uint64_t row_count() const override { return 1; }
    const d::vector<d::LogicalType> &types() const override { return types_; }
    bool equals(const LocalRelationData &other) const override { return this == &other; }
private:
    const d::vector<d::LogicalType> types_{d::LogicalType::INTEGER};
};
// Metadata-only probe for the source conflict-OR branch. A real SQL Join
// correctly rejects duplicate output identities before reaching that branch.
class NullableConflictProbe final : public BinaryNode {
public:
    NullableConflictProbe(Plan left, Plan right, AttributePtr reference) : BinaryNode(std::move(left), std::move(right)), reference_(std::move(reference)) {}
    const auto &reference() const { return reference_; }
    Attributes output() const override { auto result = left()->output(); const auto other = right()->output(); result.insert(result.end(), other.begin(), other.end()); return result; }
    std::string node_name() const override { return "NullableConflictProbe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {reference_}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto reference = std::dynamic_pointer_cast<const Attribute>(expressions.at(0));
        if (!reference) throw std::logic_error("nullable probe lost Attribute");
        return std::make_shared<NullableConflictProbe>(left(), right(), reference);
    }
    Ptr copy_with_children(Children children) const override { return std::make_shared<NullableConflictProbe>(children.at(0), children.at(1), reference_); }
    bool same_parameters(const LogicalPlan &other) const override {
        return reference_->fast_equals(*static_cast<const NullableConflictProbe &>(other).reference_);
    }
    size_t parameter_hash() const override { return reference_->hash_code(); }
private:
    const AttributePtr reference_;
};
void conversion(const std::shared_ptr<d::Connection> &connection, const std::shared_ptr<const LocalRelationEvaluator> &evaluator) {
    ConvertToLocalRelation rule(evaluator); LocalBatch batch(evaluator);
    check(rule.rule_name() == "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation", "source conversion rule identity");
    auto a = attribute("a"), b = attribute("b");
    const std::string original_sql = "SELECT * FROM (VALUES (1,2),(NULL::INTEGER,3),(4,NULL::INTEGER),(1,2)) t(a,b)";
    auto data = sql_data(connection, original_sql);
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b}, data);
    auto reordered = std::make_shared<Project>(Project::ProjectList{alias(b, "b1"), alias(a, "a1"), alias(b, "again")}, input);
    auto converted = std::dynamic_pointer_cast<const LocalRelation>(rule.apply(reordered));
    check(converted && converted->output()[0]->expr_id() == reordered->output()[0]->expr_id() && converted->output()[2]->name() == "again", "projection output identity and names retained");
    equals_sql(connection, converted, "SELECT b,a,b FROM (VALUES (1,2),(NULL::INTEGER,3),(4,NULL::INTEGER),(1,2)) t(a,b)", "native projection preserves order, duplicates and NULL");
    cspark::CatalystExpressionCompiler compiler(*connection, AttributeSeq({a, b}));
    auto structure = compiler.bind_named_struct(std::make_shared<CreateNamedStruct>(Expression::Children{std::make_shared<Literal>(d::Value("a1")), a}));
    auto nested = std::make_shared<Project>(Project::ProjectList{alias(structure, "record")}, input);
    equals_sql(connection, std::dynamic_pointer_cast<const LocalRelation>(rule.apply(nested)),
        "SELECT struct_pack(a1 := a) FROM (VALUES (1,2),(NULL::INTEGER,3),(4,NULL::INTEGER),(1,2)) t(a,b)", "native reusable struct output snapshots each input row");
    check(input->data() == data && data->equals(*sql_data(connection, original_sql)), "folding never overwrites original immutable LocalRelation data");
    for (const auto &predicate : Expression::Children{Literal::true_literal(), Literal::false_literal(), std::make_shared<Literal>(d::Value(d::LogicalType::BOOLEAN)), std::make_shared<IsNotNull>(a)}) {
        auto filtered = std::dynamic_pointer_cast<const LocalRelation>(rule.apply(std::make_shared<Filter>(predicate, input)));
        const bool constant = dynamic_cast<const Literal *>(predicate.get()) != nullptr;
        const auto literal = std::dynamic_pointer_cast<const Literal>(predicate);
        const bool true_literal = literal && !literal->value().IsNull() && literal->value().GetValue<bool>();
        const auto expected = constant ? (true_literal ? original_sql : "SELECT 1::INTEGER a,2::INTEGER b WHERE false") :
            "SELECT * FROM (VALUES (1,2),(4,NULL::INTEGER),(1,2)) t(a,b)";
        equals_sql(connection, filtered, expected, "native filter follows SQL TRUE/FALSE/NULL selection");
    }
    auto condition = std::make_shared<IsNotNull>(a);
    auto chained = std::make_shared<Project>(Project::ProjectList{alias(b, "b1")}, std::make_shared<Filter>(condition, input));
    equals_sql(connection, std::dynamic_pointer_cast<const LocalRelation>(batch.execute(chained)),
        "SELECT b FROM (VALUES (1,2),(4,NULL::INTEGER),(1,2)) t(a,b)", "fixed-point source LocalRelation batch closes Filter then Project");
    auto empty = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto empty_result = std::dynamic_pointer_cast<const LocalRelation>(rule.apply(std::make_shared<Project>(Project::ProjectList{a}, empty)));
    check(empty_result && empty_result->data() && empty_result->data()->row_count() == 0, "default empty data converts without inventing rows");
    auto zero_columns = std::dynamic_pointer_cast<const LocalRelation>(rule.apply(std::make_shared<Project>(Project::ProjectList{}, input)));
    check(zero_columns && zero_columns->output().empty() && zero_columns->data()->row_count() == data->row_count(), "zero-column projection preserves row multiplicity");
    auto unevaluable = std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<CurrentCatalog>())}, input);
    check(rule.apply(unevaluable) == unevaluable, "source Unevaluable guard preserves unfinalized expression");
    auto scalar = std::make_shared<ScalarSubquery>(std::make_shared<Project>(Project::ProjectList{a}, input));
    auto held = std::make_shared<Project>(Project::ProjectList{alias(scalar)}, std::make_shared<OneRowRelation>());
    check(rule.apply(held) == held && scalar->plan()->children()[0] == input, "ordinary conversion does not enter held plans");
    auto one_row = std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<Literal>(d::Value::INTEGER(1)))}, std::make_shared<OneRowRelation>());
    check(rule.apply(one_row) == one_row, "conversion never gathers non-LocalRelation input");
    auto text = attribute("text", d::LogicalType::VARCHAR);
    auto invalid = std::make_shared<LocalRelation>(LogicalPlan::Attributes{text}, sql_data(connection, "SELECT * FROM (VALUES ('1'),('bad')) t(text)"));
    auto cast = cspark::CatalystExpressionCompiler(*connection, AttributeSeq({text})).bind_cast(std::make_shared<Cast>(text, d::LogicalType::INTEGER));
    auto invalid_project = std::make_shared<Project>(Project::ProjectList{alias(cast)}, invalid);
    rejects([&] { rule.apply(invalid_project); }, "native conversion error is not silently hidden as optimization inapplicable");
    rejects([&] { ConvertToLocalRelation({}); }, "missing native evaluator rejected");
    rejects([&] { rule.apply({}); }, "null conversion plan rejected");
    rejects([&] { ConvertToLocalRelation(std::make_shared<NullEvaluator>()).apply(reordered); }, "missing evaluator data cannot silently become empty relation");
    auto unknown = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}, std::make_shared<UnknownData>());
    rejects([&] { rule.apply(std::make_shared<Project>(Project::ProjectList{a}, unknown)); }, "unknown native data provider explicitly rejected");
}
void limits(const std::shared_ptr<d::Connection> &connection, const std::shared_ptr<const LocalRelationEvaluator> &evaluator) {
    ConvertToLocalRelation rule(evaluator); auto a = attribute("a", d::LogicalType::INTEGER, false);
    auto data = sql_data(connection, "SELECT i::INTEGER a FROM range(5000) t(i) ORDER BY i");
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}, data, true);
    for (int count : {0, 1, 2051, 6000}) {
        auto plan = Limit::apply(std::make_shared<Literal>(d::Value::INTEGER(count)), input);
        auto converted = std::dynamic_pointer_cast<const LocalRelation>(rule.apply(plan));
        check(converted && converted->is_streaming() && converted->output()[0] == a, "source limit retains streaming flag and output attribute");
        equals_sql(connection, converted, "SELECT i::INTEGER a FROM range(5000) t(i) ORDER BY i LIMIT " + std::to_string(count), "native limit keeps exact ordered prefix across chunks");
    }
    auto native = cspark::native_local_relation_data(*data); size_t callbacks = 0;
    native->for_each_chunk([&](const d::DataChunk &) { ++callbacks; }, d::idx_t(0));
    check(callbacks == 0, "zero-row native prefix performs no scan callback");
    native->for_each_chunk([&](const d::DataChunk &) { ++callbacks; }, d::idx_t(1));
    check(callbacks == 1, "one-row native prefix scans only its first batch");
}
void nullability() {
    UpdateAttributeNullability rule;
    check(rule.rule_name() == "org.apache.spark.sql.catalyst.analysis.UpdateAttributeNullability", "source nullable rule identity");
    auto a = attribute("a", d::LogicalType::INTEGER, false), b = attribute("b", d::LogicalType::INTEGER, false);
    auto left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}); auto right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    auto join = std::make_shared<Join>(left, right, std::make_shared<LeftOuter>(), Literal::true_literal());
    auto original = std::make_shared<Project>(Project::ProjectList{a, b}, join);
    auto updated = std::dynamic_pointer_cast<const Project>(rule.apply(original));
    check(updated && !updated->output()[0]->nullable() && updated->output()[1]->nullable() && updated->output()[1]->expr_id() == b->expr_id(), "outer Join nullable output repairs stale non-null reference");
    check(!b->nullable() && original->project_list()[1] == b, "nullable rewrite does not mutate original attributes");
    const auto nested_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto facts = TypeAnnotations::collection(nested_type, false, TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    auto nested = std::make_shared<AttributeReference>("nested", nested_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    auto nullable = nested->with_nullability(true);
    auto nested_input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{nullable});
    auto nested_project = std::make_shared<Project>(Project::ProjectList{nested}, nested_input);
    auto nested_result = std::dynamic_pointer_cast<const Project>(rule.apply(nested_project));
    check(nested_result->output()[0]->nullable() && nested_result->output()[0]->data_type().EqualsIncludingCollation(nested_type) &&
        same_type_annotations(nested_result->output()[0]->type_annotations(), facts), "NULL fix preserves native nested type and annotations");
    auto shared = a->with_nullability(true);
    auto conflict = std::make_shared<NullableConflictProbe>(left, std::make_shared<LocalRelation>(LogicalPlan::Attributes{shared}), a);
    auto conflict_result = std::dynamic_pointer_cast<const NullableConflictProbe>(rule.apply(conflict));
    check(conflict_result && conflict_result->reference()->nullable(), "duplicate full ExprId conflicts use nullable OR");
    auto process = a->expr_id().process_id; process[0] ^= 1;
    auto foreign = std::make_shared<AttributeReference>("foreign", d::LogicalType::INTEGER, true, Metadata{}, ExprId(a->expr_id().id, process));
    auto isolated = std::make_shared<NullableConflictProbe>(left, std::make_shared<LocalRelation>(LogicalPlan::Attributes{foreign}), a);
    auto isolated_result = std::dynamic_pointer_cast<const NullableConflictProbe>(rule.apply(isolated));
    check(isolated_result && !isolated_result->reference()->nullable(), "same numeric ID from different process is not merged");
    check(rule.apply(left) == left, "leaf nullability remains owned by leaf schema");
    auto unresolved = std::make_shared<Project>(Project::ProjectList{UnresolvedAttribute::quoted("unknown")}, join);
    check(rule.apply(unresolved) == unresolved, "unresolved plan explicitly skipped");
    auto analyzed = std::make_shared<Project>(Project::ProjectList{a, b}, join); analyzed->set_analyzed();
    check(rule.apply(analyzed) == analyzed && !analyzed->output()[1]->nullable(), "source analyzed subtree skip retained");
    auto held_scalar = std::make_shared<ScalarSubquery>(std::make_shared<Project>(Project::ProjectList{b}, join));
    auto held = std::make_shared<Project>(Project::ProjectList{alias(held_scalar)}, std::make_shared<OneRowRelation>());
    check(rule.apply(held) == held && !held_scalar->plan()->output()[0]->nullable(), "nullable rule does not cross held subquery boundary");
    rejects([&] { rule.apply({}); }, "null nullable plan rejected");
}
}
int main() {
    try {
        d::DuckDB database(nullptr); auto connection = std::make_shared<d::Connection>(database);
        auto evaluator = std::make_shared<cspark::NativeLocalRelationEvaluator>(connection);
        conversion(connection, evaluator); limits(connection, evaluator); nullability();
        std::cout << "LocalRelation conversion and nullable contracts passed with native batches\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
