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
#include "lemo/catalyst/optimizer/convert_to_local_relation.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/analysis/update_attribute_nullability.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/current_context.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/planning_heap.hpp"
#include <duckdb/common/exception.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast_node(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error=std::invalid_argument, class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const Error &) { rejected = true; }
    check(rejected, message);
}
auto attribute(std::string name, d::LogicalType type = d::LogicalType::INTEGER, bool nullable = true) {
    return make<AttributeReference>(std::move(name), std::move(type), nullable);
}
auto alias(Expr e, std::string name = "value") { return make<Alias>(std::move(e), std::move(name)); }
PlanningBorrow<const LocalRelationData> sql_data(lemo::NativePlanningConnection lease, const std::string &sql) {
    auto connection=lease.get();auto result = connection->Query(sql); if (result->HasError()) throw std::runtime_error(result->GetError());
    const auto types = result->GetTypes();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (auto &chunk : chunks) refs.push_back(*chunk);
    return lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(lease, types, refs));
}
void equals_sql(lemo::NativePlanningConnection lease, const PlanningBorrow<const LocalRelation> &relation, const std::string &sql, const char *message) {
    check(relation && relation->data() && relation->data()->equals(*sql_data(lease, sql)), message);
}
class LocalBatch final : public RuleExecutor<LogicalPlan> {
    struct GCArgs {std::tuple<cppgc::Member<const LocalRelationEvaluator>> fields;};friend struct NodeFactory<LocalBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const LocalRelationEvaluator> evaluator) {return {{access.member(evaluator)}};}
public:
    LocalBatch(PlanningOwnerAccess &access,GCArgs &&args) noexcept : RuleExecutor(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {RuleExecutor::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override {return "LocalRelationSourceBatchFixture";}
    std::vector<Batch> batches() const override {auto access=CurrentAccess::get();return {{"LocalRelation",fixed_point(100),{make<ConvertToLocalRelation>(access.local(fields_.get<0>())),make<PropagateEmptyRelation>(),make<UpdateAttributeNullability>()}}};}
    RuleExecutorSettings settings() const override {RuleExecutorSettings s;s.testing=true;return s;}
private:PlanningFields<cppgc::Member<const LocalRelationEvaluator>> fields_;
};
class NullEvaluator final : public LocalRelationEvaluator {
    struct GCArgs {};friend struct NodeFactory<NullEvaluator>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:
    NullEvaluator(PlanningOwnerAccess &access,GCArgs &&) noexcept : LocalRelationEvaluator(access) {}
    PlanningBorrow<const LocalRelationData> project(const Project &,const LocalRelation &) const override {return {};}
    PlanningBorrow<const LocalRelationData> filter(const Filter &,const LocalRelation &) const override {return {};}
    PlanningBorrow<const LocalRelationData> limit(const LocalRelation &,int32_t) const override {return {};}
};
class UnknownData final : public LocalRelationData {
    struct GCArgs {};friend struct NodeFactory<UnknownData>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:
    UnknownData(PlanningOwnerAccess &access,GCArgs &&) noexcept : LocalRelationData(access) {}
    uint64_t row_count() const override {return 1;}
    const d::vector<d::LogicalType> &types() const override {static const d::vector<d::LogicalType> types{d::LogicalType::INTEGER};return types;}
    bool equals(const LocalRelationData &other) const override {return this==&other;}
};
// Metadata-only probe for the source conflict-OR branch. A real SQL Join
// correctly rejects duplicate output identities before reaching that branch.
class NullableConflictProbe final : public BinaryNode {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const Attribute>> fields;};friend struct NodeFactory<NullableConflictProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,Plan left,Plan right,AttributePtr reference) {return {capture_origin(),prepare_children(access,Children{left,right}),{access.member(reference)}};}
public:
    NullableConflictProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : BinaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {BinaryNode::Trace(v);fields_.Trace(v);}
    AttributePtr reference() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    Attributes output() const override { auto result = left()->output(); const auto other = right()->output(); result.insert(result.end(), other.begin(), other.end()); return result; }
    std::string node_name() const override { return "NullableConflictProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {reference()}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto reference = cast_node<const Attribute>(expressions.at(0));
        if (!reference) throw std::logic_error("nullable probe lost Attribute");
        return make<NullableConflictProbe>(left(), right(), reference);
    }
    Ptr copy_with_children(Children children) const override { return make<NullableConflictProbe>(children.at(0), children.at(1), reference()); }
    bool same_parameters(const LogicalPlan &other) const override {
        return reference()->fast_equals(*static_cast<const NullableConflictProbe &>(other).reference());
    }
    size_t parameter_hash() const override { return reference()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const Attribute>> fields_;
};
void conversion(lemo::NativePlanningConnection lease, const PlanningBorrow<const LocalRelationEvaluator> &evaluator) {
    auto connection=lease.get();auto rule=make<ConvertToLocalRelation>(evaluator);auto batch=make<LocalBatch>(evaluator);
    check(rule->rule_name() == "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation", "source conversion rule identity");
    auto a = attribute("a"), b = attribute("b");
    const std::string original_sql = "SELECT * FROM (VALUES (1,2),(NULL::INTEGER,3),(4,NULL::INTEGER),(1,2)) t(a,b)";
    auto data = sql_data(lease, original_sql);
    auto input = make<LocalRelation>(LogicalPlan::Attributes{a, b}, data);
    auto reordered = make<Project>(Project::ProjectList{alias(b, "b1"), alias(a, "a1"), alias(b, "again")}, input);
    auto converted = cast_node<const LocalRelation>(rule->apply(reordered));
    check(converted && converted->output().at(0)->expr_id() == reordered->output().at(0)->expr_id() && converted->output().at(2)->name() == "again", "projection output identity and names retained");
    equals_sql(lease, converted, "SELECT b,a,b FROM (VALUES (1,2),(NULL::INTEGER,3),(4,NULL::INTEGER),(1,2)) t(a,b)", "native projection preserves order, duplicates and NULL");
    lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({a, b}));
    auto structure = compiler.bind_named_struct(make<CreateNamedStruct>(Expression::Children{make<Literal>(d::Value("a1")), a}));
    auto nested = make<Project>(Project::ProjectList{alias(structure, "record")}, input);
    equals_sql(lease, cast_node<const LocalRelation>(rule->apply(nested)),
        "SELECT struct_pack(a1 := a) FROM (VALUES (1,2),(NULL::INTEGER,3),(4,NULL::INTEGER),(1,2)) t(a,b)", "native reusable struct output snapshots each input row");
    check(input->data() == data && data->equals(*sql_data(lease, original_sql)), "folding never overwrites original immutable LocalRelation data");
    for (const auto &predicate : Expression::Children{Literal::true_literal(), Literal::false_literal(), make<Literal>(d::Value(d::LogicalType::BOOLEAN)), make<IsNotNull>(a)}) {
        auto filtered = cast_node<const LocalRelation>(rule->apply(make<Filter>(predicate, input)));
        const bool constant = dynamic_cast<const Literal *>(predicate.operator->()) != nullptr;
        const auto literal = cast_node<const Literal>(predicate);
        const bool true_literal = literal && !literal->value().IsNull() && literal->value().GetValue<bool>();
        const auto expected = constant ? (true_literal ? original_sql : "SELECT 1::INTEGER a,2::INTEGER b WHERE false") :
            "SELECT * FROM (VALUES (1,2),(4,NULL::INTEGER),(1,2)) t(a,b)";
        equals_sql(lease, filtered, expected, "native filter follows SQL TRUE/FALSE/NULL selection");
    }
    auto condition = make<IsNotNull>(a);
    auto chained = make<Project>(Project::ProjectList{alias(b, "b1")}, make<Filter>(condition, input));
    equals_sql(lease, cast_node<const LocalRelation>(batch->execute(chained)),
        "SELECT b FROM (VALUES (1,2),(4,NULL::INTEGER),(1,2)) t(a,b)", "fixed-point source LocalRelation batch closes Filter then Project");
    auto empty = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto empty_result = cast_node<const LocalRelation>(rule->apply(make<Project>(Project::ProjectList{a}, empty)));
    check(empty_result && empty_result->data() && empty_result->data()->row_count() == 0, "default empty data converts without inventing rows");
    auto zero_columns = cast_node<const LocalRelation>(rule->apply(make<Project>(Project::ProjectList{}, input)));
    check(zero_columns && zero_columns->output().empty() && zero_columns->data()->row_count() == data->row_count(), "zero-column projection preserves row multiplicity");
    auto bounded = make<ConvertToLocalRelation>(evaluator, false);
    auto zero_project = make<Project>(Project::ProjectList{}, input);
    check(bounded->apply(zero_project) == zero_project,
        "declined nonempty zero-column materialization preserves the original legal Project");
    auto empty_zero = cast_node<const LocalRelation>(bounded->apply(make<Project>(Project::ProjectList{}, empty)));
    check(empty_zero && empty_zero->output().empty() && empty_zero->data()->row_count() == 0,
        "materialization qualification must still admit empty zero-column results");
    auto filtered_zero = make<Filter>(Literal::true_literal(), zero_columns);
    check(bounded->apply(filtered_zero) == filtered_zero,
        "the materialized result qualification applies to Filter as well as Project");
    auto eliminated_zero = cast_node<const LocalRelation>(bounded->apply(make<Filter>(Literal::false_literal(), zero_columns)));
    check(eliminated_zero && eliminated_zero->output().empty() && eliminated_zero->data()->row_count() == 0,
        "filtering a zero-column row bag to empty remains materializable");
    auto unevaluable = make<Project>(Project::ProjectList{alias(make<CurrentCatalog>())}, input);
    check(rule->apply(unevaluable) == unevaluable, "source Unevaluable guard preserves unfinalized expression");
    auto scalar = make<ScalarSubquery>(make<Project>(Project::ProjectList{a}, input));
    auto held = make<Project>(Project::ProjectList{alias(scalar)}, make<OneRowRelation>());
    check(rule->apply(held) == held && scalar->plan()->children()[0] == input, "ordinary conversion does not enter held plans");
    auto one_row = make<Project>(Project::ProjectList{alias(make<Literal>(d::Value::INTEGER(1)))}, make<OneRowRelation>());
    check(rule->apply(one_row) == one_row, "conversion never gathers non-LocalRelation input");
    auto text = attribute("text", d::LogicalType::VARCHAR);
    auto invalid = make<LocalRelation>(LogicalPlan::Attributes{text}, sql_data(lease, "SELECT * FROM (VALUES ('1'),('bad')) t(text)"));
    auto cast = lemo::CatalystExpressionCompiler(*connection, AttributeSeq({text})).bind_cast(make<Cast>(text, d::LogicalType::INTEGER));
    auto invalid_project = make<Project>(Project::ProjectList{alias(cast)}, invalid);
    check(rule->apply(invalid_project)==invalid_project,"failed speculative conversion preserves the original Project");
    rejects<d::Exception>([&] { evaluator->project(*invalid_project,*invalid); }, "strict projection preserves native conversion errors");
    rejects([&] { make<ConvertToLocalRelation>(PlanningBorrow<const LocalRelationEvaluator>{}); }, "missing native evaluator rejected");
    rejects([&] { rule->apply({}); }, "null conversion plan rejected");
    rejects<std::logic_error>([&] { make<ConvertToLocalRelation>(make<NullEvaluator>())->apply(reordered); }, "missing evaluator data cannot silently become empty relation");
    auto unknown = make<LocalRelation>(LogicalPlan::Attributes{a}, make<UnknownData>());
    rejects([&] { rule->apply(make<Project>(Project::ProjectList{a}, unknown)); }, "unknown native data provider explicitly rejected");
}
void limits(lemo::NativePlanningConnection lease, const PlanningBorrow<const LocalRelationEvaluator> &evaluator) {
    auto connection=lease.get();auto rule=make<ConvertToLocalRelation>(evaluator); auto a = attribute("a", d::LogicalType::INTEGER, false);
    auto data = sql_data(lease, "SELECT i::INTEGER a FROM range(5000) t(i) ORDER BY i");
    auto input = make<LocalRelation>(LogicalPlan::Attributes{a}, data, true);
    for (int count : {0, 1, 2051, 6000}) {
        auto plan = Limit::apply(make<Literal>(d::Value::INTEGER(count)), input);
        auto converted = cast_node<const LocalRelation>(rule->apply(plan));
        check(converted && converted->is_streaming() && converted->output().at(0) == a, "source limit retains streaming flag and output attribute");
        equals_sql(lease, converted, "SELECT i::INTEGER a FROM range(5000) t(i) ORDER BY i LIMIT " + std::to_string(count), "native limit keeps exact ordered prefix across chunks");
    }
    auto native = lemo::native_local_relation_data(*data); size_t callbacks = 0;
    native->for_each_chunk([&](const d::DataChunk &) { ++callbacks; }, d::idx_t(0));
    check(callbacks == 0, "zero-row native prefix performs no scan callback");
    native->for_each_chunk([&](const d::DataChunk &) { ++callbacks; }, d::idx_t(1));
    check(callbacks == 1, "one-row native prefix scans only its first batch");
}
void nullability() {
    auto rule=make<UpdateAttributeNullability>();
    check(rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.UpdateAttributeNullability", "source nullable rule identity");
    auto a = attribute("a", d::LogicalType::INTEGER, false), b = attribute("b", d::LogicalType::INTEGER, false);
    auto left = make<LocalRelation>(LogicalPlan::Attributes{a}); auto right = make<LocalRelation>(LogicalPlan::Attributes{b});
    auto join = make<Join>(left, right, make<LeftOuter>(), Literal::true_literal());
    auto original = make<Project>(Project::ProjectList{a, b}, join);
    auto updated = cast_node<const Project>(rule->apply(original));
    check(updated && !updated->output().at(0)->nullable() && updated->output().at(1)->nullable() && updated->output().at(1)->expr_id() == b->expr_id(), "outer Join nullable output repairs stale non-null reference");
    check(!b->nullable() && original->project_list()[1] == b, "nullable rewrite does not mutate original attributes");
    const auto nested_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto facts = TypeAnnotations::collection(nested_type, false, TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    auto nested = make<AttributeReference>("nested", nested_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    auto nullable = nested->with_nullability(true);
    auto nested_input = make<LocalRelation>(LogicalPlan::Attributes{nullable});
    auto nested_project = make<Project>(Project::ProjectList{nested}, nested_input);
    auto nested_result = cast_node<const Project>(rule->apply(nested_project));
    check(nested_result->output().at(0)->nullable() && nested_result->output().at(0)->data_type().EqualsIncludingCollation(nested_type) &&
        same_type_annotations(nested_result->output().at(0)->type_annotations(), facts), "NULL fix preserves native nested type and annotations");
    auto shared = a->with_nullability(true);
    auto conflict = make<NullableConflictProbe>(left, make<LocalRelation>(LogicalPlan::Attributes{shared}), a);
    auto conflict_result = cast_node<const NullableConflictProbe>(rule->apply(conflict));
    check(conflict_result && conflict_result->reference()->nullable(), "duplicate full ExprId conflicts use nullable OR");
    auto process = a->expr_id().process_id; process[0] ^= 1;
    auto foreign = make<AttributeReference>("foreign", d::LogicalType::INTEGER, true, Metadata{}, ExprId(a->expr_id().id, process));
    auto isolated = make<NullableConflictProbe>(left, make<LocalRelation>(LogicalPlan::Attributes{foreign}), a);
    auto isolated_result = cast_node<const NullableConflictProbe>(rule->apply(isolated));
    check(isolated_result && !isolated_result->reference()->nullable(), "same numeric ID from different process is not merged");
    check(rule->apply(left) == left, "leaf nullability remains owned by leaf schema");
    auto unresolved = make<Project>(Project::ProjectList{UnresolvedAttribute::quoted("unknown")}, join);
    check(rule->apply(unresolved) == unresolved, "unresolved plan explicitly skipped");
    auto analyzed = make<Project>(Project::ProjectList{a, b}, join); analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed && !analyzed->output().at(1)->nullable(), "source analyzed subtree skip retained");
    auto held_scalar = make<ScalarSubquery>(make<Project>(Project::ProjectList{b}, join));
    auto held = make<Project>(Project::ProjectList{alias(held_scalar)}, make<OneRowRelation>());
    check(rule->apply(held) == held && !held_scalar->plan()->output().at(0)->nullable(), "nullable rule does not cross held subquery boundary");
    rejects([&] { rule->apply({}); }, "null nullable plan rejected");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto evaluator=make<lemo::NativeLocalRelationEvaluator>(lease);
        scenario(lease, evaluator);
    });
}
} // namespace

TEST(LocalRelationOptimizer, Conversion) {
    with_fixture([](auto &lease, auto &evaluator) { conversion(lease,evaluator); });
}

TEST(LocalRelationOptimizer, Limits) {
    with_fixture([](auto &lease, auto &evaluator) { limits(lease,evaluator); });
}

TEST(LocalRelationOptimizer, Nullability) {
    with_fixture([](auto &, auto &) { nullability(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
