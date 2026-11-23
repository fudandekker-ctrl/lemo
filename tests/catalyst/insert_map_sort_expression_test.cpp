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
#include "cspark/catalyst/optimizer/insert_map_sort_expression.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include "cspark/native_planning/catalyst_map.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected, message);
}
// Structural fixtures only. These are deliberately not executable MapSort or
// MapFromArrays implementations and do not establish native MAP semantics.
class SortMarker final : public UnaryExpression {
public:
    explicit SortMarker(Expr child) : UnaryExpression(std::move(child)) {}
    d::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    std::string node_name() const override { return "SourceMapSortMarker"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<SortMarker>(children.at(0)); }
};
class FromArraysMarker final : public BinaryExpression {
public:
    FromArraysMarker(Expr keys, Expr values) : BinaryExpression(std::move(keys), std::move(values)) {}
    d::LogicalType data_type() const override {
        return d::LogicalType::MAP(d::ListType::GetChildType(left()->data_type()), d::ListType::GetChildType(right()->data_type()));
    }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::native_empty(data_type()); }
    std::string node_name() const override { return "SourceMapFromArraysMarker"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<FromArraysMarker>(children.at(0), children.at(1)); }
};
bool contains_map(const d::LogicalType &type) {
    switch (type.id()) {
    case d::LogicalTypeId::MAP: return true;
    case d::LogicalTypeId::LIST: return contains_map(d::ListType::GetChildType(type));
    case d::LogicalTypeId::ARRAY: return contains_map(d::ArrayType::GetChildType(type));
    case d::LogicalTypeId::STRUCT:
    case d::LogicalTypeId::TUPLE:
        for (d::idx_t i = 0; i < d::StructType::GetChildCount(type); ++i)
            if (contains_map(d::StructType::GetChildType(type, i))) return true;
        return false;
    default: return false;
    }
}
class SourceUnorderedPolicyFixture final : public MapSortBackend {
public:
    bool requires_map_sort(const AnnotatedType &type) const override { return contains_map(type.native_type); }
    Expr map_sort(Expr expression) const override { return std::make_shared<SortMarker>(std::move(expression)); }
    Expr map_from_arrays(Expr keys, Expr values) const override { return std::make_shared<FromArraysMarker>(std::move(keys), std::move(values)); }
    Expr create_struct(Expression::Children pairs) const override {
        // Supply only native shape/name facts to the existing permanent node;
        // there is no evaluator in this fixture or in its logical plan.
        NativeNamedStructBinding binding;
        d::child_list_t<d::LogicalType> fields;
        for (size_t i = 0; i < pairs.size(); i += 2) {
            const auto literal = std::dynamic_pointer_cast<const Literal>(pairs[i]);
            check(bool(literal), "recursive struct uses literal field names");
            const auto name = literal->value().GetValue<std::string>();
            binding.name_expressions.push_back(pairs[i]);
            binding.names.push_back(name);
            binding.value_types.push_back(pairs[i + 1]->data_type());
            fields.emplace_back(d::Identifier(name), pairs[i + 1]->data_type());
        }
        binding.result_type = d::LogicalType::STRUCT(std::move(fields));
        return std::make_shared<CreateNamedStruct>(std::move(pairs), std::move(binding));
    }
};
class OrderedPolicyFixture final : public MapSortBackend {
public:
    bool requires_map_sort(const AnnotatedType &) const override { ++decisions; return false; }
    Expr map_sort(Expr) const override { ++constructions; throw std::logic_error("ordered domain must not sort"); }
    Expr map_from_arrays(Expr, Expr) const override { ++constructions; throw std::logic_error("ordered domain must not rebuild map"); }
    Expr create_struct(Expression::Children) const override { ++constructions; throw std::logic_error("ordered domain must not rebuild struct"); }
    mutable size_t decisions = 0, constructions = 0;
};
class UnknownPolicyFixture final : public MapSortBackend {
public:
    bool requires_map_sort(const AnnotatedType &) const override { throw std::invalid_argument("unqualified MAP comparison domain"); }
    Expr map_sort(Expr) const override { throw std::logic_error("unreachable"); }
    Expr map_from_arrays(Expr, Expr) const override { throw std::logic_error("unreachable"); }
    Expr create_struct(Expression::Children) const override { throw std::logic_error("unreachable"); }
};
class Hint final : public AggregateHint {};
auto map_type() { return d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER); }
auto attribute(const d::LogicalType &type, bool nullable = true) {
    return std::make_shared<AttributeReference>("key", type, nullable);
}
void grouping_contracts(const std::shared_ptr<const MapSortBackend> &backend) {
    InsertMapSortInGroupingExpressions rule(backend);
    check(rule.rule_name() == "org.apache.spark.sql.catalyst.optimizer.InsertMapSortInGroupingExpressions", "source grouping rule name");
    auto key = attribute(map_type());
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
    auto renamed = key->with_name("same_key");
    auto nested = std::make_shared<Alias>(std::make_shared<IsNull>(key), "null_test");
    auto hint = std::make_shared<Hint>();
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{key, renamed}, Aggregate::AggregateList{key, nested}, input, hint);
    auto host = std::make_shared<Project>(Project::ProjectList{key, nested->to_attribute()}, aggregate);
    auto result = std::dynamic_pointer_cast<const Project>(rule.apply(host));
    auto rewritten = std::dynamic_pointer_cast<const Aggregate>(result->child());
    auto projected = std::dynamic_pointer_cast<const Project>(rewritten->child());
    check(projected && projected->child() == input && projected->project_list().size() == 2, "one canonical grouping alias appended to original child output");
    auto sorted_alias = std::dynamic_pointer_cast<const Alias>(projected->project_list().back());
    auto sort = std::dynamic_pointer_cast<const SortMarker>(sorted_alias->child());
    check(sort && sort->child() == key && sorted_alias->name() == "_groupingmapsort", "source grouping projection holds normalized first representative");
    auto group = std::dynamic_pointer_cast<const Attribute>(rewritten->grouping_expressions()[0]);
    auto second = std::dynamic_pointer_cast<const Attribute>(rewritten->grouping_expressions()[1]);
    check(group && second && group->expr_id() == second->expr_id() && group->expr_id() == sorted_alias->expr_id(), "canonical duplicate positions share output identity");
    auto direct = std::dynamic_pointer_cast<const Attribute>(rewritten->aggregate_expressions()[0]);
    check(direct && direct->name() == key->name() && direct->expr_id() == group->expr_id(), "top-level replaced named output restores original name");
    auto nested_output = std::dynamic_pointer_cast<const Alias>(rewritten->aggregate_expressions()[1]);
    auto test = std::dynamic_pointer_cast<const IsNull>(nested_output->child());
    auto nested_key = std::dynamic_pointer_cast<const Attribute>(test->child());
    check(nested_output->expr_id() == nested->expr_id() && nested_key && nested_key->expr_id() == group->expr_id(), "nested output references rewritten without changing enclosing Alias identity");
    check(result->output()[0]->expr_id() == direct->expr_id() && result->output()[1]->expr_id() == nested->expr_id(), "new aggregate output mapping reaches its parent Project");
    check(rewritten->hint() == hint && aggregate->child() == input && aggregate->grouping_expressions()[0] == key, "source hint retained and original plan immutable");
    auto integer = attribute(d::LogicalType::INTEGER);
    auto integers = std::make_shared<LocalRelation>(LogicalPlan::Attributes{integer});
    auto unaffected = std::make_shared<Aggregate>(Expression::Children{integer}, Aggregate::AggregateList{integer}, integers);
    check(rule.apply(unaffected) == unaffected && rule.apply(input) == input, "no MAP grouping or no Aggregate returns original plan");
}
void repartition_contracts(const std::shared_ptr<const MapSortBackend> &backend) {
    InsertMapSortInRepartitionExpressions rule(backend);
    check(rule.rule_name() == "org.apache.spark.sql.catalyst.optimizer.InsertMapSortInRepartitionExpressions", "source repartition rule name");
    auto key = attribute(map_type());
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
    auto original = std::make_shared<RepartitionByExpression>(Expression::Children{key, key->with_name("renamed")}, input, 7, std::nullopt, PartitionExpressionOptions{19});
    auto rewritten = std::dynamic_pointer_cast<const RepartitionByExpression>(rule.apply(original));
    check(rewritten && rewritten->child() == input && rewritten->output() == original->output(), "repartition rewrite retains child/output identity");
    check(rewritten->opt_num_partitions() == original->opt_num_partitions() && rewritten->opt_advisory_partition_size() == original->opt_advisory_partition_size() &&
        rewritten->partition_expression_options().num_shuffle_partitions == 19 && rewritten->num_partitions() == 7, "repartition count/advisory/options retained");
    check(std::dynamic_pointer_cast<const SortMarker>(rewritten->partition_expressions()[0]) && rewritten->partition_expressions()[0] == rewritten->partition_expressions()[1], "repartition canonical duplicates reuse same rewritten expression");
    auto advisory = std::make_shared<RepartitionByExpression>(Expression::Children{key}, input, std::nullopt, 65536, PartitionExpressionOptions{23});
    auto advisory_result = std::dynamic_pointer_cast<const RepartitionByExpression>(rule.apply(advisory));
    check(advisory_result->opt_advisory_partition_size() == 65536 && !advisory_result->opt_num_partitions() && advisory_result->num_partitions() == 23, "advisory-only repartition retains all source fields");
    auto ordinary = std::make_shared<Repartition>(3, true, input);
    check(rule.apply(ordinary) == ordinary && rule.apply(input) == input, "ordinary repartition and no-pattern plan unchanged");
}
void recursion_contracts(const MapSortBackend &backend) {
    auto map = attribute(map_type());
    check(InsertMapSortExpression::map_type_exists_recursively(map), "direct MAP predicate");
    auto nested_map = attribute(d::LogicalType::MAP(d::LogicalType::INTEGER, map_type()));
    auto outer = std::dynamic_pointer_cast<const SortMarker>(InsertMapSortExpression::insert_map_sort_recursively(nested_map, backend));
    auto rebuilt = std::dynamic_pointer_cast<const FromArraysMarker>(outer->child());
    auto keys = std::dynamic_pointer_cast<const MapKeys>(rebuilt->left());
    auto values = std::dynamic_pointer_cast<const ArrayTransform>(rebuilt->right());
    check(keys && keys->child() == nested_map && values && std::dynamic_pointer_cast<const MapValues>(values->argument()), "nested MAP values rebuilt through MapKeys/MapValues and lexical array transform");
    auto lambda = std::dynamic_pointer_cast<const LambdaFunction>(values->function());
    auto body = std::dynamic_pointer_cast<const SortMarker>(lambda->function());
    check(body && body->child() == lambda->arguments()[0], "nested MAP sort references the declared lexical variable");
    const auto structure_type = d::LogicalType::STRUCT({{"m", map_type()}, {"i", d::LogicalType::INTEGER}});
    auto structure = attribute(structure_type);
    auto guarded = std::dynamic_pointer_cast<const If>(InsertMapSortExpression::insert_map_sort_recursively(structure, backend));
    check(guarded && std::dynamic_pointer_cast<const IsNull>(guarded->predicate()) && std::dynamic_pointer_cast<const Literal>(guarded->true_value()), "nullable whole struct retains NULL guard");
    auto fields = std::dynamic_pointer_cast<const CreateNamedStruct>(guarded->false_value());
    check(fields && fields->names().size() == 2 && fields->names()[0] == "m" && fields->names()[1] == "i", "recursive struct retains names and field order");
    check(std::dynamic_pointer_cast<const SortMarker>(fields->val_exprs()[0]) && std::dynamic_pointer_cast<const GetStructField>(fields->val_exprs()[1]), "only MAP-containing field is normalized");
    auto required = InsertMapSortExpression::insert_map_sort_recursively(attribute(structure_type, false), backend);
    check(std::dynamic_pointer_cast<const CreateNamedStruct>(required) != nullptr, "non-nullable struct needs no whole-value guard");
    auto array = attribute(d::LogicalType::LIST(map_type()));
    auto transformed = std::dynamic_pointer_cast<const ArrayTransform>(InsertMapSortExpression::insert_map_sort_recursively(array, backend));
    check(transformed && transformed->argument() == array && transformed->element_variable()->nullable(), "MAP array normalized with nullable lexical element binding");
    rejects([&] { InsertMapSortExpression::insert_map_sort_recursively(attribute(d::LogicalType::ARRAY(map_type(), 2)), backend); },
        "fixed ARRAY normalization must reject rather than silently become LIST");
    auto integer = attribute(d::LogicalType::INTEGER);
    check(!InsertMapSortExpression::map_type_exists_recursively(integer) && InsertMapSortExpression::insert_map_sort_recursively(integer, backend) == integer, "non-MAP type unchanged");
}
void ordered_and_failure_contracts() {
    auto backend = std::make_shared<OrderedPolicyFixture>();
    for (const auto &type : std::vector<d::LogicalType>{map_type(), d::LogicalType::LIST(map_type()), d::LogicalType::ARRAY(map_type(), 2),
        d::LogicalType::STRUCT({{"m", map_type()}}), d::LogicalType::MAP(d::LogicalType::INTEGER, map_type())}) {
        auto key = attribute(type);
        auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
        auto aggregate = std::make_shared<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
        auto repartition = std::make_shared<RepartitionByExpression>(Expression::Children{key}, input, 4);
        check(InsertMapSortExpression::insert_map_sort_recursively(key, *backend) == key, "ordered domain preserves exact original expression including nested MAP");
        check(InsertMapSortInGroupingExpressions(backend).apply(aggregate) == aggregate, "ordered domain adds no grouping Project");
        check(InsertMapSortInRepartitionExpressions(backend).apply(repartition) == repartition, "ordered domain preserves exact repartition plan");
    }
    check(backend->decisions > 0 && backend->constructions == 0, "native semantic decision precedes every normalization constructor");
    auto unknown = std::make_shared<UnknownPolicyFixture>();
    auto key = attribute(map_type());
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = std::make_shared<RepartitionByExpression>(Expression::Children{key}, input, 4);
    rejects([&] { InsertMapSortInGroupingExpressions(unknown).apply(aggregate); }, "unknown grouping equality domain explicitly rejected");
    rejects([&] { InsertMapSortInRepartitionExpressions(unknown).apply(repartition); }, "unknown partition equality domain explicitly rejected");
    rejects([&] { InsertMapSortInGroupingExpressions({}); }, "missing grouping backend rejected");
    rejects([&] { InsertMapSortInRepartitionExpressions({}); }, "missing repartition backend rejected");
    rejects([&] { InsertMapSortInGroupingExpressions(backend).apply({}); }, "null grouping plan rejected");
    rejects([&] { InsertMapSortInRepartitionExpressions(backend).apply({}); }, "null repartition plan rejected");
}
void held_plan_contracts(const std::shared_ptr<const MapSortBackend> &backend) {
    auto key = attribute(map_type());
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = std::make_shared<RepartitionByExpression>(Expression::Children{key}, input, 4);
    for (const Plan &held : std::vector<Plan>{aggregate, repartition}) {
        auto subquery = std::make_shared<ScalarSubquery>(held);
        auto host = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(subquery, "held")}, std::make_shared<OneRowRelation>());
        check(InsertMapSortInGroupingExpressions(backend).apply(host) == host && InsertMapSortInRepartitionExpressions(backend).apply(host) == host && subquery->plan() == held,
            "ordinary source traversal leaves held subquery plans to FinishAnalysis recursion");
    }
}
}
namespace {
d::Value sql_value(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    auto chunk = result->Fetch();
    if (!chunk || chunk->size() != 1) throw std::runtime_error("native MAP fixture requires one row");
    return chunk->GetValue(0, 0);
}
void native_contracts() {
    d::DuckDB database(nullptr);
    auto connection = std::make_shared<d::Connection>(database);
    auto unordered = sql_value(*connection, "SELECT map([2,1],[20,NULL::INTEGER])");
    auto expected = sql_value(*connection, "SELECT map([1,2],[NULL::INTEGER,20])");
    auto original = std::make_shared<Literal>(unordered);
    auto sort = cspark::bind_native_map_sort(*connection, std::make_shared<MapSort>(original));
    cspark::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
    check(sort->resolved() && sort->foldable() && sort->null_intolerant(), "native sort binding facts");
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(sort), expected), "native MapSort ascending keys and NULL values");
    connection->Query("SET default_order='DESC'");
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(sort), expected), "explicit ASC independent of default order");
    for (auto value : {d::Value(unordered.type()), sql_value(*connection, "SELECT map([]::INTEGER[],[]::INTEGER[])")}) {
        auto bound = cspark::bind_native_map_sort(*connection, std::make_shared<MapSort>(std::make_shared<Literal>(value)));
        check(d::Value::NotDistinctFrom(compiler.evaluate_constant(bound), value), "native sort preserves NULL/empty MAP");
    }
    auto keys = std::make_shared<Literal>(sql_value(*connection, "SELECT [2,1]"));
    auto values = std::make_shared<Literal>(sql_value(*connection, "SELECT [20,NULL::INTEGER]"));
    auto from = cspark::bind_native_map_from_arrays(*connection, std::make_shared<MapFromArrays>(keys, values));
    check(from->resolved() && from->foldable() && d::Value::NotDistinctFrom(compiler.evaluate_constant(from), unordered), "native construction preserves input order and NULL value");
    auto null_keys = std::make_shared<Literal>(d::Value(keys->data_type()));
    auto null_from = cspark::bind_native_map_from_arrays(*connection, std::make_shared<MapFromArrays>(null_keys, values));
    check(compiler.evaluate_constant(null_from).IsNull(), "NULL LIST produces NULL MAP");
    for (const auto &sql : {"SELECT [1,1]", "SELECT [1,NULL::INTEGER]", "SELECT [1]"}) {
        auto invalid = std::make_shared<Literal>(sql_value(*connection, sql));
        auto bound = cspark::bind_native_map_from_arrays(*connection, std::make_shared<MapFromArrays>(invalid, values));
        rejects([&] { compiler.evaluate_constant(bound); }, "native map rejects duplicate/null keys and unequal lengths");
    }
    auto bad = sort->with_new_children({std::make_shared<Literal>(sql_value(*connection, "SELECT map([1::BIGINT],[2::BIGINT])"))});
    check(!bad->resolved(), "changed native map type invalidates frozen definition");
    rejects([&] { compiler.compile(bad); }, "compiler rejects stale MAP binding");
    rejects([&] { cspark::bind_native_map_sort(*connection, std::make_shared<MapSort>(std::make_shared<Literal>(sql_value(*connection, "SELECT map([1],['x'])")))); }, "unqualified explicit map ordering domain rejected");
    auto backend = std::make_shared<cspark::NativeMapSortBackend>(connection);
    auto key = attribute(unordered.type());
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = std::make_shared<RepartitionByExpression>(Expression::Children{key}, input, 7);
    check(!backend->requires_map_sort(AnnotatedType(key->data_type(), key->type_annotations())), "native ordered MAP needs no sorting");
    check(InsertMapSortInGroupingExpressions(backend).apply(aggregate) == aggregate &&
        InsertMapSortInRepartitionExpressions(backend).apply(repartition) == repartition, "real native semantics adds no Project or partition key sort");
    auto alias_type = unordered.type().WithAlias("opaque_map");
    rejects([&] { backend->requires_map_sort(AnnotatedType(alias_type)); }, "opaque native MAP explicitly rejected");
    std::shared_ptr<const MapSort> exported;
    {
        d::DuckDB producer(nullptr); d::Connection producer_connection(producer);
        exported = cspark::bind_native_map_sort(producer_connection, std::make_shared<MapSort>(original));
    }
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(exported), expected), "native MAP program restored after independent producer destruction");
}
}
int main() {
    try {
        auto source_policy = std::make_shared<SourceUnorderedPolicyFixture>();
        grouping_contracts(source_policy);
        repartition_contracts(source_policy);
        recursion_contracts(*source_policy);
        ordered_and_failure_contracts();
        held_plan_contracts(source_policy);
        native_contracts();
        std::cout << "MAP structural and native execution contracts passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
