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
#include "lemo/catalyst/optimizer/insert_map_sort_expression.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <duckdb/common/exception.hpp>
#include <iostream>
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error=std::invalid_argument, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Error &) { rejected = true; }
    check(rejected, message);
}
// Structural fixtures only. These are deliberately not executable MapSort or
// MapFromArrays implementations and do not establish native MAP semantics.
class SortMarker final : public UnaryExpression {
public:
private:
    struct GCArgs{PreparedOrigin origin;UnaryLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<SortMarker>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr child){return {capture_origin(),prepare_children(access,{std::move(child)}),{}};}
public:
    SortMarker(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    d::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    std::string node_name() const override { return "SourceMapSortMarker"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make<SortMarker>(children.at(0)); }
private:PlanningFields<>fields_;
};
class FromArraysMarker final : public BinaryExpression {
public:
private:
    struct GCArgs{PreparedOrigin origin;BinaryLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<FromArraysMarker>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr keys,Expr values){return {capture_origin(),prepare_children(access,{std::move(keys),std::move(values)}),{}};}
public:
    FromArraysMarker(PlanningOwnerAccess &access,GCArgs &&args)noexcept:BinaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{BinaryExpression::Trace(v);fields_.Trace(v);}
    d::LogicalType data_type() const override {
        return d::LogicalType::MAP(d::ListType::GetChildType(left()->data_type()), d::ListType::GetChildType(right()->data_type()));
    }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::native_empty(data_type()); }
    std::string node_name() const override { return "SourceMapFromArraysMarker"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make<FromArraysMarker>(children.at(0), children.at(1)); }
private:PlanningFields<>fields_;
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
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<SourceUnorderedPolicyFixture>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    SourceUnorderedPolicyFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:MapSortBackend(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{MapSortBackend::Trace(v);fields_.Trace(v);}

    bool requires_map_sort(const AnnotatedType &type) const override { return contains_map(type.native_type); }
    Expr map_sort(Expr expression) const override { return make<SortMarker>(std::move(expression)); }
    Expr map_from_arrays(Expr keys, Expr values) const override { return make<FromArraysMarker>(std::move(keys), std::move(values)); }
    Expr create_struct(Expression::Children pairs) const override {
        // Supply only native shape/name facts to the existing permanent node;
        // there is no evaluator in this fixture or in its logical plan.
        NativeNamedStructBinding binding;
        d::child_list_t<d::LogicalType> fields;
        check(pairs.size() % 2 == 0, "recursive struct has name/value pairs");
        for (size_t i = 0; i < pairs.size(); i += 2) {
            const auto literal = planning_cast<const Literal>(pairs.at(i));
            check(bool(literal), "recursive struct uses literal field names");
            const auto name = literal->value().GetValue<std::string>();
            binding.name_expressions.push_back(pairs.at(i));
            binding.names.push_back(name);
            binding.value_types.push_back(pairs.at(i + 1)->data_type());
            fields.emplace_back(d::Identifier(name), pairs.at(i + 1)->data_type());
        }
        binding.result_type = d::LogicalType::STRUCT(std::move(fields));
        return make<CreateNamedStruct>(std::move(pairs), std::move(binding));
    }
private:PlanningFields<>fields_;
};
class OrderedPolicyFixture final : public MapSortBackend {
    struct GCArgs{std::tuple<size_t,size_t>fields;};friend struct NodeFactory<OrderedPolicyFixture>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0,0}};}
public:
    OrderedPolicyFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:MapSortBackend(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{MapSortBackend::Trace(v);fields_.Trace(v);}
    bool requires_map_sort(const AnnotatedType &) const override { ++fields_.get<0>(); return false; }
    Expr map_sort(Expr) const override { ++fields_.get<1>(); throw std::logic_error("ordered domain must not sort"); }
    Expr map_from_arrays(Expr, Expr) const override { ++fields_.get<1>(); throw std::logic_error("ordered domain must not rebuild map"); }
    Expr create_struct(Expression::Children) const override { ++fields_.get<1>(); throw std::logic_error("ordered domain must not rebuild struct"); }
    size_t decisions()const{return fields_.get<0>();}size_t constructions()const{return fields_.get<1>();}
private:mutable PlanningFields<size_t,size_t>fields_;
};
class UnknownPolicyFixture final : public MapSortBackend {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<UnknownPolicyFixture>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    UnknownPolicyFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:MapSortBackend(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{MapSortBackend::Trace(v);fields_.Trace(v);}

    bool requires_map_sort(const AnnotatedType &) const override { throw std::invalid_argument("unqualified MAP comparison domain"); }
    Expr map_sort(Expr) const override { throw std::logic_error("unreachable"); }
    Expr map_from_arrays(Expr, Expr) const override { throw std::logic_error("unreachable"); }
    Expr create_struct(Expression::Children) const override { throw std::logic_error("unreachable"); }
private:PlanningFields<>fields_;
};
class Hint final : public AggregateHint {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Hint>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Hint(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateHint(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateHint::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
auto map_type() { return d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER); }
auto attribute(const d::LogicalType &type, bool nullable = true) {
    return make<AttributeReference>("key", type, nullable);
}
void grouping_contracts(const PlanningBorrow<const MapSortBackend> &backend) {
    auto rule=make<InsertMapSortInGroupingExpressions>(backend);
    check(rule->rule_name() == "org.apache.spark.sql.catalyst.optimizer.InsertMapSortInGroupingExpressions", "source grouping rule name");
    auto key = attribute(map_type());
    auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
    auto renamed = key->with_name("same_key");
    auto nested = make<Alias>(make<IsNull>(key), "null_test");
    auto hint = make<Hint>();
    auto aggregate = make<Aggregate>(Expression::Children{key, renamed}, Aggregate::AggregateList{key, nested}, input, hint);
    auto host = make<Project>(Project::ProjectList{key, nested->to_attribute()}, aggregate);
    auto result = planning_cast<const Project>(rule->apply(host));
    auto rewritten = planning_cast<const Aggregate>(result->child());
    auto projected = planning_cast<const Project>(rewritten->child());
    check(projected && projected->child() == input && projected->project_list().size() == 2, "one canonical grouping alias appended to original child output");
    auto sorted_alias = planning_cast<const Alias>(projected->project_list().back());
    auto sort = planning_cast<const SortMarker>(sorted_alias->child());
    check(sort && sort->child() == key && sorted_alias->name() == "_groupingmapsort", "source grouping projection holds normalized first representative");
    auto group = planning_cast<const Attribute>(rewritten->grouping_expressions().at(0));
    auto second = planning_cast<const Attribute>(rewritten->grouping_expressions().at(1));
    check(group && second && group->expr_id() == second->expr_id() && group->expr_id() == sorted_alias->expr_id(), "canonical duplicate positions share output identity");
    auto direct = planning_cast<const Attribute>(rewritten->aggregate_expressions().at(0));
    check(direct && direct->name() == key->name() && direct->expr_id() == group->expr_id(), "top-level replaced named output restores original name");
    auto nested_output = planning_cast<const Alias>(rewritten->aggregate_expressions().at(1));
    auto test = planning_cast<const IsNull>(nested_output->child());
    auto nested_key = planning_cast<const Attribute>(test->child());
    check(nested_output->expr_id() == nested->expr_id() && nested_key && nested_key->expr_id() == group->expr_id(), "nested output references rewritten without changing enclosing Alias identity");
    check(result->output().at(0)->expr_id() == direct->expr_id() && result->output().at(1)->expr_id() == nested->expr_id(), "new aggregate output mapping reaches its parent Project");
    check(rewritten->hint() == hint && aggregate->child() == input && aggregate->grouping_expressions().at(0) == key, "source hint retained and original plan immutable");
    auto integer = attribute(d::LogicalType::INTEGER);
    auto integers = make<LocalRelation>(LogicalPlan::Attributes{integer});
    auto unaffected = make<Aggregate>(Expression::Children{integer}, Aggregate::AggregateList{integer}, integers);
    check(rule->apply(unaffected) == unaffected && rule->apply(input) == input, "no MAP grouping or no Aggregate returns original plan");
}
void repartition_contracts(const PlanningBorrow<const MapSortBackend> &backend) {
    auto rule=make<InsertMapSortInRepartitionExpressions>(backend);
    check(rule->rule_name() == "org.apache.spark.sql.catalyst.optimizer.InsertMapSortInRepartitionExpressions", "source repartition rule name");
    auto key = attribute(map_type());
    auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
    auto original = make<RepartitionByExpression>(Expression::Children{key, key->with_name("renamed")}, input, 7, std::nullopt, PartitionExpressionOptions{19});
    auto rewritten = planning_cast<const RepartitionByExpression>(rule->apply(original));
    check(rewritten && rewritten->child() == input && rewritten->output() == original->output(), "repartition rewrite retains child/output identity");
    check(rewritten->opt_num_partitions() == original->opt_num_partitions() && rewritten->opt_advisory_partition_size() == original->opt_advisory_partition_size() &&
        rewritten->partition_expression_options().num_shuffle_partitions == 19 && rewritten->num_partitions() == 7, "repartition count/advisory/options retained");
    check(planning_cast<const SortMarker>(rewritten->partition_expressions().at(0)) && rewritten->partition_expressions().at(0) == rewritten->partition_expressions().at(1), "repartition canonical duplicates reuse same rewritten expression");
    auto advisory = make<RepartitionByExpression>(Expression::Children{key}, input, std::nullopt, 65536, PartitionExpressionOptions{23});
    auto advisory_result = planning_cast<const RepartitionByExpression>(rule->apply(advisory));
    check(advisory_result->opt_advisory_partition_size() == 65536 && !advisory_result->opt_num_partitions() && advisory_result->num_partitions() == 23, "advisory-only repartition retains all source fields");
    auto ordinary = make<Repartition>(3, true, input);
    check(rule->apply(ordinary) == ordinary && rule->apply(input) == input, "ordinary repartition and no-pattern plan unchanged");
}
void recursion_contracts(const MapSortBackend &backend) {
    auto map = attribute(map_type());
    check(InsertMapSortExpression::map_type_exists_recursively(map), "direct MAP predicate");
    auto nested_map = attribute(d::LogicalType::MAP(d::LogicalType::INTEGER, map_type()));
    auto outer = planning_cast<const SortMarker>(InsertMapSortExpression::insert_map_sort_recursively(nested_map, backend));
    auto rebuilt = planning_cast<const FromArraysMarker>(outer->child());
    auto keys = planning_cast<const MapKeys>(rebuilt->left());
    auto values = planning_cast<const ArrayTransform>(rebuilt->right());
    check(keys && keys->child() == nested_map && values && planning_cast<const MapValues>(values->argument()), "nested MAP values rebuilt through MapKeys/MapValues and lexical array transform");
    auto lambda = planning_cast<const LambdaFunction>(values->function());
    auto body = planning_cast<const SortMarker>(lambda->function());
    check(body && body->child() == lambda->arguments().at(0), "nested MAP sort references the declared lexical variable");
    const auto structure_type = d::LogicalType::STRUCT({{"m", map_type()}, {"i", d::LogicalType::INTEGER}});
    auto structure = attribute(structure_type);
    auto guarded = planning_cast<const If>(InsertMapSortExpression::insert_map_sort_recursively(structure, backend));
    check(guarded && planning_cast<const IsNull>(guarded->predicate()) && planning_cast<const Literal>(guarded->true_value()), "nullable whole struct retains NULL guard");
    auto fields = planning_cast<const CreateNamedStruct>(guarded->false_value());
    check(fields && fields->names().size() == 2 && fields->names().at(0) == "m" && fields->names().at(1) == "i", "recursive struct retains names and field order");
    check(planning_cast<const SortMarker>(fields->val_exprs().at(0)) && planning_cast<const GetStructField>(fields->val_exprs().at(1)), "only MAP-containing field is normalized");
    auto required = InsertMapSortExpression::insert_map_sort_recursively(attribute(structure_type, false), backend);
    check(planning_cast<const CreateNamedStruct>(required) != nullptr, "non-nullable struct needs no whole-value guard");
    auto array = attribute(d::LogicalType::LIST(map_type()));
    auto transformed = planning_cast<const ArrayTransform>(InsertMapSortExpression::insert_map_sort_recursively(array, backend));
    check(transformed && transformed->argument() == array && transformed->element_variable()->nullable(), "MAP array normalized with nullable lexical element binding");
    rejects([&] { InsertMapSortExpression::insert_map_sort_recursively(attribute(d::LogicalType::ARRAY(map_type(), 2)), backend); },
        "fixed ARRAY normalization must reject rather than silently become LIST");
    auto integer = attribute(d::LogicalType::INTEGER);
    check(!InsertMapSortExpression::map_type_exists_recursively(integer) && InsertMapSortExpression::insert_map_sort_recursively(integer, backend) == integer, "non-MAP type unchanged");
}
void ordered_and_failure_contracts() {
    auto backend = make<OrderedPolicyFixture>();
    for (const auto &type : std::vector<d::LogicalType>{map_type(), d::LogicalType::LIST(map_type()), d::LogicalType::ARRAY(map_type(), 2),
        d::LogicalType::STRUCT({{"m", map_type()}}), d::LogicalType::MAP(d::LogicalType::INTEGER, map_type())}) {
        auto key = attribute(type);
        auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
        auto aggregate = make<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
        auto repartition = make<RepartitionByExpression>(Expression::Children{key}, input, 4);
        check(InsertMapSortExpression::insert_map_sort_recursively(key, *backend) == key, "ordered domain preserves exact original expression including nested MAP");
        check(make<InsertMapSortInGroupingExpressions>(backend)->apply(aggregate) == aggregate, "ordered domain adds no grouping Project");
        check(make<InsertMapSortInRepartitionExpressions>(backend)->apply(repartition) == repartition, "ordered domain preserves exact repartition plan");
    }
    check(backend->decisions() > 0 && backend->constructions() == 0, "native semantic decision precedes every normalization constructor");
    auto unknown = make<UnknownPolicyFixture>();
    auto key = attribute(map_type());
    auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = make<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = make<RepartitionByExpression>(Expression::Children{key}, input, 4);
    rejects([&] { make<InsertMapSortInGroupingExpressions>(unknown)->apply(aggregate); }, "unknown grouping equality domain explicitly rejected");
    rejects([&] { make<InsertMapSortInRepartitionExpressions>(unknown)->apply(repartition); }, "unknown partition equality domain explicitly rejected");
    rejects([&] { make<InsertMapSortInGroupingExpressions>(PlanningBorrow<const MapSortBackend>{}); }, "missing grouping backend rejected");
    rejects([&] { make<InsertMapSortInRepartitionExpressions>(PlanningBorrow<const MapSortBackend>{}); }, "missing repartition backend rejected");
    rejects([&] { make<InsertMapSortInGroupingExpressions>(backend)->apply({}); }, "null grouping plan rejected");
    rejects([&] { make<InsertMapSortInRepartitionExpressions>(backend)->apply({}); }, "null repartition plan rejected");
}
void held_plan_contracts(const PlanningBorrow<const MapSortBackend> &backend) {
    auto key = attribute(map_type());
    auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = make<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = make<RepartitionByExpression>(Expression::Children{key}, input, 4);
    for (const Plan &held : std::vector<Plan>{aggregate, repartition}) {
        auto subquery = make<ScalarSubquery>(held);
        auto host = make<Project>(Project::ProjectList{make<Alias>(subquery, "held")}, make<OneRowRelation>());
        check(make<InsertMapSortInGroupingExpressions>(backend)->apply(host) == host && make<InsertMapSortInRepartitionExpressions>(backend)->apply(host) == host && subquery->plan() == held,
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
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto connection=lease.get();
    auto unordered = sql_value(*connection, "SELECT map([2,1],[20,NULL::INTEGER])");
    auto expected = sql_value(*connection, "SELECT map([1,2],[NULL::INTEGER,20])");
    auto original = make<Literal>(unordered);
    auto sort = lemo::bind_native_map_sort(*connection, make<MapSort>(original));
    lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
    check(sort->resolved() && sort->foldable() && sort->null_intolerant(), "native sort binding facts");
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(sort), expected), "native MapSort ascending keys and NULL values");
    const auto order = connection->Query("SET default_order='DESC'");
    check(order && !order->HasError(), "native default_order fixture must be applied");
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(sort), expected), "explicit ASC independent of default order");
    for (auto value : {d::Value(unordered.type()), sql_value(*connection, "SELECT map([]::INTEGER[],[]::INTEGER[])")}) {
        auto bound = lemo::bind_native_map_sort(*connection, make<MapSort>(make<Literal>(value)));
        check(d::Value::NotDistinctFrom(compiler.evaluate_constant(bound), value), "native sort preserves NULL/empty MAP");
    }
    auto keys = make<Literal>(sql_value(*connection, "SELECT [2,1]"));
    auto values = make<Literal>(sql_value(*connection, "SELECT [20,NULL::INTEGER]"));
    auto from = lemo::bind_native_map_from_arrays(*connection, make<MapFromArrays>(keys, values));
    check(from->resolved() && from->foldable() && d::Value::NotDistinctFrom(compiler.evaluate_constant(from), unordered), "native construction preserves input order and NULL value");
    auto null_keys = make<Literal>(d::Value(keys->data_type()));
    auto null_from = lemo::bind_native_map_from_arrays(*connection, make<MapFromArrays>(null_keys, values));
    check(compiler.evaluate_constant(null_from).IsNull(), "NULL LIST produces NULL MAP");
    for (const auto &sql : {"SELECT [1,1]", "SELECT [1,NULL::INTEGER]", "SELECT [1]"}) {
        auto invalid = make<Literal>(sql_value(*connection, sql));
        auto bound = lemo::bind_native_map_from_arrays(*connection, make<MapFromArrays>(invalid, values));
        rejects<d::Exception>([&] { compiler.evaluate_constant(bound); }, "native map rejects duplicate/null keys and unequal lengths");
    }
    auto bad = sort->with_new_children({make<Literal>(sql_value(*connection, "SELECT map([1::BIGINT],[2::BIGINT])"))});
    check(!bad->resolved(), "changed native map type invalidates frozen definition");
    rejects([&] { compiler.compile(bad); }, "compiler rejects stale MAP binding");
    rejects([&] { lemo::bind_native_map_sort(*connection, make<MapSort>(make<Literal>(sql_value(*connection, "SELECT map([1],['x'])")))); }, "unqualified explicit map ordering domain rejected");
    auto backend = make<lemo::NativeMapSortBackend>(lease);
    auto key = attribute(unordered.type());
    auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
    auto aggregate = make<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{key}, input);
    auto repartition = make<RepartitionByExpression>(Expression::Children{key}, input, 7);
    check(!backend->requires_map_sort(AnnotatedType(key->data_type(), key->type_annotations())), "native ordered MAP needs no sorting");
    check(make<InsertMapSortInGroupingExpressions>(backend)->apply(aggregate) == aggregate &&
        make<InsertMapSortInRepartitionExpressions>(backend)->apply(repartition) == repartition, "real native semantics adds no Project or partition key sort");
    auto alias_type = unordered.type().WithAlias("opaque_map");
    rejects([&] { backend->requires_map_sort(AnnotatedType(alias_type)); }, "opaque native MAP explicitly rejected");
    PlanningBorrow<const MapSort> exported;
    {
        d::DuckDB producer(nullptr); d::Connection producer_connection(producer);
        exported = lemo::bind_native_map_sort(producer_connection, make<MapSort>(original));
    }
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(exported), expected), "native MAP program restored after independent producer destruction");
}
}

static int run_contract(int scenario) {
    try {
        lemo::execution::PlanningHeapHost heap;heap.invoke([&](PlanningOwnerAccess &){
        auto source_policy = make<SourceUnorderedPolicyFixture>();
        switch (scenario) {
        case 0: grouping_contracts(source_policy); break;
        case 1: repartition_contracts(source_policy); break;
        case 2: recursion_contracts(*source_policy); break;
        case 3: ordered_and_failure_contracts(); break;
        case 4: held_plan_contracts(source_policy); break;
        case 5: native_contracts(); break;
        default: throw std::invalid_argument("unknown MAP sort scenario");
        }
        });
        heap.close();
        return 0;
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(CatalystInsertMapSort, MapSortOrderingAndNativeRejection) {
    const int status = run_contract(5);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystInsertMapSort, GroupingContracts) {
    const int status = run_contract(0);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystInsertMapSort, RepartitionContracts) {
    const int status = run_contract(1);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystInsertMapSort, RecursiveStructuralContracts) {
    const int status = run_contract(2);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystInsertMapSort, OrderedAndFailureContracts) {
    const int status = run_contract(3);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystInsertMapSort, HeldPlanContracts) {
    const int status = run_contract(4);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
