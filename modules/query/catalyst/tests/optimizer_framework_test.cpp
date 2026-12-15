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
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/optimizer_assembly_trace.hpp"
#include "lemo/catalyst/expressions/commutative_expression.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/optimizer/optimize_rand.hpp"
#include "lemo/catalyst/optimizer/eliminate_serialization.hpp"
#include "lemo/catalyst/optimizer/object_rules.hpp"
#include "lemo/catalyst/expressions/objects/optimizer_objects.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <limits>
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/optimizer/check_cartesian_products.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include <cmath>
#include "lemo/native_planning/catalyst_decimal_aggregates.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "planner_conf_fixture.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace lemo::catalyst;
namespace c = lemo::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
// Planning-only translation of fixed Spark OptimizeRandSuite. Native Rand
// execution/seed ownership remains a separately excluded prerequisite.
// Native INTEGER type equality does not prove decoder/serializer inversion.
// The constant decoder's independent result is 42 for every input, including 7.
void native_serialization_identity_contract() {
    const auto input = make<AttributeReference>("obj", duckdb::LogicalType::INTEGER, false);
    const auto leaf = make<LocalRelation>(LogicalPlan::Attributes{input});
    const auto encoded = make<Alias>(input, "encoded");
    const auto serialize = make<SerializeFromObject>(SerializeFromObject::Serializer{encoded}, leaf);
    const auto output = make<AttributeReference>("decoded", duckdb::LogicalType::INTEGER, false,
        Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{"scope"});
    const auto nonidentity = make<DeserializeToObject>(make<Literal>(duckdb::Value::INTEGER(42)), output, serialize);
    const auto rule = make<EliminateSerialization>();
    check(rule->apply(nonidentity)->fast_equals(*nonidentity),
        "a same-type constant decoder must not become a projection of the input");
    const auto identity = make<DeserializeToObject>(encoded->to_attribute(), output, serialize);
    const auto optimized = cast<const Project>(rule->apply(identity));
    check(optimized && optimized->child() == leaf && optimized->output().size() == 1,
        "a proved pass-through codec may eliminate serialization");
    check(optimized->output().at(0)->fast_equals(*output),
        "codec elimination retains full output identity, name, qualifier, metadata and nullability");
    const auto alias = cast<const Alias>(optimized->project_list()[0]);
    check(alias && alias->child()->fast_equals(*input), "the identity codec projects the actual original object");
}
// Pinned objects.scala and four upstream optimizer suites specify these
// structural expectations. This batch adds the assertions without running them.
void object_rule_source_contracts() {
    auto access = CurrentAccess::get();
    const auto a = make<AttributeReference>("obj", duckdb::LogicalType::DOUBLE, false);
    const auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a});
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    const auto inner_function = lemo::bind_native_callable(connection, "main", "isfinite", AnnotatedType(a->data_type(), a->type_annotations()));
    const auto outer_function = lemo::bind_native_callable(connection, "main", "isnan", AnnotatedType(a->data_type(), a->type_annotations()));
    const auto inner = make<TypedFilter>(inner_function, a->data_type(), PlanSchema{}, a, leaf);
    const auto outer = make<TypedFilter>(outer_function, a->data_type(), PlanSchema{}, a, inner);
    const auto combined = cast<const TypedFilter>(make<CombineTypedFilters>()->apply(outer));
    const auto recipe = cast<const OrderedFilterCallable>(combined->func());
    check(recipe && recipe->inner() == inner_function && recipe->outer() == outer_function && combined->child() == leaf &&
        combined->deserializer() == a && combined->argument_schema().fields == outer->argument_schema().fields,
        "combine keeps inner-first recipe and outer serializer metadata");
    check(recipe->deterministic() == (inner_function->deterministic() && outer_function->deterministic()) &&
        combined->clone()->fast_equals(*combined), "composition metadata and copy preserve function identity");
    const auto restored = lemo::restore_native_callable(connection, *recipe);
    check(restored && restored->GetReturnType() == duckdb::LogicalType::BOOLEAN && !recipe->result_nullable(),
        "ordered composition restores to native Boolean definition with non-NULL filter result");

    const auto project = [&](Expression::Ptr e) { return make<Project>(Project::ProjectList{make<Alias>(e,"result")},leaf); };
    const auto variable = make<LambdaVariable>("v", AnnotatedType(duckdb::LogicalType::DOUBLE), false, 5);
    const auto array = make<AttributeReference>("array", duckdb::LogicalType::LIST(duckdb::LogicalType::DOUBLE));
    const auto map = make<MapObjects>(variable, variable, array);
    const auto eliminate = make<EliminateMapObjects>();
    auto eliminated = cast<const Project>(eliminate->apply(project(map)));
    check(cast<const Alias>(eliminated->project_list()[0])->child() == array,
        "identity nonnullable lambda without custom collection is removed");
    const auto nullable = make<LambdaVariable>("nullable", AnnotatedType(duckdb::LogicalType::DOUBLE), true, 7);
    const auto retained = project(make<MapObjects>(nullable, nullable, array));
    check(eliminate->apply(retained)->fast_equals(*retained), "nullable lambda is retained");
    const auto custom = project(make<MapObjects>(variable, variable, array, AnnotatedType(array->data_type())));
    check(eliminate->apply(custom)->fast_equals(*custom), "custom collection identity is retained");

    const auto reassign = make<ReassignLambdaVariableID>();
    const auto reassigned = cast<const Project>(reassign->apply(project(map)));
    const auto rewritten_map = cast<const MapObjects>(cast<const Alias>(reassigned->project_list()[0])->child());
    check(cast<const LambdaVariable>(rewritten_map->children()[0])->id() == -1 &&
        cast<const LambdaVariable>(rewritten_map->lambda_function())->id() == -1,
        "shared positive ID reuses the same first negative ID");
    check(reassign->apply(reassigned)->fast_equals(*reassigned), "negative-only plans remain stable");
    const auto reject_id = [&](int64_t left, int64_t right, const std::string &message) {
        const auto x = make<LambdaVariable>("x", AnnotatedType(duckdb::LogicalType::BOOLEAN), false, left);
        const auto y = make<LambdaVariable>("y", AnnotatedType(duckdb::LogicalType::BOOLEAN), false, right);
        bool rejected = false;
        try { reassign->apply(project(make<And>(x,y))); }
        catch (const CatalystInternalError &e) { rejected = std::string(e.what()).find(message) != std::string::npos; }
        check(rejected, "zero and mixed-sign lambda IDs fail by source contract");
    };
    reject_id(0,1,"never has 0"); reject_id(-2,4,"all positive or negative"); reject_id(2,-4,"all positive or negative");

    const auto binder = ObjectSerializerPruning::BindNamedStruct::make(access, std::tuple<>{},
        [](PlanningOwnerAccess &, const std::tuple<> &, const PlanningBorrow<const CreateNamedStruct> &s) {
            NativeNamedStructBinding binding;
            duckdb::child_list_t<duckdb::LogicalType> fields;
            const auto names = s->name_exprs(), values = s->val_exprs();
            for (size_t i=0; i<names.size(); ++i) {
                const auto name = CurrentAccess::get().cast<const Literal>(names[i])->value().GetValue<std::string>();
                binding.name_expressions.push_back(names[i]); binding.names.push_back(name);
                binding.value_types.push_back(values.at(i)->data_type()); fields.emplace_back(name, values.at(i)->data_type());
            }
            binding.result_type = duckdb::LogicalType::STRUCT(std::move(fields));
            return s->with_native_binding(std::move(binding));
        });
    const auto pruning = make<ObjectSerializerPruning>(binder);
    const auto structure = binder(make<CreateNamedStruct>(Expression::Children{
        make<Literal>(duckdb::Value("a")),a,make<Literal>(duckdb::Value("b")),a}));
    const auto branch = make<If>(make<IsNull>(a),make<Literal>(duckdb::Value(structure->data_type()), structure->type_annotations()),structure);
    const auto payload = make<Alias>(branch,"payload"), unused = make<Alias>(a,"unused");
    const auto serialize = make<SerializeFromObject>(SerializeFromObject::Serializer{payload,unused},leaf);
    const auto field = make<GetStructField>(payload->to_attribute(),1,std::optional<std::string>("b"));
    const auto before = make<Project>(Project::ProjectList{make<Alias>(field,"b")},serialize);
    const auto after = cast<const Project>(pruning->apply(before));
    const auto pruned = cast<const SerializeFromObject>(after->child());
    check(pruned && pruned->serializer().size() == 1, "unused root serializer removed");
    const auto pruned_branch = cast<const If>(cast<const Alias>(pruned->serializer().at(0))->child());
    check(pruned_branch && duckdb::StructType::GetChildCount(pruned_branch->false_value()->data_type()) == 1 &&
        pruned_branch->true_value()->data_type() == pruned_branch->false_value()->data_type(),
        "nested named-struct pruning aligns NULL type after children");
    const auto projected = cast<const GetStructField>(cast<const Alias>(after->project_list()[0])->child());
    check(projected && projected->ordinal() == 0, "projection ordinal is remapped over pruned schema");
    const auto conf = lemo::sql::internal::SQLConf::get();
    conf->set_conf_string("spark.sql.optimizer.serializer.nestedSchemaPruning.enabled","false");
    const auto disabled = cast<const SerializeFromObject>(cast<const Project>(pruning->apply(before))->child());
    check(disabled->serializer().size() == 1 && disabled->serializer().at(0)->data_type() == payload->data_type(),
        "disabled nested pruning still prunes individual serializers");
    conf->unset_conf("spark.sql.optimizer.serializer.nestedSchemaPruning.enabled");
    std::vector<AnnotatedType> structs;
    ObjectSerializerPruning::collect_struct_type(AnnotatedType(duckdb::LogicalType::MAP(structure->data_type(),
        duckdb::LogicalType::LIST(structure->data_type()))),structs);
    check(structs.size() == 2 && structs[0].native_type == structure->data_type() && structs[1].native_type == structure->data_type(),
        "struct collection visits map key before array value");
}

// Fixed objects.scala combineFilterFunction: inner first, outer only on true.
// DuckDB 2.0 invoke owns argument caching and CASE owns selected execution.
void ordered_filter_native_contracts() {
    namespace d = duckdb;
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    int64_t inner_calls=0, outer_calls=0, third_calls=0, input_calls=0;
    bool fail_inner=false, fail_outer=false;
    const auto register_function = [&](d::ScalarFunction function) {
        function.SetVolatile(); function.SetFallible();
        function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
        connection.context->RunFunctionInTransaction([&] {
            d::CreateScalarFunctionInfo info(std::move(function)); info.SetSchema(d::Identifier("main")); info.internal=true;
            auto &db=d::DatabaseInstance::GetDatabase(*connection.context);
            auto transaction=d::CatalogTransaction::GetSystemTransaction(db);
            d::Catalog::GetSystemCatalog(db).CreateFunction(transaction,info);
        });
    };
    register_function(d::ScalarFunction("ordered_inner_probe",{d::LogicalType::BIGINT},d::LogicalType::BOOLEAN,
        [&](d::DataChunk &args,d::ExpressionState &,d::Vector &out) {
            out.SetVectorType(d::VectorType::FLAT_VECTOR);
            for(d::idx_t i=0;i<args.size();++i) {
                ++inner_calls;
                if(fail_inner) throw std::runtime_error("ordered_inner_error");
                auto value=args.data[0].GetValue(i);
                auto tri=value.IsNull()?2:value.GetValue<int64_t>()/3;
                out.SetValue(i,tri==2?d::Value(d::LogicalType::BOOLEAN):d::Value::BOOLEAN(tri==1));
            }
        }));
    register_function(d::ScalarFunction("ordered_outer_probe",{d::LogicalType::BIGINT},d::LogicalType::BOOLEAN,
        [&](d::DataChunk &args,d::ExpressionState &,d::Vector &out) {
            out.SetVectorType(d::VectorType::FLAT_VECTOR);
            for(d::idx_t i=0;i<args.size();++i) {
                ++outer_calls;
                if(fail_outer) throw std::runtime_error("ordered_outer_error");
                auto value=args.data[0].GetValue(i);
                if(value.IsNull() || value.GetValue<int64_t>()/3!=1) throw std::runtime_error("outer evaluated on rejected inner row");
                auto tri=value.GetValue<int64_t>()%3;
                out.SetValue(i,tri==2?d::Value(d::LogicalType::BOOLEAN):d::Value::BOOLEAN(tri==1));
            }
        }));
    register_function(d::ScalarFunction("ordered_third_probe",{d::LogicalType::BIGINT},d::LogicalType::BOOLEAN,
        [&](d::DataChunk &args,d::ExpressionState &,d::Vector &out) {
            out.SetVectorType(d::VectorType::FLAT_VECTOR);
            for(d::idx_t i=0;i<args.size();++i) {
                ++third_calls;
                check(args.data[0].GetValue(i)==d::Value::BIGINT(4),"nested composition receives original cached input only on both true");
                out.SetValue(i,d::Value::BOOLEAN(true));
            }
        }));
    register_function(d::ScalarFunction("ordered_input_probe",{},d::LogicalType::BIGINT,
        [&](d::DataChunk &args,d::ExpressionState &,d::Vector &out) {
            out.SetVectorType(d::VectorType::FLAT_VECTOR);
            for(d::idx_t i=0;i<args.size();++i) out.SetValue(i,d::Value::BIGINT(input_calls++));
        }));
    auto inner=lemo::bind_native_callable(connection,"main","ordered_inner_probe",AnnotatedType(d::LogicalType::BIGINT));
    auto outer=lemo::bind_native_callable(connection,"main","ordered_outer_probe",AnnotatedType(d::LogicalType::BIGINT));
    auto third=lemo::bind_native_callable(connection,"main","ordered_third_probe",AnnotatedType(d::LogicalType::BIGINT));
    const auto recipe=make<OrderedFilterCallable>(inner,outer);
    const auto nested_recipe=make<OrderedFilterCallable>(recipe,third);
    auto value=make<AttributeReference>("encoded",d::LogicalType::BIGINT,true,Metadata{},ExprId::new_expr_id(),
        std::vector<std::string>{},std::optional<TypeAnnotationsPtr>{TypeAnnotationsPtr{}});
    const auto application=make<ApplyFunctionExpression>(recipe,Expression::Children{value});
    auto native=lemo::CatalystExpressionCompiler(connection,AttributeSeq({value})).compile(application);
    check(inner_calls==0 && outer_calls==0,"binding/restoring definitions never evaluates predicates");
    check(!recipe->result_nullable() && !recipe->deterministic() && recipe->throwable() && !application->foldable() &&
        lemo::native_expression_properties(*native).volatile_expression && lemo::native_expression_properties(*native).can_throw,
        "permanent and actual native metadata retain volatility and exceptions");
    d::DataChunk rows; rows.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BIGINT});rows.SetChildCardinality(10);
    for(d::idx_t i=0;i<9;++i) rows.data[0].SetValue(i,d::Value::BIGINT(i));
    rows.data[0].SetValue(9,d::Value(d::LogicalType::BIGINT));
    const auto execute = [&](const d::Expression &expression,const std::vector<int64_t> &expected) {
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context,expression);d::Vector output(d::LogicalType::BOOLEAN);
            executor.ExecuteExpression(rows,output);
            check(expected.size()==rows.size(),"fixture expected result width");
            for(d::idx_t i=0;i<rows.size();++i) check(output.GetValue(i)==d::Value::BOOLEAN(expected[i]==4),
                "three-valued leaf returns normalize to primitive filter Boolean");
        });
    };
    execute(*native,{0,1,2,3,4,5,6,7,8,-1});
    check(inner_calls==10 && outer_calls==3,"outer called once only for TRUE inner rows");
    auto nested=lemo::CatalystExpressionCompiler(connection,AttributeSeq({value})).compile(
        make<ApplyFunctionExpression>(nested_recipe,Expression::Children{value}));
    inner_calls=outer_calls=third_calls=0;
    execute(*nested,{0,1,2,3,4,5,6,7,8,-1});
    check(inner_calls==10 && outer_calls==3 && third_calls==1,"nested scopes retain all three ordered gates");
    auto snapshot=lemo::snapshot_native_expression(connection,*nested);
    auto restored=lemo::restore_native_expression(connection,snapshot);
    inner_calls=outer_calls=third_calls=0;
    execute(*restored,{0,1,2,3,4,5,6,7,8,-1});
    check(inner_calls==10 && outer_calls==3 && third_calls==1,"native snapshot restores lambda body and volatility");
    d::SelectionVector selection(3);selection.set_index(0,4);selection.set_index(1,3);selection.set_index(2,4);
    rows.data[0].Slice(selection,3);rows.SetChildCardinality(3);
    inner_calls=outer_calls=0;execute(*native,{4,3,4});
    check(inner_calls==3 && outer_calls==3,"dictionary selection and repeated rows retain counts and order");

    auto input=lemo::bind_native_scalar_function(connection,"main","ordered_input_probe",{});
    auto producer=make<ApplyFunctionExpression>(input,Expression::Children{});
    auto once=lemo::CatalystExpressionCompiler(connection,AttributeSeq({})).compile(
        make<ApplyFunctionExpression>(nested_recipe,Expression::Children{producer}));
    rows.Reset();rows.SetChildCardinality(9);input_calls=inner_calls=outer_calls=third_calls=0;
    execute(*once,{0,1,2,3,4,5,6,7,8});
    check(input_calls==9 && inner_calls==9 && outer_calls==3 && third_calls==1,"volatile actual input evaluated once across all nested functions");

    rows.Reset();rows.SetChildCardinality(1);rows.data[0].SetValue(0,d::Value::BIGINT(0));
    fail_outer=true;inner_calls=outer_calls=0;execute(*native,{0});
    rows.data[0].SetValue(0,d::Value(d::LogicalType::BIGINT));execute(*native,{-1});
    check(outer_calls==0,"FALSE and NULL inner skip a throwing outer");
    const auto expect_error = [&](const char *message) {
        bool caught=false;
        try { execute(*native,{4}); }
        catch(const std::exception &error) { caught=std::string(error.what()).find(message)!=std::string::npos; }
        check(caught,"native predicate exception reaches caller without replacement");
    };
    rows.data[0].SetValue(0,d::Value::BIGINT(4));fail_inner=true;inner_calls=outer_calls=0;
    expect_error("ordered_inner_error");check(outer_calls==0,"inner error prevents outer");
    fail_inner=false;expect_error("ordered_outer_error");
}

void optimize_rand_source_contracts() {
    auto access = CurrentAccess::get();
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    const lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    const auto source_range = OptimizeRand::Qualification::make(access, std::tuple<>{},
        [](PlanningOwnerAccess &, const std::tuple<> &, const Rand &) { return true; });
    const auto optimize = make<OptimizeRand>(source_range);
    const auto random = Rand::from_seed(5);
    const auto leaf = make<LocalRelation>(LogicalPlan::Attributes{});
    const auto comparison = [&](int op, Expression::Ptr left, Expression::Ptr right) -> PlanningBorrow<const BinaryComparison> {
        switch (op) {
        case 0: return make<GreaterThan>(left, right);
        case 1: return make<GreaterThanOrEqual>(left, right);
        case 2: return make<LessThan>(left, right);
        case 3: return make<LessThanOrEqual>(left, right);
        case 4: return make<EqualTo>(left, right);
        default: return make<EqualNullSafe>(left, right);
        }
    };
    // Explicit expected literals for >, >=, <, <= respectively; -1 means
    // retain comparison. Endpoints follow Spark's half-open [0,1) contract.
    struct Case { double value; int expected[4]; };
    const Case cases[] = {
        {-1.0, {1, 1, 0, 0}}, {0.0, {-1, 1, 0, -1}}, {-0.0, {-1, 1, 0, -1}},
        {0.5, {-1, -1, -1, -1}}, {1.0, {0, 0, 1, 1}}, {2.0, {0, 0, 1, 1}},
        {-std::numeric_limits<double>::infinity(), {1, 1, 0, 0}},
        {std::numeric_limits<double>::infinity(), {0, 0, 1, 1}},
        {std::numeric_limits<double>::quiet_NaN(), {-1, -1, -1, -1}}
    };
    for (const auto &item : cases) for (int op = 0; op < 4; ++op) for (bool reversed : {false, true}) {
        const auto constant = make<Literal>(duckdb::Value::DOUBLE(item.value));
        const auto before = compiler.bind_comparison(comparison(op,
            reversed ? Expression::Ptr(constant) : Expression::Ptr(random),
            reversed ? Expression::Ptr(random) : Expression::Ptr(constant)));
        const auto original = make<Project>(Project::ProjectList{make<Alias>(before, "flag")}, leaf);
        const auto result = optimize->apply(original);
        const auto after = cast<const Alias>(cast<const Project>(result)->project_list()[0])->child();
        const int canonical_op = reversed ? (op + 2) % 4 : op;
        const int expected = item.expected[canonical_op];
        if (expected >= 0) {
            const auto literal = cast<const Literal>(after);
            check(literal && !literal->value().IsNull() && literal->value() == duckdb::Value::BOOLEAN(expected != 0),
                "OptimizeRand literal follows fixed source endpoint table");
        } else {
            const auto remaining = cast<const BinaryComparison>(after);
            check(remaining && remaining->left() == random && remaining->right() == constant,
                "OptimizeRand preserves Rand/seed identity while canonicalizing operands");
            const auto expected_comparison = comparison(canonical_op, random, constant);
            check(typeid(*remaining) == typeid(*expected_comparison), "OptimizeRand swaps the exact ordering class");
        }
        check(original->same_output(*result), "OptimizeRand preserves Project output identity");
        check(optimize->apply(result) == result, "OptimizeRand reaches a fixed point");
    }
    for (int op : {4, 5}) for (bool reversed : {false, true}) {
        const auto constant = make<Literal>(duckdb::Value::DOUBLE(1));
        const auto before = comparison(op, reversed ? Expression::Ptr(constant) : Expression::Ptr(random),
            reversed ? Expression::Ptr(random) : Expression::Ptr(constant));
        const auto original = make<Filter>(before, leaf);
        check(optimize->apply(original) == original, "OptimizeRand keeps equality and NULL-safe equality unchanged");
    }
    for (const auto &constant : {duckdb::Value(duckdb::LogicalType::DOUBLE), duckdb::Value::INTEGER(1)}) {
        const auto original = make<Filter>(comparison(0, random, make<Literal>(constant)), leaf);
        check(optimize->apply(original) == original, "OptimizeRand accepts only nonnull double literals");
    }
    const auto gaussian = make<Randn>(make<Literal>(duckdb::Value::BIGINT(5)));
    const auto gaussian_plan = make<Filter>(comparison(0, gaussian, make<Literal>(duckdb::Value::DOUBLE(-1))), leaf);
    check(optimize->apply(gaussian_plan) == gaussian_plan, "OptimizeRand does not eliminate Randn");
    const auto predicate = make<And>(comparison(0, random, make<Literal>(duckdb::Value::DOUBLE(-1))),
        comparison(2, random, make<Literal>(duckdb::Value::DOUBLE(1))));
    const auto result = cast<const Filter>(optimize->apply(make<Filter>(predicate, leaf)));
    const auto conjunction = cast<const And>(result->condition());
    check(cast<const Literal>(conjunction->left())->value() == duckdb::Value::BOOLEAN(true) &&
        cast<const Literal>(conjunction->right())->value() == duckdb::Value::BOOLEAN(true),
        "OptimizeRand traverses nested conditions before later boolean/filter rules");
    check(optimize->apply(leaf) == leaf, "OptimizeRand pruning leaves unrelated plans unchanged");
}
class Counter final : public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int>fields;};friend struct NodeFactory<Counter>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    Counter(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{fields_.Trace(v);}
    int &value()const{return fields_.get<0>();}
private:mutable PlanningFields<int>fields_;
};
using Action=PlanningClosure<Plan(const Plan &)>;
class TraceRule final : public Rule<LogicalPlan> {
    using Stored=typename FieldCodec<Action>::Stored;
    struct GCArgs{std::string name;std::tuple<cppgc::Member<const Counter>,Stored>fields;};friend struct NodeFactory<TraceRule>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::string name,PlanningBorrow<const Counter> calls,Action action={}){return {std::move(name),{access.member(calls),FieldCodec<Action>::store(access,action)}};}
public:
    TraceRule(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name),true),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule::Trace(v);fields_.Trace(v);}
    int calls()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>())->value();}
    Ptr apply(const Ptr &p)const override{auto access=CurrentAccess::get();++access.local(fields_.get<0>())->value();auto action=FieldRead<Stored>::read(access,fields_.get<1>());return action?action(p):p;}
private:PlanningFields<cppgc::Member<const Counter>,Stored>fields_;
};
class Log final : public lemo::execution::PlanningHeapObject {
    using Entries=std::vector<std::pair<PlanChangeLogLevel,std::string>>;
    struct GCArgs{std::tuple<Entries>fields;};friend struct NodeFactory<Log>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Entries{}}};}
public:
    Log(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{fields_.Trace(v);}
    Entries &entries()const{return fields_.get<0>();}
private:mutable PlanningFields<Entries>fields_;
};
// A source-supported custom defaultBatches fixture, never a production default.
class CustomOptimizer final : public Optimizer {
    using Protected=std::optional<std::vector<std::string>>;
    struct GCArgs{BaseGCArgs base;std::tuple<StoredBatches,Protected,int,int>fields;};friend struct NodeFactory<CustomOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::vector<Batch> batches,OptimizerSettings settings={},Protected protected_rules={}){
        StoredBatches stored;for(const auto &batch:batches)stored.push_back(batch.store(access));
        return {prepare_base(access,{},std::move(settings)),{std::move(stored),std::move(protected_rules),0,0}};
    }
public:
    CustomOptimizer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch>default_batches()const override{++fields_.get<2>();auto access=CurrentAccess::get();std::vector<Batch>result;for(const auto &batch:fields_.get<0>())result.push_back(Batch::load(access,batch));return result;}
    std::vector<std::string>non_excludable_rules()const override{++fields_.get<3>();return fields_.get<1>().value_or(Optimizer::non_excludable_rules());}
    int default_calls()const{return fields_.get<2>();}int protected_calls()const{return fields_.get<3>();}
    using Optimizer::batches;using Optimizer::optimizer_fixed_point;using Optimizer::excluded_once_batches;
    using Optimizer::validate_plan_changes;using Optimizer::validate_plan_changes_lightweight;
    using Optimizer::has_read_profile;
private:mutable PlanningFields<StoredBatches,Protected,int,int>fields_;
};
auto custom(std::vector<Optimizer::Batch>batches,OptimizerSettings settings={},std::optional<std::vector<std::string>>protected_rules={}){return make<CustomOptimizer>(std::move(batches),std::move(settings),std::move(protected_rules));}
class UnassembledOptimizer final : public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<UnassembledOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings={}){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    UnassembledOptimizer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
// Exposes nonvirtual assembly boundaries, not another optimizer implementation.
class BatchProbe final : public Optimizer {
    using Rules=std::vector<cppgc::Member<const Rule<LogicalPlan>>>;
    struct GCArgs{BaseGCArgs base;std::tuple<Rules>fields;};friend struct NodeFactory<BatchProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings={}){return {prepare_base(access,{},std::move(settings)),{Rules{}}};}
public:
    BatchProbe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    void add_extension(PlanningBorrow<const Rule<LogicalPlan>> rule)const{auto access=CurrentAccess::get();fields_.get<0>().push_back(access.member(rule));}
    using Optimizer::pullup_correlated_expressions_batch;
    using Optimizer::subquery_batch;
    using Optimizer::infer_filters_batch;
    using Optimizer::normalize_floating_numbers_batch;
    using Optimizer::eliminate_distinct_batch;
    using Optimizer::update_cte_relation_stats_batch;
    using Optimizer::join_reorder_batch;
    using Optimizer::distinct_aggregate_rewrite_batch;
    using Optimizer::push_extra_predicate_through_join_batch;
    using Optimizer::rewrite_subquery_batch;
    using Optimizer::finish_analysis_batch;
    using Optimizer::operator_optimization_rule_set;
    using Optimizer::operator_optimization_batches;
    using Optimizer::decimal_optimizations_batch;
    using Optimizer::object_expressions_optimization_batch;
    using Optimizer::replace_operators_batch;
    using Optimizer::excluded_rules_for_assembly;
    RuleList extended_operator_optimization_rules()const override{auto access=CurrentAccess::get();RuleList rules;for(const auto &rule:fields_.get<0>())rules.push_back(access.local(rule));return rules;}
    using Optimizer::local_relation_early_batch;
    using Optimizer::aggregate_batch;
    using Optimizer::eliminate_sorts_batch;
    using Optimizer::check_cartesian_products_batch;
    using Factory = Batch (Optimizer::*)() const;
    std::vector<Batch> available() const {
        return {rewrite_with_expression_batch(), eliminate_distinct_batch(), inline_cte_batch(),
            union_batch(), local_relation_early_batch(), pullup_correlated_expressions_batch(), subquery_batch(), aggregate_batch(),
            clean_up_temporary_cte_info_batch(), update_cte_relation_stats_batch(),
            join_reorder_batch(), eliminate_sorts_batch(), distinct_aggregate_rewrite_batch(), local_relation_batch(),
            check_cartesian_products_batch(), replace_update_fields_expression_batch(), rewrite_subquery_batch(), infer_filters_batch(), push_extra_predicate_through_join_batch(), optimize_one_row_plan_batch(), normalize_floating_numbers_batch()};
    }
    void check_missing() const {
        const std::vector<Factory> missing{
            &BatchProbe::decimal_optimizations_batch,
            &BatchProbe::object_expressions_optimization_batch};
        for (const auto factory : missing) {
            bool rejected = false;
            try { (this->*factory)(); } catch (const UnsupportedOptimizerPath &) { rejected = true; }
            check(rejected, "missing source group must refuse assembly");
        }
    }
private:mutable PlanningFields<Rules>fields_;
};
auto row() { return make<OneRowRelation>(); }
auto literal(int n) { return make<Literal>(duckdb::Value::INTEGER(n)); }
auto project(Expression::Ptr e) { return make<Project>(Project::ProjectList{make<Alias>(e, "value")}, row()); }
// Explicit observation host, matching the existing SQLConf scope fixtures.
class ConfigurationRuntime final : public lemo::sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
void inherited_configuration_scope() {
    namespace sql = lemo::sql::internal;
    static_assert(std::is_convertible_v<Optimizer *, SQLConfHelper *>,
                  "Optimizer publicly exposes its source SQLConfHelper contract");
    static_assert(std::is_same_v<decltype(std::declval<const Optimizer &>().conf()), sql::SQLConf::Ptr>);
    sql::SQLConf::set_runtime(std::make_shared<ConfigurationRuntime>());
    auto source_helper=make<SimpleTestOptimizer>(PlanningBorrow<const CatalogManager>{});
    check(source_helper->non_excludable_rules()==custom({})->non_excludable_rules(),
        "SimpleTestOptimizer inherits the standard framework, not reduced test batches");
    auto optimizer=custom({});
    const auto current=sql::SQLConf::get();
    check(current->avoid_collapse_udf_with_expensive_expr(), "source UDF collapse cost guard defaults true");
    current->set_conf_string("spark.sql.optimizer.avoidCollapseUDFWithExpensiveExpr", "false");
    check(!current->avoid_collapse_udf_with_expensive_expr(), "source UDF collapse cost config reads false");
    current->unset_conf("spark.sql.optimizer.avoidCollapseUDFWithExpensiveExpr");
    const auto fallback = optimizer->conf();
    auto outer = std::make_shared<sql::SQLConf>();
    auto inner = std::make_shared<sql::SQLConf>();
    const std::string key = "spark.sql.optimizer.maxIterations";
    outer->set_conf_string(key, "17");
    inner->set_conf_string(key, "29");
    sql::SQLConf::with_existing_conf(outer, [&] {
        check(optimizer->conf() == outer && optimizer->conf()->optimizer_max_iterations() == 17,
              "preconstructed Optimizer reads the current outer SQLConf");
        sql::SQLConf::with_existing_conf(inner, [&] {
            check(optimizer->conf() == inner && optimizer->conf()->optimizer_max_iterations() == 29,
                  "same Optimizer reads nested SQLConf rather than construction configuration");
            optimizer->conf()->set_conf_string(key, "31");
            check(inner->optimizer_max_iterations() == 31 && optimizer->conf()->optimizer_max_iterations() == 31,
                  "inherited conf exposes live updates to the active SQLConf");
        });
        check(optimizer->conf() == outer && optimizer->conf()->optimizer_max_iterations() == 17,
              "nested SQLConf exit restores outer identity and value");
        try {
            sql::SQLConf::with_existing_conf(inner, [&] {
                check(optimizer->conf()->optimizer_max_iterations() == 31, "nested scope retains its live update");
                throw std::runtime_error("configuration scope probe");
            });
        } catch (const std::runtime_error &error) {
            check(std::string(error.what()) == "configuration scope probe", "scope failure retains its identity");
        }
        check(optimizer->conf() == outer, "exceptional nested exit restores outer SQLConf");
    });
    check(optimizer->conf() == fallback, "outer scope exit restores the prior SQLConf");
    // The process host remains installed; SQLConf rejects a null runtime.
}
void project_consumer_behavior(const PlanningBorrow<const Rule<LogicalPlan>> &, const std::string &);
void native_batch_assembly() {
    auto unconfigured=make<BatchProbe>();
    bool missing_services = false;
    try { unconfigured->local_relation_early_batch(); }
    catch (const UnsupportedOptimizerPath &) { missing_services = true; }
    check(missing_services, "native LocalRelation group must not fabricate evaluator");
    unconfigured->check_missing();
    OptimizerSettings missing_evaluator_settings;
    missing_evaluator_settings.services=make<OptimizerServices>(OptimizerServices::Arguments{});
    bool missing_evaluator=false;
    try { make<BatchProbe>(missing_evaluator_settings)->local_relation_early_batch(); }
    catch(const std::invalid_argument &error) {
        missing_evaluator=std::string(error.what())=="LocalRelation conversion requires native evaluator";
    }
    check(missing_evaluator,"configured services without an evaluator preserve the rule preparation error");
    duckdb::DuckDB database(nullptr);
    auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    OptimizerServices::Arguments service_args;
    service_args.local_relations=make<lemo::NativeLocalRelationEvaluator>(connection);
    service_args.cross_join_enabled=false;
    service_args.with_expression.use_common_expr_id_for_alias=false;
    service_args.with_expression.testing=true;
    service_args.collapse_project.always_inline=true;
    service_args.limit_push_down.projection={7,true};
    service_args.set_operations=make<lemo::NativeSetOperationBackend>(connection);
    auto services=make<OptimizerServices>(service_args);
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "9");
    OptimizerSettings settings; settings.services = services;
    auto probe=make<BatchProbe>(settings);
    const auto replacements = probe->replace_operators_batch();
    const std::vector<std::string> replacement_names{"RewriteExceptAll", "RewriteIntersectAll",
        "ReplaceIntersectWithSemiJoin", "ReplaceExceptWithFilter", "ReplaceExceptWithAntiJoin",
        "ReplaceDistinctWithAggregate", "ReplaceDeduplicateWithAggregate"};
    check(replacements.rules.size() == replacement_names.size(), "complete seven-rule Replace Operators group");
    for (size_t i = 0; i < replacement_names.size(); ++i)
        check(replacements.rules.at(i)->rule_name() == "org.apache.spark.sql.catalyst.optimizer." + replacement_names[i],
            "Replace Operators preserves fixed source order");
    check(replacements.strategy.kind == Optimizer::Strategy::Kind::FixedPoint &&
        replacements.strategy.max_iterations == 9, "Replace Operators uses configured fixed point");
    const auto groups = probe->available();
    auto with_a = make<AttributeReference>("with_a", duckdb::LogicalType::INTEGER);
    auto with_b = make<AttributeReference>("with_b", duckdb::LogicalType::INTEGER);
    auto with_input = make<LocalRelation>(LogicalPlan::Attributes{with_a,with_b});
    auto with_def = make<CommonExpressionDef>(make<IsNull>(with_a),CommonExpressionId(37));
    auto with_ref = make<CommonExpressionRef>(*with_def);
    auto with_expr = make<With>(make<And>(with_ref,with_ref),With::Definitions{with_def});
    auto rewritten = cast<const Project>(groups.front().rules.front()->apply(
        make<Project>(Project::ProjectList{make<Alias>(with_expr,"x")},with_input)));
    auto with_lower = cast<const Project>(rewritten->child());
    check(with_lower && with_lower->project_list().back()->name()=="_common_expr_0",
        "actual batch preserves the nondefault common-expression alias naming option");
    auto wrong_def = make<CommonExpressionDef>(make<IsNull>(with_b),with_def->id());
    auto wrong_ref = make<CommonExpressionRef>(*wrong_def);
    auto wrong_expr = make<With>(make<And>(wrong_ref,wrong_ref),With::Definitions{wrong_def});
    bool with_rejected=false;
    try { groups.front().rules.front()->apply(make<Project>(Project::ProjectList{
        make<Alias>(with_expr,"x"),make<Alias>(wrong_expr,"y")},with_input)); }
    catch(const std::logic_error &) { with_rejected=true; }
    check(with_rejected,"actual batch preserves the testing check for conflicting common definitions");

    project_consumer_behavior(groups.at(3).rules.at(1),"CombineUnions");
    project_consumer_behavior(groups.at(16).rules.at(4),"CollapseProject");
    auto group_key=make<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    auto group_input=make<LocalRelation>(LogicalPlan::Attributes{group_key});
    auto group_only=make<Aggregate>(Expression::Children{group_key},Aggregate::AggregateList{group_key},group_input);
    auto rewritten_limit=cast<const GlobalLimit>(groups.at(16).rules.at(2)->apply(Limit::apply(literal(1),group_only)));
    const auto rewritten_pair=rewritten_limit ? Limit::unapply(*rewritten_limit) : std::nullopt;
    auto limit_projection=rewritten_pair ? cast<const Project>(rewritten_pair->second) : PlanningBorrow<const Project>{};
    check(limit_projection && limit_projection->projection_options().candidate_limit==7 &&
        !limit_projection->projection_options().empty_to_null_ordering_compatible,
        "RewriteSubquery LimitPushDown preserves supplied projection options and conservative ordering");

    const std::vector<std::string> names{"Rewrite With expression", "Eliminate Distinct", "Inline CTE",
        "Union", "LocalRelation early", "Pullup Correlated Expressions", "Subquery", "Aggregate", "Clean Up Temporary CTE Info",
        "Update CTE Relation Stats", "Join Reorder", "Eliminate Sorts", "Distinct Aggregate Rewrite", "LocalRelation",
        "Check Cartesian Products", "ReplaceUpdateFieldsExpression", "RewriteSubquery", "Infer Filters", "Push extra predicate through join", "Optimize One Row Plan", "NormalizeFloatingNumbers"};
    const std::vector<size_t> sizes{1, 1, 1, 3, 3, 3, 2, 2, 1, 1, 1, 2, 1, 3, 1, 1, 7, 2, 2, 1, 1};
    check(groups.size() == names.size() && sizes.size() == names.size(), "complete available group expectations");
    for (size_t i = 0; i < groups.size(); ++i) {
        check(groups.at(i).name == names[i] && groups.at(i).rules.size() == sizes[i], "original available batch names and group sizes");
        for (const auto &rule : groups.at(i).rules) check(bool(rule), "assembled groups contain actual rules");
    }
    check(groups.back().strategy.kind == Optimizer::Strategy::Kind::Once &&
        groups.back().rules.at(0)->rule_name() == "org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers",
        "native floating normalization retains its original Once group and concrete rule");
    check(groups.at(10).strategy.kind == Optimizer::Strategy::Kind::FixedPoint &&
        groups.at(10).strategy.max_iterations == 1, "CBO batch is FixedPoint(1), not Once");
    check(groups.at(7).strategy.max_iterations == 9 && groups.at(7).strategy.max_iterations_setting ==
        "spark.sql.optimizer.maxIterations", "normal fixed points use query configuration");
    const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    check(groups.at(3).rules.at(0)->rule_name() == prefix + "RemoveNoopOperators" &&
        groups.at(3).rules.at(1)->rule_name() == prefix + "CombineUnions" &&
        groups.at(3).rules.at(2)->rule_name() == prefix + "RemoveNoopUnion", "Union source order");
    check(groups.at(4).rules.at(0)->rule_name() == prefix + "ConvertToLocalRelation" &&
        groups.at(4).rules.at(1)->rule_name() == prefix + "PropagateEmptyRelation" &&
        groups.at(4).rules.at(2)->rule_name() == "org.apache.spark.sql.catalyst.analysis.UpdateAttributeNullability",
        "native conversion precedes empty propagation and nullability repair");
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
    auto input = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto agg = make<Aggregate>(Expression::Children{a, literal(7), a}, Aggregate::AggregateList{a}, input);
    auto aggregate=custom({probe->aggregate_batch()}, settings);
    auto reduced = cast<const Aggregate>(aggregate->execute(agg));
    check(reduced && reduced->grouping_expressions().size() == 1 &&
        reduced->grouping_expressions().at(0)->semantic_equals(*a), "real two-rule Aggregate batch removes constants and repetition");
    auto local_project = make<Project>(Project::ProjectList{a}, input);
    auto local=custom({probe->local_relation_early_batch()}, settings);
    auto converted = cast<const LocalRelation>(local->execute(local_project));
    check(converted && converted->max_rows() == 0 && converted->output().at(0)->expr_id() == a->expr_id(),
        "real early batch uses native evaluator while preserving empty output identity");
    bool rejected = false;
    auto join = make<Join>(row(), row(), make<Inner>(), std::nullopt, JoinHint{});
    try { custom({probe->check_cartesian_products_batch()}, settings)->execute(join); }
    catch (const CartesianProductError &) { rejected = true; }
    check(rejected, "query crossJoinEnabled setting reaches actual Cartesian checker");
    bool incomplete = false;
    try { probe->execute(row()); }
    catch (const std::invalid_argument &error) {
        incomplete = std::string(error.what()) == "EliminateOuterJoin requires native constant evaluation";
    }
    check(incomplete, "available native services cannot turn incomplete default into partial optimizer");
}
void explicit_native_assembly_exclusions() {
    const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    const std::string key = "spark.sql.optimizer.excludedRules";
    const auto conf = lemo::sql::internal::SQLConf::get();
    // All source rules have factories. Explicit exclusions still remove only
    // the selected optional rules, without changing either fixed-point round.
    const std::vector<std::string> missing{"OptimizeRand", "ReorderAssociativeOperator", "EliminateSerialization",
        "UnwrapCastInBinaryComparison", "OptimizeCsvJsonExprs", "NullPropagation", "PushFoldableIntoBranches"};
    const auto configure = [&](const std::vector<std::string> &names) {
        std::string text = " , ";
        for (const auto &name : names) text += prefix + name + ", ";
        conf->set_conf_string(key, text);
    };
    const auto refuses = [](const std::function<void()> &body, const std::string &feature) {
        try { body(); }
        catch (const UnsupportedOptimizerPath &error) {
            check(std::string(error.what()).find(feature) != std::string::npos, "refusal names the actual unavailable rule");
            return;
        }
        throw std::runtime_error("unavailable implementation accepted without explicit exclusion");
    };
    duckdb::DuckDB database(nullptr);
    auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    OptimizerServices::Arguments native_args;
    auto access=CurrentAccess::get();
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
    native_args.constant_evaluator=ConstantEvaluator::make(access,Captures(qualify_native(connection)),[](PlanningOwnerAccess &,const Captures &captures,const Expression::Ptr &e){
        return ConstantEvaluation::evaluated(lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_constant(e));
    });
    native_args.eliminate_outer_join.evaluate=native_args.constant_evaluator;
    native_args.scalar_subqueries.evaluator=native_args.constant_evaluator;
    native_args.window_functions=lemo::make_native_window_functions_backend(access,connection);
    auto native=make<OptimizerServices>(native_args);
    OptimizerSettings settings; settings.services = native;
    auto optimizer=make<BatchProbe>(settings);
    check(optimizer->operator_optimization_rule_set().size() == 53, "all fixed source Operator rule factories are assembled");
    for (const auto &required : missing) {
        auto excluded = missing;
        excluded.erase(std::remove(excluded.begin(), excluded.end(), required), excluded.end());
        configure(excluded);
        const auto rules = optimizer->operator_optimization_rule_set();
        check(rules.size() == 47, "restoring one optional rule preserves the source inventory");
        check(std::any_of(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == prefix + required; }),
            "the restored rule has its exact source identity");
    }
    configure(missing);
    const auto operators = optimizer->operator_optimization_rule_set();
    const std::vector<std::string> source_order{
        "PushProjectionThroughUnion",
        "PushProjectionThroughLimit",
        "ReorderJoin",
        "EliminateOuterJoin",
        "PushDownPredicates",
        "PushDownLeftSemiAntiJoin",
        "PushLeftSemiLeftAntiThroughJoin",
        "OptimizeJoinCondition",
        "LimitPushDown",
        "LimitPushDownThroughWindow",
        "ColumnPruning",
        "GenerateOptimization",
        "CollapseRepartition",
        "CollapseProject",
        "OptimizeWindowFunctions",
        "CollapseWindow",
        "EliminateOffsets",
        "EliminateLimits",
        "CombineUnions",
        "OptimizeRepartition",
        "EliminateWindowPartitions",
        "TransposeWindow",
        "NullPropagation",
        "RewriteNonCorrelatedExists",
        "NullDownPropagation",
        "ConstantPropagation",
        "FoldablePropagation",
        "OptimizeIn",
        "OptimizeRand",
        "ConstantFolding",
        "EliminateAggregateFilter",
        "ReorderAssociativeOperator",
        "LikeSimplification",
        "BooleanSimplification",
        "SimplifyConditionals",
        "PushFoldableIntoBranches",
        "SimplifyBinaryComparison",
        "ReplaceNullWithFalseInPredicate",
        "PruneFilters",
        "SimplifyCasts",
        "SimplifyCaseConversionExpressions",
        "RewriteCorrelatedScalarSubquery",
        "RewriteLateralSubquery",
        "EliminateSerialization",
        "RemoveRedundantAliases",
        "RemoveRedundantAggregates",
        "UnwrapCastInBinaryComparison",
        "RemoveNoopOperators",
        "OptimizeUpdateFields",
        "SimplifyExtractValueOps",
        "OptimizeCsvJsonExprs",
        "CombineConcats",
        "PushdownPredicatesAndPruneColumnsForCTEDef",
    };
    std::vector<std::string> expected;
    for (const auto &name : source_order)
        if (std::find(missing.begin(), missing.end(), name) == missing.end()) expected.push_back(prefix + name);
    check(operators.size() == 46 && operators.size() == expected.size(), "only the seven explicitly excluded optional source rules are absent");
    for (size_t i = 0; i < expected.size(); ++i)
        check(operators.at(i) && operators.at(i)->rule_name() == expected[i], "actual Operator order matches fixed Spark");
    const auto batches = optimizer->operator_optimization_batches();
    check(batches.size() == 4 && batches.at(0).name == "Operator Optimization before Inferring Filters" &&
        batches.at(2).name == "Operator Optimization after Inferring Filters" && batches.at(0).rules == batches.at(2).rules,
        "both fixed-point rounds share concrete rule objects in source order");
    check(batches.at(0).strategy.kind == Optimizer::Strategy::Kind::FixedPoint &&
        batches.at(1).strategy.kind == Optimizer::Strategy::Kind::Once, "Operator and Infer Filters strategies retained");
    auto extension_calls=make<Counter>();
    auto extension = make<TraceRule>("native.assembly.extension", extension_calls);
    optimizer->add_extension(extension);
    const auto extended = optimizer->operator_optimization_batches();
    check(!extended.at(0).rules.empty() && extended.at(0).rules.back() == extension && extended.at(2).rules == extended.at(0).rules,
        "source extension remains after native built-ins and is shared across both rounds");
    auto boolean = make<And>(make<Literal>(duckdb::Value::BOOLEAN(true)),
        make<Literal>(duckdb::Value::BOOLEAN(false)));
    auto actual=custom({extended.at(0), extended.at(2)}, settings);
    auto optimized = cast<const Project>(actual->execute(project(boolean)));
    check(bool(optimized), "real Operator batches preserve the result projection");
    auto value = cast<const Literal>(
        cast<const Alias>(optimized->project_list()[0])->child());
    check(value && value->value() == duckdb::Value::BOOLEAN(false) && extension_calls->value() >= 2,
        "real native rules simplify the boolean plan and execute both extension rounds");
    auto protected_exclusions = missing;
    protected_exclusions.insert(protected_exclusions.end(), {"RewriteCorrelatedScalarSubquery", "RewriteLateralSubquery"});
    configure(protected_exclusions);
    check(optimizer->operator_optimization_rule_set().size() == operators.size(), "protected lowering cannot avoid construction");
    auto no_scalar_args=native_args;no_scalar_args.scalar_subqueries.evaluator={};
    auto no_scalar=make<OptimizerServices>(no_scalar_args);
    OptimizerSettings required_service; required_service.services = no_scalar;
    bool required_rejected = false;
    try { make<BatchProbe>(required_service)->operator_optimization_rule_set(); }
    catch (const std::invalid_argument &error) {
        required_rejected = std::string(error.what()).find("scalar rewrite requires native constant evaluator") != std::string::npos;
    }
    check(required_rejected, "protected lowering still requires its real service despite exclusion request");
    configure({"DecimalAggregates"});
    check(optimizer->decimal_optimizations_batch().rules.empty(), "excluded Decimal group contains no placeholder");
    conf->unset_conf(key);
    refuses([&] { optimizer->decimal_optimizations_batch(); }, "DecimalAggregates");
    const std::vector<std::string> objects{"EliminateMapObjects", "CombineTypedFilters", "ObjectSerializerPruning", "ReassignLambdaVariableID"};
    configure(objects);
    auto object_rules = optimizer->object_expressions_optimization_batch().rules;
    check(object_rules.size() == objects.size(), "object batch constructs the complete source rules before central exclusion filtering");
    for (size_t i = 0; i < objects.size(); ++i)
        check(object_rules.at(i)->rule_name() == prefix + objects[i], "object rules retain source batch order");
    conf->unset_conf(key);
    check(optimizer->object_expressions_optimization_batch().rules.size() == 4,
        "object rule algorithms assemble without a placeholder or native executor requirement");
    configure({"ReplaceExceptWithFilter"});
    refuses([&] { optimizer->replace_operators_batch(); }, "native set-operation backend");
    check(!optimizer->excluded_rules_for_assembly().count(prefix + "ReplaceExceptWithFilter"), "required lowering remains protected");
    auto complete_args = native_args;
    complete_args.set_operations = make<lemo::NativeSetOperationBackend>(connection);
    OptimizerSettings complete_settings;
    complete_settings.services = make<OptimizerServices>(complete_args);
    auto complete = make<BatchProbe>(complete_settings)->replace_operators_batch();
    check(complete.rules.size() == 7 && complete.rules.at(3)->rule_name() == prefix + "ReplaceExceptWithFilter",
        "protected rule remains constructed with its actual backend despite exclusion request");
    auto no_window_args=native_args;no_window_args.window_functions={};
    auto no_window=make<OptimizerServices>(no_window_args);
    OptimizerSettings absent; absent.services = no_window; auto missing_backend=make<BatchProbe>(absent);
    auto excluded_window = missing; excluded_window.push_back("OptimizeWindowFunctions"); configure(excluded_window);
    check(missing_backend->operator_optimization_rule_set().size() == operators.size() - 1,
        "explicit exclusion precedes optional native backend construction");
    configure(missing);
    bool missing_service = false;
    try { missing_backend->operator_optimization_rule_set(); }
    catch (const std::invalid_argument &error) { missing_service = std::string(error.what()).find("native window backend") != std::string::npos; }
    check(missing_service, "native construction errors are not swallowed as inapplicability");
    conf->unset_conf(key);
    check(optimizer->operator_optimization_rule_set().size() == 53, "all fixed source Operator rule factories are assembled");
}
class AssemblySnapshotProbe final : public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<bool>fields;};friend struct NodeFactory<AssemblySnapshotProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{}),{false}};}
public:
    AssemblySnapshotProbe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    void set_fail()const{fields_.get<0>()=true;}
    std::vector<Batch>default_batches()const override{conf()->unset_conf("spark.sql.optimizer.excludedRules");if(fields_.get<0>())throw std::runtime_error("assembly snapshot probe");return {decimal_optimizations_batch()};}
    using Optimizer::batches;using Optimizer::decimal_optimizations_batch;
private:mutable PlanningFields<bool>fields_;
};
void assembly_exclusion_snapshot() {
    const auto conf = lemo::sql::internal::SQLConf::get();
    const std::string key = "spark.sql.optimizer.excludedRules";
    const std::string rule = "org.apache.spark.sql.catalyst.optimizer.DecimalAggregates";
    auto probe=make<AssemblySnapshotProbe>();
    conf->set_conf_string(key, rule);
    check(probe->batches().at(0).rules.empty(), "assembly freezes exclusions despite collaborator config changes");
    bool rejected = false;
    try { probe->batches(); } catch (const UnsupportedOptimizerPath &) { rejected = true; }
    check(rejected, "next assembly reads new configuration");
    conf->set_conf_string(key, rule); probe->set_fail();
    bool assembly_failed = false;
    try { probe->batches(); } catch (const std::runtime_error &error) {
        assembly_failed = true;
        check(std::string(error.what()) == "assembly snapshot probe", "assembly failure retains its error");
    }
    check(assembly_failed, "assembly failure must propagate to its caller");
    rejected = false;
    try { probe->decimal_optimizations_batch(); } catch (const UnsupportedOptimizerPath &) { rejected = true; }
    check(rejected, "failed assembly restores exclusion scope before independent construction");
}
void exclusion_and_flattening() {
    static_assert(std::is_abstract_v<Optimizer>);
    auto a_calls=make<Counter>(),b_calls=make<Counter>(),c_calls=make<Counter>();
    auto a = make<TraceRule>("optional.a", a_calls);
    auto b = make<TraceRule>("optional.b", b_calls);
    const std::string protected_name = "org.apache.spark.sql.catalyst.optimizer.Optimizer$FinishAnalysis";
    auto required = make<TraceRule>(protected_name, c_calls);
    using Batch = Optimizer::Batch;
    const auto strategy = Optimizer::fixed_point(7, false, "test.maximum");
    const std::vector<Batch> original{{"first", strategy, {a, required, b}}, {"removed", Optimizer::once, {a}}, {"custom empty", Optimizer::once, {}}};
    auto logs=make<Log>();
    const auto configuration = lemo::sql::internal::SQLConf::get();
    const std::string exclusion_key = "spark.sql.optimizer.excludedRules";
    configuration->set_conf_string(exclusion_key, ", optional.a, missing, " + protected_name + ",optional.a, ");
    OptimizerSettings settings;
    {auto access=CurrentAccess::get();using Captures=std::tuple<PlanningBorrow<const Log>>;
        settings.log_sink=decltype(settings.log_sink)::make(access,Captures(logs),[](PlanningOwnerAccess &,const Captures &captures,PlanChangeLogLevel level,const std::string &text){std::get<0>(captures)->entries().emplace_back(level,text);});}
    auto opt=custom(original, settings);
    const auto batches = opt->batches();
    check(batches.size() == 2 && batches.at(0).name == "first" && batches.at(1).name == "custom empty", "remove all occurrences and fully excluded batch, preserve pre-existing empty batch");
    check(batches.at(0).rules == Optimizer::RuleList({required, b}) && batches.at(0).strategy.max_iterations == 7 &&
        batches.at(0).strategy.max_iterations_setting == "test.maximum", "preserve retained order and complete strategy");
    check(logs->entries().size() == 4 && logs->entries().at(0).first == PlanChangeLogLevel::Warn, "one protected warning, two removed occurrences and one removed batch");
    check(logs->entries().at(0).second.find(protected_name) != std::string::npos &&
        logs->entries().at(1).first == PlanChangeLogLevel::Info &&
        logs->entries().at(1).second.find("optional.a") != std::string::npos &&
        logs->entries().at(1) == logs->entries().at(2) &&
        logs->entries().at(3).first == PlanChangeLogLevel::Info &&
        logs->entries().at(3).second.find("batch 'removed'") != std::string::npos,
        "exclusion log retains protected warning then occurrence and removed-batch order");
    opt->execute(row());
    check(a_calls->value() == 0 && b_calls->value() == 1 && c_calls->value() == 1, "excluded optional rule never executes, required fixture does");
    configuration->set_conf_string(exclusion_key, "optional.b");
    const auto changed_batches = opt->batches();
    check(changed_batches.size() == original.size() &&
        changed_batches.at(0).rules == Optimizer::RuleList({a, required}) &&
        batches.at(0).rules == Optimizer::RuleList({required, b}),
        "same Optimizer reassembles from live exclusions while prior batches retain their snapshot");
    opt->execute(row());
    check(a_calls->value() == 2 && b_calls->value() == 1 && c_calls->value() == 2,
        "updated exclusions change actual execution on the same Optimizer");
    configuration->unset_conf(exclusion_key);
    check(opt->batches().at(0).rules == original[0].rules && opt->batches().size() == original.size(),
        "clearing exclusions restores the same Optimizer default batches");
    opt->execute(row());
    check(a_calls->value() == 4 && b_calls->value() == 2 && c_calls->value() == 3,
        "clearing exclusions restores actual optional rule execution");
    auto unconfigured=custom(original);
    check(unconfigured->batches().size() == original.size() && unconfigured->protected_calls() == 0 && unconfigured->default_calls() == 1,
        "no exclusion config returns subclass batches directly without non-excludable lookup");
    configuration->set_conf_string(exclusion_key, std::string("\x01") + " , \t,\n");
    auto empty_config=custom(original);
    check(empty_config->batches().size() == original.size() && empty_config->protected_calls() == 0, "Java trim and empty token semantics");
    configuration->set_conf_string(exclusion_key, "optional.a, optional.b");
    auto protected_custom=custom(original, {}, std::vector<std::string>{"optional.a"});
    check(protected_custom->batches().at(0).rules == Optimizer::RuleList({a, required}), "custom nonExcludableRules override retains exact identities");
    const auto flat = Optimizer::flatten_batches({original[0], std::vector<Batch>{original[1], original[2]}, std::vector<Batch>{}});
    check(flat.size() == 3 && flat.at(0).name == "first" && flat.at(1).name == "removed" && flat.at(2).rules.empty(), "one-level typed flatten preserves order and empty batches");
    const auto names = unconfigured->Optimizer::non_excludable_rules();
    check(names.size() == 16 && names.front() == protected_name && names.back() == "org.apache.spark.sql.catalyst.optimizer.Optimizer$OptimizeSubqueries", "fixed source non-excludable list");
    check(unconfigured->excluded_once_batches() == std::set<std::string>({"PartitionPruning", "RewriteSubquery", "Extract Python UDFs", "Infer Filters"}), "source Once exemptions");
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "23");
    auto configured=custom({}); const auto fixed = configured->optimizer_fixed_point();
    check(fixed.max_iterations == 23 && !fixed.error_on_exceed && fixed.max_iterations_setting == "spark.sql.optimizer.maxIterations", "optimizer fixed point has its source configuration and defaults");
    try { make<UnassembledOptimizer>(settings)->execute(row()); throw std::logic_error("reduced default optimizer accepted"); }
    catch (const UnsupportedOptimizerPath &) {}
    configuration->set_conf_string(exclusion_key, "missing");
    try {
        custom({{"invalid", Optimizer::once, {nullptr}}})->execute(row());
        throw std::logic_error("null rule accepted");
    } catch (const std::invalid_argument &e) {
        check(std::string(e.what()) == "null Catalyst rule", "exclusion preserves RuleExecutor null-rule rejection");
    }
}
void real_rule_and_validation() {
    auto access=CurrentAccess::get();
    const auto boolean = make<And>(Literal::true_literal(), Literal::true_literal());
    auto plan = project(boolean);
    const auto simplify = make<BooleanSimplification>();
    OptimizerSettings checked; checked.rule_executor.testing = true;
    auto optimizer=custom({{"boolean", Optimizer::once, {simplify}}}, checked);
    auto optimized = cast<const Project>(optimizer->execute(plan));
    check(optimized && cast<const Alias>(optimized->project_list()[0])->child()->fast_equals(*Literal::true_literal()), "real rule executes under full optimizer validation");
    const auto configuration = lemo::sql::internal::SQLConf::get();
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", simplify->rule_name());
    check(optimizer->execute(plan) == plan, "optional optimization disabled retains legal original plan");
    configuration->unset_conf("spark.sql.optimizer.excludedRules");
    check(optimizer->execute(plan)->fast_equals(*optimized),
        "same real Optimizer resumes BooleanSimplification after clearing exclusions");
    auto invalid = make<Project>(Project::ProjectList{make<AttributeReference>("missing", duckdb::LogicalType::INTEGER)}, row());
    try { optimizer->execute(invalid); throw std::logic_error("dangling input accepted"); }
    catch (const PlanValidationError &e) { check(std::string(e.what()).find("dangling") != std::string::npos, "full input validation precedes rule execution"); }
    auto calls=make<Counter>();
    auto unresolved = make<TraceRule>("fixture.unresolved", calls, Action::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Plan &) -> Plan {
        return make<Project>(Project::ProjectList{UnresolvedAttribute::quoted("x")}, row());
    }));
    OptimizerSettings light; light.rule_executor.full_validation = false;
    try { custom({{"break", Optimizer::fixed_point(1), {unresolved}}}, light)->execute(plan); throw std::logic_error("unresolved result accepted"); }
    catch (const PlanValidationError &e) { check(std::string(e.what()).find("became unresolved") != std::string::npos, "lightweight validation remains active without full validation"); }
    duckdb::DuckDB db(nullptr);auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db));
    auto native_checks=make<Counter>();
    using GroupCaptures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const Counter>>;
    checked.grouping_type_check=ExprUtils::GroupingTypeCheck::make(access,GroupCaptures(qualify_native(connection),native_checks),[](PlanningOwnerAccess &,const GroupCaptures &captures,const duckdb::LogicalType &type){++std::get<1>(captures)->value();return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).check_grouping_type(type);});
    auto attr = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto aggregate = make<Aggregate>(Expression::Children{attr}, Aggregate::AggregateList{attr}, make<LocalRelation>(LogicalPlan::Attributes{attr}));
    auto native=custom({}, checked);
    check(!native->validate_plan_changes(aggregate, aggregate) && native_checks->value() == 1, "full validation consumes genuine native grouping capability");
    check(!native->validate_plan_changes_lightweight(aggregate, aggregate) && native_checks->value() == 1, "lightweight validation preserves its distinct scope");
}
class LiveOptimizer final : public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<cppgc::Member<const Rule<LogicalPlan>>>fields;};friend struct NodeFactory<LiveOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Rule<LogicalPlan>> rule,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings)),{access.member(rule)}};}
public:
    LiveOptimizer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    using Optimizer::batches;
    std::vector<Batch>default_batches()const override{auto access=CurrentAccess::get();return {{"live decrement",optimizer_fixed_point(),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const Rule<LogicalPlan>>>fields_;
};
void iterations_and_once() {
    auto access=CurrentAccess::get();
    auto decrements=make<Counter>();
    auto decrement = make<TraceRule>("fixture.decrement", decrements, Action::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Plan &p) -> Plan {
        const auto proj = cast<const Project>(p);
        const auto alias = cast<const Alias>(proj->project_list()[0]);
        const auto number = cast<const Literal>(alias->child())->value().GetValue<int32_t>();
        if (number <= 0) return p;
        auto named = cast<const NamedExpression>(alias->with_new_children({literal(number - 1)}));
        return make<Project>(Project::ProjectList{named}, proj->child());
    }));
    lemo::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "2");
    OptimizerSettings settings; settings.rule_executor.testing = true;
    auto probe=custom({}, settings);
    try { custom({{"decrement", probe->optimizer_fixed_point(), {decrement}}}, settings)->execute(project(literal(4))); throw std::logic_error("iteration limit bypassed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()).find("spark.sql.optimizer.maxIterations") != std::string::npos, "source optimizer iteration config appears in actual limit failure"); }
    check(decrements->value() == 2, "source fixed-point limit controls actual rule execution");
    // Reassemble through the real Optimizer::batches on every execute, as Spark does.
    auto live=make<LiveOptimizer>(decrement,settings);
    const auto first_batch = live->batches().at(0);
    auto configuration = live->conf();
    configuration->set_conf_string("spark.sql.optimizer.maxIterations", "3");
    check(first_batch.strategy.max_iterations == 2 && live->batches().at(0).strategy.max_iterations == 3,
          "same Optimizer reassembles with live configuration while earlier batch retains its limit");
    decrements->value() = 0;
    try { live->execute(project(literal(4))); throw std::logic_error("updated iteration limit bypassed"); }
    catch (const std::runtime_error &e) {
        check(std::string(e.what()).find("spark.sql.optimizer.maxIterations") != std::string::npos,
              "updated live limit retains source configuration failure");
    }
    check(decrements->value() == 3, "same Optimizer executes the updated three-iteration budget");
    configuration->set_conf_string("spark.sql.optimizer.maxIterations", "6");
    decrements->value() = 0;
    auto converged = cast<const Project>(live->execute(project(literal(4))));
    check(bool(converged), "updated live budget retains Project shape");
    auto value = cast<const Literal>(
        cast<const Alias>(converged->project_list()[0])->child());
    check(value && value->value().GetValue<int32_t>() == 0 && decrements->value() == 5,
          "same Optimizer converges after raising the live execution budget");

    auto increments=make<Counter>();
    auto increment = make<TraceRule>("fixture.increment", increments, Action::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Plan &p) -> Plan {
        const auto proj = cast<const Project>(p);
        const auto alias = cast<const Alias>(proj->project_list()[0]);
        const auto n = cast<const Literal>(alias->child())->value().GetValue<int32_t>();
        auto named = cast<const NamedExpression>(alias->with_new_children({literal(n + 1)}));
        return make<Project>(Project::ProjectList{named}, proj->child());
    }));
    custom({{"Infer Filters", Optimizer::once, {increment}}}, settings)->execute(project(literal(0)));
    check(increments->value() == 1, "source exempt Once batch runs exactly once in testing");
    try { custom({{"ordinary", Optimizer::once, {increment}}}, settings)->execute(project(literal(0))); throw std::logic_error("Once idempotence bypassed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()).find("idempotence is broken") != std::string::npos, "ordinary Once still enforces testing idempotence"); }
}
void cte_stats() {
    auto attr = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto source = make<LocalRelation>(LogicalPlan::Attributes{attr});
    auto one = make<CTERelationDef>(source, 1);
    auto ref1 = make<CTERelationRef>(1, true, source->output(), false);
    auto two = make<CTERelationDef>(ref1, 2);
    auto ref2 = make<CTERelationRef>(2, true, source->output(), false);
    auto original = make<WithCTE>(ref2, WithCTE::Definitions{one, two});
    auto update=make<Optimizer::UpdateCTERelationStats>();
    auto result = cast<const WithCTE>(update->apply(original));
    auto first_ref = cast<const CTERelationRef>(result->cte_defs().at(1)->child());
    auto final_ref = cast<const CTERelationRef>(result->plan());
    check(first_ref && final_ref && first_ref->stats_opt() && final_ref->stats_opt() &&
        *first_ref->stats_opt() == one->stats({}) && *final_ref->stats_opt() == result->cte_defs().at(1)->stats({}), "definition-order stats flow through CTE reference chain");
    check(!ref1->stats_opt() && !ref2->stats_opt(), "original CTE descriptors unmodified");
    auto unknown = make<CTERelationRef>(99, true, source->output(), false, Statistics(77));
    check(update->apply(unknown) == unknown && update->apply(source) == source, "unknown ref keeps existing stats and CTE-free root is untouched");
    auto subroot = make<Subquery>(original, false);
    check(update->apply(subroot) == subroot, "Subquery root bypasses stats update");
    auto scalar = make<ScalarSubquery>(ref1);
    auto embedded = make<WithCTE>(project(scalar), WithCTE::Definitions{one});
    auto nested = cast<const WithCTE>(update->apply(embedded));
    auto nested_project = cast<const Project>(nested->plan());
    auto updated_scalar = cast<const ScalarSubquery>(cast<const Alias>(nested_project->project_list()[0])->child());
    check(updated_scalar && cast<const CTERelationRef>(updated_scalar->plan())->stats_opt().has_value(), "CTE stats map explicitly crosses expression subquery boundary");
    check(update->apply(ref1) == ref1, "statistics map is fresh for every apply");
}
void local_relation_service_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const bool materialize : {false,true}) {
        std::weak_ptr<duckdb::Connection> connection_lifetime;
        auto owner_root=heap.export_root([&](PlanningOwnerAccess &) {
            auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            connection_lifetime=connection.get();
            OptimizerServices::Arguments args;
            args.local_relations=make<lemo::NativeLocalRelationEvaluator>(connection);
            args.materialize_nonempty_zero_column_relations=materialize;
            OptimizerSettings settings;
            settings.services=make<OptimizerServices>(std::move(args));
            return make<BatchProbe>(std::move(settings));
        });
        heap.collect();
        check(!connection_lifetime.expired(),"query service retains the native evaluator across frames");
        auto rule_root=heap.export_root([&](PlanningOwnerAccess &access) {
            const auto batch=access.borrow(owner_root)->local_relation_early_batch();
            check(batch.name=="LocalRelation early" && batch.rules.size()==3 &&
                batch.strategy.kind==Optimizer::Strategy::Kind::FixedPoint,
                "on-demand local assembly preserves the actual batch contract");
            return batch.rules.at(0);
        });
        owner_root={};
        heap.collect();
        check(!connection_lifetime.expired(),"assembled local rule alone retains its native evaluator");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto input_connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto result=input_connection.get()->Query("SELECT 7::INTEGER AS a UNION ALL SELECT 11::INTEGER");
            check(!result->HasError(),"fixed local input query succeeds");
            std::vector<duckdb::unique_ptr<duckdb::DataChunk>> chunks;
            std::vector<std::reference_wrapper<duckdb::DataChunk>> refs;
            while(auto chunk=result->Fetch()) { refs.emplace_back(*chunk); chunks.push_back(std::move(chunk)); }
            auto data=lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(
                input_connection,result->GetTypes(),refs));
            auto a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER,false);
            auto input=make<LocalRelation>(LogicalPlan::Attributes{a},data);
            auto rule=access.borrow(rule_root);
            auto projected=cast<const LocalRelation>(rule->apply(make<Project>(Project::ProjectList{
                make<Alias>(literal(42),"answer")},input)));
            check(projected && projected->output().size()==1 && projected->output().at(0)->name()=="answer",
                "retained actual rule invokes native projection with the requested output");
            std::vector<int32_t> values;
            lemo::native_local_relation_data(*projected->data())->for_each_chunk([&](const duckdb::DataChunk &chunk) {
                for(duckdb::idx_t row=0;row<chunk.size();++row)
                    values.push_back(chunk.GetValue(0,row).GetValue<int32_t>());
            });
            check(values==std::vector<int32_t>({42,42}),"native evaluator preserves both input rows and the fixed projection value");
            auto empty_project=make<Project>(Project::ProjectList{},input);
            auto empty_result=rule->apply(empty_project);
            if(materialize) {
                auto local=cast<const LocalRelation>(empty_result);
                check(local && local->output().empty() && local->data()->row_count()==2,
                    "enabled zero-column materialization preserves multiplicity");
            } else {
                check(empty_result==empty_project,"disabled zero-column materialization retains the original legal plan");
            }
        });
        rule_root={};
        heap.collect();
        check(connection_lifetime.expired(),"final rule release frees its native evaluator connection");
    }
}

void empty_relation_service_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    heap.invoke([&](PlanningOwnerAccess &) {
        auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        OptimizerServices::Arguments args;
        args.local_relations=make<lemo::NativeLocalRelationEvaluator>(connection);
        OptimizerSettings settings;
        settings.services=make<OptimizerServices>(std::move(args));
        auto batch=make<BatchProbe>(std::move(settings))->local_relation_early_batch();
        auto rule=batch.rules.at(1);
        auto left=make<Project>(Project::ProjectList{make<Alias>(literal(7),"a")},make<OneRowRelation>());
        auto b=make<AttributeReference>("b",duckdb::LogicalType::INTEGER,false);
        auto empty=make<LocalRelation>(LogicalPlan::Attributes{b});
        auto inner=make<Join>(left,empty,make<Inner>());
        auto result=cast<const LocalRelation>(rule->apply(inner));
        check(result && result->max_rows()==0 && result->output().size()==2,
            "actual empty propagation without Cast supports paths that need no typed NULL");
        auto outer=make<Join>(left,empty,make<LeftOuter>());
        bool rejected=false;
        try { rule->apply(outer); }
        catch(const std::logic_error &error) {
            rejected=std::string(error.what())=="native Cast binding is not configured";
        }
        check(rejected,"actual empty propagation rejects a missing Cast only when typed NULL is required");
        check(cast<const LocalRelation>(rule->apply(inner))->max_rows()==0,
            "missing Cast failure leaves the rule usable on its supported path");
    });
    heap.collect();
    std::weak_ptr<duckdb::Connection> connection_lifetime;
    auto owner_root=heap.export_root([&](PlanningOwnerAccess &access) {
        auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        connection_lifetime=connection.get();
        OptimizerServices::Arguments args;
        args.local_relations=make<lemo::NativeLocalRelationEvaluator>(connection);
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
        args.cast=CastSupport::CastFactory::make(access,Captures(qualify_native(connection)),
            [](PlanningOwnerAccess &access,const Captures &captures,Expression::Ptr child,duckdb::LogicalType type) {
                return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).bind_cast(
                    NodeFactory<Cast>::make(access,std::move(child),std::move(type)));
            });
        args.alias_projection.candidate_limit=7;
        args.alias_projection.empty_to_null_ordering_compatible=true;
        OptimizerSettings settings;
        settings.services=make<OptimizerServices>(std::move(args));
        return make<BatchProbe>(std::move(settings));
    });
    heap.collect();
    check(!connection_lifetime.expired(),"query service retains the Cast callback captures across frames");
    auto rule_root=heap.export_root([&](PlanningOwnerAccess &access) {
        return access.borrow(owner_root)->local_relation_early_batch().rules.at(1);
    });
    owner_root={};
    heap.collect();
    check(!connection_lifetime.expired(),"empty propagation rule alone retains the native callback capture");
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto left=make<Project>(Project::ProjectList{make<Alias>(literal(7),"a")},make<OneRowRelation>());
        auto b=make<AttributeReference>("b",duckdb::LogicalType::INTEGER,false);
        auto empty=make<LocalRelation>(LogicalPlan::Attributes{b});
        auto outer=make<Join>(left,empty,make<LeftOuter>());
        auto projected=cast<const Project>(access.borrow(rule_root)->apply(outer));
        check(projected && projected->child()==left && projected->project_list().size()==2,
            "actual retained rule replaces empty outer side with a projection over the preserved side");
        check(projected->output().at(0)->expr_id()==left->output().at(0)->expr_id() &&
            projected->output().at(1)->expr_id()==b->expr_id() && projected->output().at(1)->name()=="b",
            "outer NULL projection preserves both output identities and the empty-side name");
        auto alias=cast<const Alias>(projected->project_list()[1]);
        auto bound=alias ? cast<const Cast>(alias->child()) : PlanningBorrow<const Cast>{};
        auto null_value=bound ? cast<const Literal>(bound->child()) : PlanningBorrow<const Literal>{};
        check(bound && bound->mode()==CastMode::Native && bound->resolved() && bound->binding_matches_input() &&
            bound->data_type()==duckdb::LogicalType::INTEGER && null_value && null_value->value().IsNull(),
            "retained callback binds an actual native INTEGER Cast of NULL");
        auto value=lemo::CatalystExpressionCompiler(*connection_lifetime.lock(),AttributeSeq({})).evaluate_constant(bound);
        check(value.type()==duckdb::LogicalType::INTEGER && value.IsNull(),"native bound NULL evaluates with its target type");
        check(projected->projection_options().candidate_limit==7 &&
            !projected->projection_options().empty_to_null_ordering_compatible,
            "actual batch preserves the nondefault projection limit and the rule's conservative ordering override");
    });
    rule_root={};
    heap.collect();
    check(connection_lifetime.expired(),"final rule root releases the Cast callback and its native capture");
}

void project_consumer_behavior(const PlanningBorrow<const Rule<LogicalPlan>> &rule, const std::string &name) {
    auto a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER,false);
    auto b=make<AttributeReference>("b",duckdb::LogicalType::INTEGER,false);
    auto input=make<LocalRelation>(LogicalPlan::Attributes{a,b});
    if(name=="CollapseProject") {
        auto lower=make<Project>(Project::ProjectList{make<Alias>(make<IsNull>(a),"v")},input);
        auto v=lower->output()[0];
        auto upper=make<Project>(Project::ProjectList{make<Alias>(v,"x"),make<Alias>(v,"y")},lower);
        auto control_input=make<LocalRelation>(LogicalPlan::Attributes{a,b});
        auto control_lower=make<Project>(Project::ProjectList{make<Alias>(make<IsNull>(a),"v")},control_input);
        auto control_v=control_lower->output()[0];
        auto control_upper=make<Project>(Project::ProjectList{
            make<Alias>(control_v,"x"),make<Alias>(control_v,"y")},control_lower);
        auto conservative=cast<const Project>(make<CollapseProject>()->apply(control_upper));
        check(conservative && conservative->child()==control_lower,
            "default inline policy retains the repeated noncheap producer as a counterexample");
        auto result=cast<const Project>(rule->apply(upper));
        check(result && result->child()==input && result->output().size()==2 &&
            result->output()[0]->expr_id()==upper->output()[0]->expr_id() &&
            result->output()[1]->expr_id()==upper->output()[1]->expr_id(),
            "actual CollapseProject preserves nondefault always_inline and output identities");
    } else if(name=="CombineUnions") {
        auto lower=make<Project>(Project::ProjectList{make<Alias>(a,"v")},input);
        auto upper=make<Project>(Project::ProjectList{make<Alias>(lower->output()[0],"x")},lower);
        auto other=make<LocalRelation>(LogicalPlan::Attributes{make<AttributeReference>("other",duckdb::LogicalType::INTEGER,false)});
        auto result=cast<const Union>(rule->apply(make<Union>(upper,other)));
        auto collapsed=result ? cast<const Project>(result->children()[0]) : PlanningBorrow<const Project>{};
        check(result && result->children().size()==2 && collapsed && collapsed->child()==input &&
            collapsed->output()[0]->expr_id()==upper->output()[0]->expr_id(),
            "actual CombineUnions uses its retained collapse helper and preserves branch identity");
    } else {
        auto definition=make<CTERelationDef>(input);
        auto reference=make<CTERelationRef>(definition->id(),true,definition->output(),false);
        auto body=make<Project>(Project::ProjectList{reference->output()[0]},reference);
        auto result=cast<const WithCTE>(rule->apply(make<WithCTE>(body,WithCTE::Definitions{definition})));
        check(result && result->cte_defs().size()==1 && result->cte_defs()[0]->output().size()==1 &&
            result->cte_defs()[0]->output()[0]->expr_id()==a->expr_id(),
            "actual CTE consumer prunes the unused producer column with its retained operation helper");
    }
}
void project_consumer_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    const std::vector<std::string> names{"CollapseProject","CombineUnions","PushdownPredicatesAndPruneColumnsForCTEDef"};
    for(const auto &name:names) {
        std::weak_ptr<duckdb::Connection> connection_lifetime;
        auto rule_root=heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf=lemo::sql::internal::SQLConf;
            Conf::ExistingScope conf_scope(std::make_shared<Conf>());
            auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            connection_lifetime=connection.get();
            using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator=ConstantEvaluator::make(access,Captures(qualify_native(connection)),
                [](PlanningOwnerAccess &,const Captures &captures,const Expression::Ptr &expression) {
                    return ConstantEvaluation::evaluated(lemo::CatalystExpressionCompiler(
                        *std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_constant(expression));
                });
            args.eliminate_outer_join.evaluate=args.constant_evaluator;
            args.scalar_subqueries.evaluator=args.constant_evaluator;
            args.window_functions=lemo::make_native_window_functions_backend(access,connection);
            args.collapse_project.constant_evaluator=args.constant_evaluator;
            args.collapse_project.always_inline=true;
            OptimizerSettings settings;
            settings.services=make<OptimizerServices>(std::move(args));
            auto probe=make<BatchProbe>(std::move(settings));
            const auto rules=probe->operator_optimization_rule_set();
            const auto full_name="org.apache.spark.sql.catalyst.optimizer."+name;
            const auto found=std::find_if(rules.begin(),rules.end(),[&](const auto &rule){return rule->rule_name()==full_name;});
            check(found!=rules.end(),"actual Operator assembly publishes the selected Project consumer");
            const auto selected=*found;
            const auto conf=lemo::sql::internal::SQLConf::get();
            conf->set_conf_string("spark.sql.optimizer.excludedRules",full_name);
            const auto excluded=probe->operator_optimization_rule_set();
            conf->unset_conf("spark.sql.optimizer.excludedRules");
            check(excluded.size()+1==rules.size() && std::none_of(excluded.begin(),excluded.end(),
                [&](const auto &rule){return rule->rule_name()==full_name;}),
                "each optional Project consumer still honors construction-time exclusion");
            return selected;
        });
        heap.collect();
        check(!connection_lifetime.expired(),"selected Project consumer alone retains its callback graph after optimizer collection");
        heap.invoke([&](PlanningOwnerAccess &access){project_consumer_behavior(access.borrow(rule_root),name);});
        rule_root={};heap.collect();
        check(connection_lifetime.expired(),"last selected Project consumer root releases its callback connection");
    }
}

void arithmetic_consumer_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for(const auto &name:std::vector<std::string>{"ConstantFolding","ReorderAssociativeOperator"}) {
        for(const bool prevent_count_bug:{false,true}) {
            if(name=="ReorderAssociativeOperator" && prevent_count_bug) continue;
            std::weak_ptr<duckdb::Connection> lifetime;
            auto rule_root=heap.export_root([&](PlanningOwnerAccess &access) {
                using Conf=lemo::sql::internal::SQLConf;
                Conf::ExistingScope conf_scope(std::make_shared<Conf>());
                auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                lifetime=connection.get();
                using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
                const Captures captures{qualify_native(connection)};
                OptimizerServices::Arguments args;
                args.constant_evaluator=ConstantEvaluator::make(access,captures,
                    [](PlanningOwnerAccess &,const Captures &captures,const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_for_folding(expression);
                    });
                args.associative_arithmetic=ReorderAssociativeOperator::Binder::make(access,captures,
                    [](PlanningOwnerAccess &,const Captures &captures,PlanningBorrow<const BinaryArithmetic> request) {
                        return lemo::bind_native_binary_arithmetic(*std::get<0>(captures).get().get(),request);
                    });
                args.eliminate_outer_join.evaluate=args.constant_evaluator;
                args.scalar_subqueries.evaluator=args.constant_evaluator;
                args.window_functions=lemo::make_native_window_functions_backend(access,connection);
                OptimizerSettings settings;
                settings.services=make<OptimizerServices>(std::move(args));
                settings.prevent_constant_folding_for_count_bug=prevent_count_bug;
                auto probe=make<BatchProbe>(std::move(settings));
                const auto rules=probe->operator_optimization_rule_set();
                const auto full_name="org.apache.spark.sql.catalyst.optimizer."+name;
                const auto found=std::find_if(rules.begin(),rules.end(),[&](const auto &rule){return rule->rule_name()==full_name;});
                check(found!=rules.end(),"actual Operator assembly publishes the arithmetic consumer");
                const auto selected=*found;
                Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules",full_name);
                const auto excluded=probe->operator_optimization_rule_set();
                check(excluded.size()+1==rules.size() && std::none_of(excluded.begin(),excluded.end(),
                    [&](const auto &rule){return rule->rule_name()==full_name;}),
                    "arithmetic consumer exclusion stays before construction");
                return selected;
            });
            heap.collect();
            check(!lifetime.expired(),"arithmetic rule alone retains its native callback graph after optimizer collection");
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto rule=access.borrow(rule_root);
                auto input_connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                auto connection=input_connection.get();
                lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
                const auto selected=[&](Expression::Ptr expression) {
                    auto result=cast<const Project>(rule->apply(project(expression)));
                    check(bool(result),"actual arithmetic consumer retains its Project");
                    return cast<const Alias>(result->project_list()[0])->child();
                };
                if(name=="ConstantFolding") {
                    auto sum=lemo::bind_native_binary_arithmetic(*connection,make<Add>(literal(2),literal(3)));
                    auto value=cast<const Literal>(selected(sum));
                    check(value && value->value()==duckdb::Value::INTEGER(5),"actual retained constant folder yields the independently expected sum");
                    auto measure=make<AttributeReference>("measure",duckdb::LogicalType::DOUBLE);
                    auto decimal=compiler.bind_cast(make<Cast>(make<Literal>(duckdb::Value("1.2")),duckdb::LogicalType::DECIMAL(2,1)));
                    auto original=lemo::bind_native_binary_arithmetic(*connection,make<Multiply>(measure,decimal));
                    auto folded=cast<const BinaryArithmetic>(selected(original));
                    auto factor=folded ? cast<const Literal>(folded->right()) : PlanningBorrow<const Literal>{};
                    check(folded && folded->resolved() && folded->binding_matches_input() && factor &&
                        factor->value()==duckdb::Value::DOUBLE(1.2),"actual retained constant folder invokes its native rebind callback after folding an operand");
                    auto empty=make<GlobalLimit>(literal(0),make<LocalLimit>(literal(0),project(literal(1))));
                    auto scalar=make<ScalarSubquery>(empty,Expression::Children{},ExprId::new_expr_id(),Expression::Children{},nullptr,true);
                    auto scalar_result=selected(scalar);
                    if(prevent_count_bug) check(scalar_result==scalar,"enabled COUNT bug guard preserves the scalar subquery");
                    else {
                        auto null_value=cast<const Literal>(scalar_result);
                        check(null_value && null_value->value().IsNull() && null_value->data_type()==duckdb::LogicalType::INTEGER,
                            "disabled COUNT bug guard permits the typed zero-row scalar NULL");
                    }
                } else {
                    auto a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
                    auto identity=lemo::bind_native_binary_arithmetic(*connection,make<Add>(a,literal(0)));
                    check(selected(identity)==a,"actual retained arithmetic rule removes qualified addition by zero");
                    auto inner=lemo::bind_native_binary_arithmetic(*connection,make<Add>(a,literal(1)));
                    auto sensitive=lemo::bind_native_binary_arithmetic(*connection,make<Add>(inner,literal(-1)));
                    check(!sensitive->function()->can_reassociate() && selected(sensitive)->fast_equals(*sensitive),
                        "actual arithmetic rule preserves checked overflow-sensitive grouping");
                }
            });
            rule_root={};heap.collect();
            check(lifetime.expired(),"last arithmetic consumer root releases its native callback connection");
        }
    }
}

void limit_consumer_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for(const auto &name:std::vector<std::string>{"EliminateLimits","EliminateOffsets","LimitPushDown"}) {
        for(const auto mode:{EvalMode::Ansi,EvalMode::Legacy}) {
            if(name=="EliminateLimits" && mode==EvalMode::Legacy) continue;
            std::weak_ptr<duckdb::Connection> lifetime;
            auto rule_root=heap.export_root([&](PlanningOwnerAccess &access) {
                using Conf=lemo::sql::internal::SQLConf;
                Conf::ExistingScope scope(std::make_shared<Conf>());
                auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                lifetime=connection.get();
                using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
                const Captures captures{qualify_native(connection)};
                OptimizerServices::Arguments args;
                args.constant_evaluator=ConstantEvaluator::make(access,captures,
                    [](PlanningOwnerAccess &,const Captures &captures,const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_for_folding(expression);
                    });
                args.bind_least=EliminateLimitsOptions::LeastBinder::make(access,captures,
                    [](PlanningOwnerAccess &,const Captures &captures,const PlanningBorrow<const Least> &request) {
                        return lemo::bind_native_least(*std::get<0>(captures).get().get(),request);
                    });
                args.eliminate_offsets.evaluate=args.constant_evaluator;
                args.eliminate_offsets.arithmetic_mode=mode;
                args.eliminate_offsets.bind_add=EliminateOffsetsOptions::AddBinder::make(access,captures,
                    [](PlanningOwnerAccess &access,const Captures &captures,const PlanningBorrow<const Add> &request) {
                        return access.cast<const Add>(lemo::bind_native_binary_arithmetic(*std::get<0>(captures).get().get(),request));
                    });
                args.limit_push_down.bind_add=args.eliminate_offsets.bind_add;
                args.limit_push_down.arithmetic_mode=mode;
                args.limit_push_down.projection={7,true};
                args.eliminate_outer_join.evaluate=args.constant_evaluator;
                args.scalar_subqueries.evaluator=args.constant_evaluator;
                args.window_functions=lemo::make_native_window_functions_backend(access,connection);
                OptimizerSettings settings;settings.services=make<OptimizerServices>(std::move(args));
                auto probe=make<BatchProbe>(std::move(settings));
                const auto rules=probe->operator_optimization_rule_set();
                const auto full_name="org.apache.spark.sql.catalyst.optimizer."+name;
                auto found=std::find_if(rules.begin(),rules.end(),[&](const auto &rule){return rule->rule_name()==full_name;});
                check(found!=rules.end(),"actual Operator assembly publishes the limit consumer");
                const auto selected=*found;
                Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules",full_name);
                const auto excluded=probe->operator_optimization_rule_set();
                check(excluded.size()+1==rules.size() && std::none_of(excluded.begin(),excluded.end(),
                    [&](const auto &rule){return rule->rule_name()==full_name;}),"limit consumer exclusion stays before construction");
                return selected;
            });
            heap.collect();
            check(!lifetime.expired(),"selected limit consumer retains its native callbacks after optimizer collection");
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                auto rows=connection.get()->Query("SELECT i::INTEGER FROM range(100)t(i)");
                check(!rows->HasError(),"fixed limit input succeeds");
                auto chunk=rows->Fetch();
                auto data=lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(connection,
                    rows->GetTypes(),std::vector<std::reference_wrapper<duckdb::DataChunk>>{*chunk}));
                auto input=make<LocalRelation>(LogicalPlan::Attributes{make<AttributeReference>("a",duckdb::LogicalType::INTEGER)},data);
                auto rule=access.borrow(rule_root);
                if(name=="EliminateLimits") {
                    auto result=cast<const LocalLimit>(rule->apply(make<LocalLimit>(literal(7),make<LocalLimit>(literal(3),input))));
                    check(result && result->child()==input && IntegerLiteral::unapply(*result->limit_expr())==3,
                        "retained actual limit rule invokes native Least and evaluation to choose the smaller count");
                } else {
                    auto outer=literal(3),inner=literal(2);
                    Plan plan=name=="EliminateOffsets" ? Plan(make<Offset>(outer,make<Offset>(inner,input))) :
                        Plan(make<LocalLimit>(outer,make<Offset>(inner,input)));
                    if(mode==EvalMode::Legacy) {
                        bool rejected=false;
                        try {rule->apply(plan);} catch(const std::invalid_argument &error) {
                            rejected=std::string(error.what()).find("requires native engine support")!=std::string::npos;
                        }
                        check(rejected,"actual limit consumer preserves unsupported Legacy rejection instead of substituting ANSI");
                    } else {
                        auto result=cast<const Offset>(rule->apply(plan));
                        auto local=result ? cast<const LocalLimit>(result->child()) : PlanningBorrow<const LocalLimit>{};
                        check(result && (name=="EliminateOffsets" || local),"actual limit rewrite preserves the expected Offset/LocalLimit structure");
                        auto expression=name=="EliminateOffsets" ? result->offset_expr() : local->limit_expr();
                        auto add=cast<const Add>(expression);
                        check(add && add->left()==outer && add->right()==inner && add->eval_mode()==EvalMode::Ansi &&
                            add->binding_matches_input(),"actual limit consumer retains original Add operands and frozen ANSI mode");
                        auto value=lemo::CatalystExpressionCompiler(*connection.get(),AttributeSeq({})).evaluate_constant(add);
                        check(value==duckdb::Value::INTEGER(5),"DuckDB computes the independently expected count sum");
                        if(name=="LimitPushDown") {
                            check(result->offset_expr()==inner && local->child()==input,
                                "actual LimitPushDown retains the original offset and source");
                            auto a=input->output()[0];
                            auto aggregate=make<Aggregate>(Expression::Children{a},Aggregate::AggregateList{a},input);
                            auto limited=cast<const GlobalLimit>(rule->apply(Limit::apply(literal(1),aggregate)));
                            const auto pair=limited ? Limit::unapply(*limited) : std::nullopt;
                            auto projected=pair ? cast<const Project>(pair->second) : PlanningBorrow<const Project>{};
                            check(projected && projected->projection_options().candidate_limit==7 &&
                                !projected->projection_options().empty_to_null_ordering_compatible,
                                "actual LimitPushDown group-only path retains nondefault projection options and conservative ordering");
                        }
                    }
                }
            });
            rule_root={};heap.collect();
            check(lifetime.expired(),"final limit consumer root releases its native callback connection");
        }
    }
}

thread_local OptimizerAssemblyTrace::Record operator_service_record;
void record_operator_service_assembly(const OptimizerAssemblyTrace::Record &record) noexcept {
    operator_service_record = record;
}
void prune_operator_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    const std::string name = "org.apache.spark.sql.catalyst.optimizer.PruneFilters";
    for (int variant : {0, 1, 2}) {
        const bool enabled = variant != 0;
        const int threshold = variant == 2 ? 99 : 2;
        std::weak_ptr<duckdb::Connection> lifetime;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            lifetime = connection.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(connection)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, connection);
            args.prune_filters.can_prune_streaming_subplan = enabled;
            args.prune_filters.constraints.constraint_propagation_enabled = enabled;
            args.prune_filters.conjunction.multi_commutative_op_threshold = threshold;
            using FailureCaptures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>, Expression::Ptr>;
            args.prune_filters.constraints.null_safe_equality = ConstraintOptions::EqualityFactory::make(access,
                FailureCaptures{qualify_native(connection), make<Literal>(duckdb::Value("retained operator constraint binder failure"))},
                [](PlanningOwnerAccess &owner, const FailureCaptures &stored, const Expression::Ptr &, const Expression::Ptr &)
                    -> PlanningBorrow<const EqualNullSafe> {
                    (void)std::get<0>(stored).get().get();
                    throw std::runtime_error(owner.cast<const Literal>(std::get<1>(stored))->value().GetValue<std::string>());
                });
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(std::move(args));
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                return probe->operator_optimization_rule_set();
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            const auto conf = Conf::get();
            conf->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            conf->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling PruneFilters adds no full-service expansion to actual Operator assembly");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "actual Operator assembly honors PruneFilters construction-time exclusion");
            const auto batches = probe->operator_optimization_batches();
            check(batches[0].rules == batches[2].rules, "both Operator fixed-point rounds share the assembled rule objects");
            return *selected;
        });
        heap.collect();
        check(!lifetime.expired(), "independent Operator PruneFilters root retains its callback connection after optimizer collection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto a = make<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
            for (bool streaming : {false, true}) for (int value : {0, 1, 2}) {
                auto child = make<LocalRelation>(LogicalPlan::Attributes{a}, nullptr, streaming);
                auto predicate = make<Literal>(value == 2 ? duckdb::Value(duckdb::LogicalType::BOOLEAN) : duckdb::Value::BOOLEAN(value == 1));
                auto input = make<Filter>(predicate, child);
                auto result = rule->apply(input);
                if (value == 1) check(result == child, "TRUE pruning survives independent Operator root collection");
                else if (streaming && !enabled) check(result == input, "captured streaming policy retains FALSE/NULL filter");
                else {
                    auto empty = cast<const LocalRelation>(result);
                    check(empty && empty->max_rows() == 0 && empty->is_streaming() == streaming && empty->output() == child->output(),
                        "FALSE/NULL pruning preserves output and streaming identity");
                }
            }
            auto b = make<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
            auto d = make<AttributeReference>("d", duckdb::LogicalType::BOOLEAN);
            auto child = make<Filter>(a, make<LocalRelation>(LogicalPlan::Attributes{a, b, d}));
            auto input = make<Filter>(make<And>(a, make<And>(b, d)), child);
            auto result = rule->apply(input);
            if (!enabled) check(result == input, "captured disabled constraints preserve the original Filter");
            else {
                auto filter = cast<const Filter>(result);
                auto remaining = filter ? cast<const And>(filter->condition()) : PlanningBorrow<const And>{};
                check(remaining && filter->child() == child && remaining->left() == b && remaining->right() == d,
                    "Operator PruneFilters removes only the implied predicate");
                check(bool(cast<const MultiCommutativeOp>(remaining->canonicalized())) == (threshold == 2),
                    "Operator assembly preserves the nondefault conjunction threshold");
                auto literal = make<Alias>(Literal::true_literal(), "constant");
                auto aggregate = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{literal}, make<OneRowRelation>());
                auto nondeterministic = make<Filter>(make<IsNull>(Rand::from_seed(10)), aggregate);
                check(rule->apply(nondeterministic) == nondeterministic, "non-deterministic predicate does not enter the retained fault callback");
                bool rejected = false;
                try { rule->apply(make<Filter>(make<IsNull>(literal->to_attribute()), aggregate)); }
                catch (const std::runtime_error &error) { rejected = std::string(error.what()) == "retained operator constraint binder failure"; }
                check(rejected, "deterministic predicate reaches retained callback and propagates its test-worker failure after GC");
            }
        });
        root.reset();
        heap.collect();
        check(lifetime.expired(), "last Operator PruneFilters root releases its callback connection");
    }
}

void predicate_operator_options(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"PushDownPredicates", "BooleanSimplification"}) {
        for (int threshold : {2, 99}) {
            const auto name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            std::weak_ptr<duckdb::Connection> unrelated_connection;
            auto root = heap.export_root([&](PlanningOwnerAccess &access) {
                using Conf = lemo::sql::internal::SQLConf;
                Conf::ExistingScope scope(std::make_shared<Conf>());
                auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                unrelated_connection = connection.get();
                using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
                OptimizerServices::Arguments args;
                args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(connection)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
                args.eliminate_outer_join.evaluate = args.constant_evaluator;
                args.scalar_subqueries.evaluator = args.constant_evaluator;
                args.window_functions = lemo::make_native_window_functions_backend(access, connection);
                args.predicate_comparisons.multi_commutative_op_threshold = threshold;
                OptimizerSettings settings;
                settings.services = make<OptimizerServices>(args);
                args.predicate_comparisons.multi_commutative_op_threshold = 3;
                auto probe = make<BatchProbe>(settings);
                const auto build = [&] {
                    OptimizerAssemblyTrace trace;
                    return probe->operator_optimization_rule_set();
                };
                OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
                const auto rules = build();
                const auto included = operator_service_record;
                const auto conf = Conf::get();
                conf->set_conf_string("spark.sql.optimizer.excludedRules", name);
                const auto excluded = build();
                const auto omitted = operator_service_record;
                conf->unset_conf("spark.sql.optimizer.excludedRules");
                check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                    included.values_expression.calls == omitted.values_expression.calls,
                    "enabling either predicate consumer adds no full-service expansion");
                const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
                check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                    std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                    "each predicate consumer honors actual construction-time exclusion");
                return *selected;
            });
            heap.collect();
            check(unrelated_connection.expired(), "predicate configuration and child rules do not retain unrelated native services");
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto rule = access.borrow(root);
                auto a = make<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
                auto b = make<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
                auto c = make<AttributeReference>("c", duckdb::LogicalType::BOOLEAN);
                auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b, c});
                const auto check_threshold = [&](const Expression::Ptr &condition) {
                    check(bool(cast<const MultiCommutativeOp>(condition->canonicalized())) == (threshold == 2),
                        "generated predicate keeps captured threshold rather than caller mutation or default");
                };
                if (short_name == "BooleanSimplification") {
                    auto result = cast<const Filter>(rule->apply(make<Filter>(make<Not>(make<Or>(a, b)), leaf)));
                    auto condition = result ? cast<const And>(result->condition()) : PlanningBorrow<const And>{};
                    check(condition && result->child() == leaf && cast<const Not>(condition->left()) && cast<const Not>(condition->right()) &&
                        cast<const Not>(condition->left())->child() == a && cast<const Not>(condition->right())->child() == b,
                        "actual Operator BooleanSimplification preserves DeMorgan operands after GC");
                    check_threshold(condition);
                } else {
                    auto combined = cast<const Filter>(rule->apply(make<Filter>(make<And>(b, c), make<Filter>(a, leaf))));
                    auto conjunction = combined ? cast<const And>(combined->condition()) : PlanningBorrow<const And>{};
                    auto additions = conjunction ? cast<const And>(conjunction->right()) : PlanningBorrow<const And>{};
                    check(combined && combined->child() == leaf && conjunction && conjunction->left() == a &&
                        additions && additions->left() == b && additions->right() == c,
                        "retained CombineFilters child merges only the expected predicates");
                    check_threshold(conjunction);
                    auto grouped = make<Aggregate>(Expression::Children{a, b}, Aggregate::AggregateList{a, b}, leaf);
                    auto pushed_group = cast<const Aggregate>(rule->apply(make<Filter>(make<And>(a, b), grouped)));
                    auto below_group = pushed_group ? cast<const Filter>(pushed_group->child()) : PlanningBorrow<const Filter>{};
                    auto group_condition = below_group ? cast<const And>(below_group->condition()) : PlanningBorrow<const And>{};
                    check(group_condition && below_group->child() == leaf && group_condition->left() == a && group_condition->right() == b,
                        "retained non-Join child pushes grouping-key predicates after GC");
                    check_threshold(group_condition);
                    auto left = make<LocalRelation>(LogicalPlan::Attributes{a, b});
                    auto right = make<LocalRelation>(LogicalPlan::Attributes{c});
                    auto joined = make<Join>(left, right, make<Inner>(), std::nullopt, JoinHint{});
                    auto pushed_join = cast<const Join>(rule->apply(make<Filter>(make<And>(a, b), joined)));
                    auto below_join = pushed_join ? cast<const Filter>(pushed_join->left()) : PlanningBorrow<const Filter>{};
                    auto join_condition = below_join ? cast<const And>(below_join->condition()) : PlanningBorrow<const And>{};
                    check(join_condition && below_join->child() == left && pushed_join->right() == right &&
                        join_condition->left() == a && join_condition->right() == b,
                        "retained Join child pushes only left-side predicates after GC");
                    check_threshold(join_condition);
                }
            });
            root.reset();
            heap.collect();
        }
    }
}

void window_operator_threshold(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"LimitPushDownThroughWindow"}) {
        for (int threshold : {3, 2, 0, -1}) {
            const auto name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            std::weak_ptr<duckdb::Connection> unrelated_connection;
            auto root = heap.export_root([&](PlanningOwnerAccess &access) {
                using Conf = lemo::sql::internal::SQLConf;
                Conf::ExistingScope scope(std::make_shared<Conf>());
                auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                unrelated_connection = connection.get();
                using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
                OptimizerServices::Arguments args;
                args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(connection)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
                args.eliminate_outer_join.evaluate = args.constant_evaluator;
                args.scalar_subqueries.evaluator = args.constant_evaluator;
                args.window_functions = lemo::make_native_window_functions_backend(access, connection);
                args.window_group_limit.backend = args.window_functions;
                args.window_group_limit.top_k_sort_fallback_threshold = threshold;
                OptimizerSettings settings;
                settings.services = make<OptimizerServices>(args);
                args.window_group_limit.top_k_sort_fallback_threshold = 99;
                auto probe = make<BatchProbe>(settings);
                const auto build = [&] {
                    OptimizerAssemblyTrace trace;
                    return probe->operator_optimization_rule_set();
                };
                OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
                const auto rules = build();
                const auto included = operator_service_record;
                const auto conf = Conf::get();
                conf->set_conf_string("spark.sql.optimizer.excludedRules", name);
                const auto excluded = build();
                const auto omitted = operator_service_record;
                conf->unset_conf("spark.sql.optimizer.excludedRules");
                check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                    included.values_expression.calls == omitted.values_expression.calls,
                    "enabling window threshold consumer adds no full-service expansion");
                const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
                check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                    std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                    "window threshold consumer honors actual construction-time exclusion");
                return *selected;
            });
            heap.collect();
            check(unrelated_connection.expired(), "scalar window rule does not retain the configured window backend or native connection");
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto rule = access.borrow(root);
                auto leaf = make<Union>(LogicalPlan::Children{row(), row(), row()});
                auto order = make<SortOrder>(literal(1), SortDirection::ascending(), NullOrdering::nulls_first());
                auto frame = make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(), make<CurrentRow>());
                auto spec = make<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{order}, frame);
                auto alias = make<Alias>(make<WindowExpression>(make<RowNumber>(), spec), "rn");
                auto window = make<Window>(Window::WindowExpressions{alias}, Expression::Children{}, SortOrder::Ordering{order}, leaf);
                auto count = literal(2);
                auto input = make<LocalLimit>(count, window);
                auto output = rule->apply(input);
                if (threshold <= 2) {
                    check(output == input, "equal, zero and negative thresholds prevent pushdown after GC");
                } else {
                    auto rewritten = cast<const Window>(output);
                    auto global = rewritten ? cast<const GlobalLimit>(rewritten->child()) : PlanningBorrow<const GlobalLimit>{};
                    auto local = global ? cast<const LocalLimit>(global->child()) : PlanningBorrow<const LocalLimit>{};
                    auto sort = local ? cast<const Sort>(local->child()) : PlanningBorrow<const Sort>{};
                    check(sort && global->limit_expr() == count && local->limit_expr() == count &&
                        sort->global() && sort->order() == window->order_spec() && sort->child() == leaf &&
                        rewritten->window_expressions() == window->window_expressions(),
                        "captured threshold permits exact Limit/Sort pushdown after GC");
                }
            });
            root.reset();
            heap.collect();
        }
    }
}

void window_operator_backend(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    std::weak_ptr<duckdb::Connection> retained_connection;
    std::weak_ptr<duckdb::Connection> unrelated_connection;
    auto root = heap.export_root([&](PlanningOwnerAccess &access) {
        using Conf = lemo::sql::internal::SQLConf;
        Conf::ExistingScope scope(std::make_shared<Conf>());
        const std::string name = "org.apache.spark.sql.catalyst.optimizer.OptimizeWindowFunctions";
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        retained_connection = connection.get();
        unrelated_connection = unrelated.get();
        using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
        OptimizerServices::Arguments args;
        args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
            [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
            });
        args.eliminate_outer_join.evaluate = args.constant_evaluator;
        args.scalar_subqueries.evaluator = args.constant_evaluator;
        args.window_functions = lemo::make_native_window_functions_backend(access, connection);
        OptimizerSettings settings;
        settings.services = make<OptimizerServices>(args);
        auto probe = make<BatchProbe>(settings);
        const auto build = [&] {
            OptimizerAssemblyTrace trace;
            return probe->operator_optimization_rule_set();
        };
        OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
        const auto rules = build();
        const auto included = operator_service_record;
        Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
        const auto excluded = build();
        const auto omitted = operator_service_record;
        Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
        check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
            included.values_expression.calls == omitted.values_expression.calls,
            "enabling native window consumer adds no full-service expansion");
        const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
        check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
            std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
            "native window rule honors actual construction-time exclusion");
        return *selected;
    });
    heap.collect();
    check(!retained_connection.expired() && unrelated_connection.expired(),
        "independent window rule retains its native backend connection only");
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto rule = access.borrow(root);
        auto connection = retained_connection.lock();
        auto value = make<AttributeReference>("v", duckdb::LogicalType::INTEGER);
        auto key = make<AttributeReference>("k", duckdb::LogicalType::INTEGER);
        auto leaf = make<LocalRelation>(LogicalPlan::Attributes{value, key});
        lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({value, key}));
        auto order = compiler.bind_order(make<SortOrder>(key, SortDirection::ascending(), NullOrdering::nulls_last()));
        for (bool ignore_nulls : {false, true}) {
            auto first = lemo::bind_native_first(*connection, value, ignore_nulls);
            for (bool following : {false, true}) {
                Expression::Ptr upper = following ? Expression::Ptr(make<UnboundedFollowing>()) : Expression::Ptr(make<CurrentRow>());
                auto frame = make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(), upper);
                auto spec = make<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{order}, frame);
                auto alias = make<Alias>(make<WindowExpression>(first->to_aggregate_expression(), spec), "result");
                auto input = make<Window>(Window::WindowExpressions{alias}, Expression::Children{}, SortOrder::Ordering{order}, leaf);
                auto result = cast<const Window>(rule->apply(input));
                auto result_alias = result ? cast<const Alias>(result->window_expressions()[0]) : PlanningBorrow<const Alias>{};
                auto expression = result_alias ? cast<const WindowExpression>(result_alias->child()) : PlanningBorrow<const WindowExpression>{};
                auto nth = expression ? cast<const NthValue>(expression->window_function()) : PlanningBorrow<const NthValue>{};
                check(nth && nth->resolved() && nth->binding_matches_input() && nth->input() == value &&
                    nth->ignore_nulls() == ignore_nulls && IntegerLiteral::unapply(*nth->offset()) == 1 &&
                    expression->window_spec() == spec && result->same_output(*input) && result->child() == leaf,
                    "retained backend performs qualified First to bound NthValue rewrite after GC");
            }
        }
    });
    root.reset();
    heap.collect();
    check(retained_connection.expired(), "last window rule root releases its native backend connection");
}

void column_pruning_operator_options(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"ColumnPruning"}) {
        for (bool schema : {false, true}) {
            const auto name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            std::weak_ptr<duckdb::Connection> unrelated_connection;
            auto root = heap.export_root([&](PlanningOwnerAccess &access) {
                using Conf = lemo::sql::internal::SQLConf;
                Conf::ExistingScope scope(std::make_shared<Conf>());
                auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                unrelated_connection = connection.get();
                using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
                OptimizerServices::Arguments args;
                args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(connection)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
                args.eliminate_outer_join.evaluate = args.constant_evaluator;
                args.scalar_subqueries.evaluator = args.constant_evaluator;
                args.window_functions = lemo::make_native_window_functions_backend(access, connection);
                args.column_pruning = {schema, false, true, AliasProjectionOptions{17, true}};
                OptimizerSettings settings;
                settings.services = make<OptimizerServices>(args);
                args.column_pruning = {!schema, true, false, AliasProjectionOptions{99, false}};
                const auto captured = settings.services->column_pruning();
                check(captured.nested_schema_pruning_enabled == schema && !captured.nested_pruning_on_expressions &&
                    captured.case_sensitive && captured.projection.candidate_limit == 17 &&
                    captured.projection.empty_to_null_ordering_compatible,
                    "column pruning reads all existing snapshot fields without caller mutation");
                auto probe = make<BatchProbe>(settings);
                const auto build = [&] {
                    OptimizerAssemblyTrace trace;
                    return probe->operator_optimization_rule_set();
                };
                OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
                const auto rules = build();
                const auto included = operator_service_record;
                const auto conf = Conf::get();
                conf->set_conf_string("spark.sql.optimizer.excludedRules", name);
                const auto excluded = build();
                const auto omitted = operator_service_record;
                conf->unset_conf("spark.sql.optimizer.excludedRules");
                check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                    included.values_expression.calls == omitted.values_expression.calls,
                    "enabling column pruning consumer adds no full-service expansion");
                const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
                check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                    std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                    "column pruning consumer honors actual construction-time exclusion");
                return *selected;
            });
            heap.collect();
            check(unrelated_connection.expired(), "column pruning configuration does not retain unrelated native services");
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto rule = access.borrow(root);
                auto type = duckdb::LogicalType::STRUCT({{"kept", duckdb::LogicalType::INTEGER}, {"unused", duckdb::LogicalType::INTEGER}});
                auto structure = make<AttributeReference>("s", type);
                auto key = make<AttributeReference>("k", duckdb::LogicalType::INTEGER);
                auto leaf = make<LocalRelation>(LogicalPlan::Attributes{structure, key});
                auto order = make<SortOrder>(key, SortDirection::ascending(), NullOrdering::nulls_last());
                auto sort = make<Sort>(SortOrder::Ordering{order}, false, leaf);
                auto field = make<GetStructField>(structure, 0);
                auto alias = make<Alias>(field, "result");
                auto input = make<Project>(Project::ProjectList{alias}, sort);
                auto output = rule->apply(input);
                if (!schema) {
                    check(output == input, "disabled nested schema pruning preserves field access after GC");
                } else {
                    auto upper = cast<const Project>(output);
                    auto rewritten_sort = upper ? cast<const Sort>(upper->child()) : PlanningBorrow<const Sort>{};
                    auto lower = rewritten_sort ? cast<const Project>(rewritten_sort->child()) : PlanningBorrow<const Project>{};
                    auto extracted = lower ? cast<const Alias>(lower->project_list()[0]) : PlanningBorrow<const Alias>{};
                    check(extracted && extracted->child()->fast_equals(*field) && lower->project_list().size() == 2 &&
                        lower->project_list()[1] == key && lower->child() == leaf && rewritten_sort->order() == sort->order() &&
                        upper->project_list()[0]->references() == AttributeSet(extracted->to_attribute()) && upper->same_output(*input),
                        "captured schema flag extracts exactly the referenced field and keeps sort key and output identity");
                    check(lower->projection_options().candidate_limit == 17,
                        "nested extraction carries the captured nondefault projection limit");
                }
                auto unused = make<AttributeReference>("unused", duckdb::LogicalType::INTEGER);
                auto wide_leaf = make<LocalRelation>(LogicalPlan::Attributes{key, unused});
                auto wide_sort = make<Sort>(SortOrder::Ordering{order}, false, wide_leaf);
                auto ordinary = cast<const Project>(rule->apply(make<Project>(Project::ProjectList{key}, wide_sort)));
                auto ordinary_sort = ordinary ? cast<const Sort>(ordinary->child()) : PlanningBorrow<const Sort>{};
                auto pruned = ordinary_sort ? cast<const Project>(ordinary_sort->child()) : PlanningBorrow<const Project>{};
                check(pruned && pruned->project_list().size() == 1 && pruned->project_list()[0] == key &&
                    pruned->child() == wide_leaf && pruned->projection_options().candidate_limit == 17 &&
                    !pruned->projection_options().empty_to_null_ordering_compatible,
                    "ordinary pruning keeps its explicit ordering compatibility override and captured limit for either schema flag");
            });
            root.reset();
            heap.collect();
        }
    }
}

void conditional_operator_ownership(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (int mode : {0, 1, 2}) {
        std::weak_ptr<duckdb::Connection> retained_connection;
        std::weak_ptr<duckdb::Connection> unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer.SimplifyConditionals";
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.collapse_project.constant_evaluator = args.constant_evaluator;
            if (mode != 2) {
                using EqualityCaptures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>, bool>;
                args.collapse_project.null_safe_equality = SimplifyConditionals::EqualityFactory::make(access,
                    EqualityCaptures{qualify_native(connection), mode == 1},
                    [](PlanningOwnerAccess &owner, const EqualityCaptures &stored, const Expression::Ptr &left,
                        const Expression::Ptr &right) -> PlanningBorrow<const EqualNullSafe> {
                        if (std::get<1>(stored)) throw std::runtime_error("conditional binding fault");
                        return owner.cast<const EqualNullSafe>(lemo::CatalystExpressionCompiler(
                            *std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(
                                NodeFactory<EqualNullSafe>::make(owner, left, right)));
                    });
            }
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                return probe->operator_optimization_rule_set();
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling conditional consumer adds no full-service expansion");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "conditional rule honors actual construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(retained_connection.expired() == (mode == 2) && unrelated_connection.expired(),
            "conditional rule retains only its actual equality callback dependency");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto predicate = make<AttributeReference>("p", duckdb::LogicalType::BOOLEAN);
            auto nonnullable = make<AttributeReference>("q", duckdb::LogicalType::BOOLEAN, false);
            auto truth = Literal::true_literal();
            auto falsity = Literal::false_literal();
            const auto rewritten = [&](const Expression::Ptr &expression) {
                auto result = cast<const Project>(rule->apply(project(expression)));
                return cast<const Alias>(result->project_list()[0])->child();
            };
            check(rewritten(make<If>(nonnullable, truth, falsity)) == nonnullable,
                "nonnullable condition requires no equality callback even when missing or faulty");
            if (mode != 0) {
                bool rejected = false;
                try { rewritten(make<If>(predicate, truth, falsity)); }
                catch (const std::exception &error) {
                    rejected = std::string(error.what()) == (mode == 1 ? "conditional binding fault" :
                        "SimplifyConditionals requires native NULL-safe equality binding");
                }
                check(rejected, "conditional callback failure and missing dependency retain original errors");
                return;
            }
            auto connection = retained_connection.lock();
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({predicate}));
            duckdb::DataChunk input;
            input.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::BOOLEAN});
            input.SetChildCardinality(3);
            input.data[0].SetValue(0, duckdb::Value::BOOLEAN(true));
            input.data[0].SetValue(1, duckdb::Value::BOOLEAN(false));
            input.data[0].SetValue(2, duckdb::Value(duckdb::LogicalType::BOOLEAN));
            for (bool negate : {false, true}) {
                auto expression = rewritten(make<If>(predicate, negate ? falsity : truth, negate ? truth : falsity));
                auto inverse = cast<const Not>(expression);
                check(!negate || bool(inverse), "reverse IF retains the expected negation");
                auto comparison = cast<const EqualNullSafe>(negate ? inverse->child() : expression);
                check(comparison && comparison->binding_matches_input() && comparison->left() == predicate &&
                    cast<const Literal>(comparison->right())->value() == duckdb::Value::BOOLEAN(true),
                    "retained callback produces bound NULL-safe equality with original operands after GC");
                auto native = compiler.compile(expression);
                duckdb::DataChunk output;
                output.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::BOOLEAN});
                connection->context->RunFunctionInTransaction([&] {
                    duckdb::ExpressionExecutor executor(*connection->context, *native);
                    executor.Execute(input, output);
                });
                check(output.size() == 3, "conditional native result preserves input cardinality");
                for (duckdb::idx_t i = 0; i < 3; ++i) {
                    check(output.GetValue(0, i) == duckdb::Value::BOOLEAN(negate ? i != 0 : i == 0),
                        "TRUE/FALSE/NULL match independently specified IF truth table");
                }
            }
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last conditional rule root releases its equality callback connection");
    }
}

void transpose_operator_options(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"TransposeWindow"}) {
        for (bool compatible : {false, true}) {
            const auto name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            std::weak_ptr<duckdb::Connection> unrelated_connection;
            auto root = heap.export_root([&](PlanningOwnerAccess &access) {
                using Conf = lemo::sql::internal::SQLConf;
                Conf::ExistingScope scope(std::make_shared<Conf>());
                auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
                unrelated_connection = connection.get();
                using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
                OptimizerServices::Arguments args;
                args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(connection)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
                args.eliminate_outer_join.evaluate = args.constant_evaluator;
                args.scalar_subqueries.evaluator = args.constant_evaluator;
                args.window_functions = lemo::make_native_window_functions_backend(access, connection);
                args.alias_projection = {17, compatible};
                OptimizerSettings settings;
                settings.services = make<OptimizerServices>(args);
                args.alias_projection = {99, !compatible};
                auto probe = make<BatchProbe>(settings);
                const auto build = [&] {
                    OptimizerAssemblyTrace trace;
                    return probe->operator_optimization_rule_set();
                };
                OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
                const auto rules = build();
                const auto included = operator_service_record;
                const auto conf = Conf::get();
                conf->set_conf_string("spark.sql.optimizer.excludedRules", name);
                const auto excluded = build();
                const auto omitted = operator_service_record;
                conf->unset_conf("spark.sql.optimizer.excludedRules");
                check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                    included.values_expression.calls == omitted.values_expression.calls,
                    "enabling window transpose consumer adds no full-service expansion");
                const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
                check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                    std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                    "window transpose consumer honors actual construction-time exclusion");
                return *selected;
            });
            heap.collect();
            check(unrelated_connection.expired(), "window transpose options do not retain unrelated native connections");
            heap.invoke([&](PlanningOwnerAccess &access) {
                auto rule = access.borrow(root);
                duckdb::Connection binding_connection(database);
                auto function = lemo::bind_native_ranking_window(binding_connection, make<RowNumber>());
                auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
                auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
                auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b});
                auto order = make<SortOrder>(b, SortDirection::ascending(), NullOrdering::nulls_last());
                const auto named = [&](const char *name, const Expression::Children &partitions) {
                    auto frame = make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(), make<CurrentRow>());
                    auto spec = make<WindowSpecDefinition>(partitions, SortOrder::Ordering{order}, frame);
                    return make<Alias>(make<WindowExpression>(function, spec), name);
                };
                auto lower_expression = named("lower", {a, b});
                auto upper_expression = named("upper", {a});
                auto lower = make<Window>(Window::WindowExpressions{lower_expression}, Expression::Children{a, b}, SortOrder::Ordering{order}, leaf);
                for (bool project_between : {false, true}) {
                    LogicalPlan::Ptr middle = lower;
                    AliasProjectionOptions source_options{5, !compatible};
                    if (project_between) {
                        auto alias = make<Alias>(lower_expression->to_attribute(), "lower_alias");
                        middle = make<Project>(Project::ProjectList{a, b, alias}, lower, source_options);
                    }
                    auto input = make<Window>(Window::WindowExpressions{upper_expression}, Expression::Children{a}, SortOrder::Ordering{order}, middle);
                    auto result = cast<const Project>(rule->apply(input));
                    auto outer = result ? cast<const Window>(result->child()) : PlanningBorrow<const Window>{};
                    auto inner = outer ? cast<const Window>(outer->child()) : PlanningBorrow<const Window>{};
                    check(inner && outer->window_expressions()[0] == lower_expression &&
                        inner->window_expressions()[0] == upper_expression && inner->child() == leaf &&
                        outer->partition_spec() == lower->partition_spec() && inner->partition_spec() == input->partition_spec() &&
                        outer->order_spec() == lower->order_spec() && inner->order_spec() == input->order_spec(),
                        "actual transpose rule swaps windows and preserves partition and ordering specs after GC");
                    const auto actual_output = result->output(), expected_output = input->output();
                    check(actual_output.size() == expected_output.size(), "window transpose preserves output width");
                    for (size_t i = 0; i < actual_output.size(); ++i) {
                        check(actual_output[i]->fast_equals(*expected_output[i]),
                            "window transpose preserves ordered output names, qualifiers and ExprIds");
                    }
                    const auto expected = project_between ? source_options : AliasProjectionOptions{17, compatible};
                    check(result->projection_options().candidate_limit == expected.candidate_limit &&
                        result->projection_options().empty_to_null_ordering_compatible == expected.empty_to_null_ordering_compatible,
                        "restoring Project uses captured rule options or preserves intervening Project options");
                    check(rule->apply(result)->fast_equals(*result), "window transpose remains stable after swapping");
                }
                auto equal_partitions = make<Window>(Window::WindowExpressions{lower_expression}, Expression::Children{a, b}, SortOrder::Ordering{order}, lower);
                check(rule->apply(equal_partitions) == equal_partitions, "equal partition sets remain ineligible");
            });
            root.reset();
            heap.collect();
        }
    }
}

void null_operator_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &options : std::vector<NullPropagation::Options>{{true, {}}, {false, {}}, {true, true}, {false, false}}) {
        std::weak_ptr<duckdb::Connection> retained_connection;
        std::weak_ptr<duckdb::Connection> unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer.NullPropagation";
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.cast = CastSupport::CastFactory::make(access, Captures{qualify_native(connection)},
                [](PlanningOwnerAccess &owner, const Captures &stored, Expression::Ptr child, duckdb::LogicalType type) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_cast(
                        NodeFactory<Cast>::make(owner, child, type));
                });
            args.null_propagation.is_count = decltype(args.null_propagation.is_count)::make(access, std::tuple<>{},
                [](PlanningOwnerAccess &, const std::tuple<> &, const AggregateFunction &function) {
                    return lemo::native_count_role(function) == lemo::NativeCountRole::Arguments;
                });
            args.null_propagation.count = decltype(args.null_propagation.count)::make(access, Captures{qualify_native(connection)},
                [](PlanningOwnerAccess &, const Captures &stored, Expression::Ptr child) -> PlanningBorrow<const AggregateFunction> {
                    return lemo::bind_native_count(*std::get<0>(stored).get().get(), child);
                });
            args.null_propagation_options = options;
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            args.null_propagation_options = {!options.ansi_enabled, !options.legacy()};
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                return probe->operator_optimization_rule_set();
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling NULL propagation consumer adds no full-service expansion");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "NULL propagation rule honors actual construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "NULL propagation retains only its native cast/Count dependencies");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto connection = retained_connection.lock();
            const auto rewritten = [&](const Expression::Ptr &expression) {
                auto result = cast<const Project>(rule->apply(project(expression)));
                return cast<const Alias>(result->project_list()[0])->child();
            };
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            auto null = make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
            auto count_null = lemo::bind_native_count(*connection, null)->to_aggregate_expression(true);
            auto zero = cast<const Cast>(rewritten(count_null));
            check(zero && zero->binding_matches_input() && compiler.evaluate_constant(zero) == duckdb::Value::BIGINT(0),
                "actual NULL rule uses retained native Cast for distinct Count(NULL) after GC");
            auto original = lemo::bind_native_count(*connection, literal(7))->to_aggregate_expression();
            auto updated = cast<const AggregateExpression>(rewritten(original));
            check(updated && updated->mode() == original->mode() && updated->result_id() == original->result_id() &&
                updated->filter() == original->filter() && !updated->is_distinct() &&
                lemo::native_count_role(*updated->aggregate_function()) == lemo::NativeCountRole::Arguments &&
                updated->aggregate_function()->children()[0]->fast_equals(*literal(1)),
                "actual NULL rule rebinds Count(1) with unchanged aggregate metadata");
            auto in = compiler.bind_in(make<In>(null, Expression::Children{}, options.legacy()));
            auto empty = cast<const Literal>(rewritten(in));
            check(empty && (options.legacy() ? empty->value().IsNull() : empty->value() == duckdb::Value::BOOLEAN(false)),
                "ANSI default and explicit Legacy override snapshots control NULL IN empty after caller mutation");
            auto mismatch = compiler.bind_in(make<In>(null, Expression::Children{}, !options.legacy()));
            bool rejected = false;
            try { rewritten(mismatch); }
            catch (const std::invalid_argument &error) { rejected = std::string(error.what()) == "IN and NullPropagation query configuration differ"; }
            check(rejected, "NULL propagation preserves mismatched configuration rejection");
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last NULL propagation rule root releases native dependencies");
    }
}

void shared_batch_service_options(lemo::execution::PlanningHeapHost &heap) {
    auto root = heap.export_root([&](PlanningOwnerAccess &) {
        OptimizerServices::Arguments args;
        args.predicate_comparisons.multi_commutative_op_threshold = 2;
        args.column_pruning.projection.candidate_limit = 17;
        OptimizerSettings settings;
        settings.services = make<OptimizerServices>(args);
        args.predicate_comparisons.multi_commutative_op_threshold = 99;
        args.column_pruning.projection.candidate_limit = 99;
        auto probe = make<BatchProbe>(settings);
        OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
        auto extra = [&] { OptimizerAssemblyTrace trace; return probe->push_extra_predicate_through_join_batch(); }();
        check(operator_service_record.completed && operator_service_record.services.calls == 0 &&
            operator_service_record.values_expression.calls == 0,
            "extra predicate batch has no full-service expansion");
        auto rewrite = [&] { OptimizerAssemblyTrace trace; return probe->rewrite_subquery_batch(); }();
        check(operator_service_record.completed && operator_service_record.services.calls == 0 &&
            operator_service_record.values_expression.calls == 0,
            "rewrite batch reads predicate subqueries without full-service expansion");
        check(extra.rules.size() == 2 && rewrite.rules.size() == 7 &&
            extra.rules[0]->rule_name().find("PushExtraPredicateThroughJoin") != std::string::npos &&
            rewrite.rules[1]->rule_name().find("PushPredicateThroughJoin") != std::string::npos &&
            rewrite.rules[3]->rule_name().find("ColumnPruning") != std::string::npos,
            "shared dependency migration retains source batch order");
        return custom({{"shared batch consumers", Optimizer::once,
            {extra.rules[0], extra.rules[1], rewrite.rules[1], rewrite.rules[3]}}});
    });
    heap.collect();
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto optimizer = access.borrow(root);
        auto rules = optimizer->batches()[0].rules;
        auto a = make<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
        auto b = make<AttributeReference>("b", duckdb::LogicalType::BOOLEAN);
        auto c = make<AttributeReference>("c", duckdb::LogicalType::BOOLEAN);
        auto left = make<LocalRelation>(LogicalPlan::Attributes{a, b});
        auto right = make<LocalRelation>(LogicalPlan::Attributes{c});
        auto join = make<Join>(left, right, make<Inner>(), std::nullopt, JoinHint{});
        check(rules[0]->apply(join) == join, "extra join predicate consumer retains legal no-condition path after GC");
        for (size_t index : {1u, 2u}) {
            auto result = cast<const Join>(rules[index]->apply(make<Filter>(make<And>(a, b), join)));
            auto below = result ? cast<const Filter>(result->left()) : PlanningBorrow<const Filter>{};
            check(below && below->child() == left && result->right() == right &&
                cast<const MultiCommutativeOp>(below->condition()->canonicalized()),
                "both actual batch predicate rules keep captured threshold after GC");
        }
        auto key = make<AttributeReference>("key", duckdb::LogicalType::INTEGER);
        auto unused = make<AttributeReference>("unused", duckdb::LogicalType::INTEGER);
        auto leaf = make<LocalRelation>(LogicalPlan::Attributes{key, unused});
        auto sort = make<Sort>(SortOrder::Ordering{make<SortOrder>(key, SortDirection::ascending())}, false, leaf);
        auto result = cast<const Project>(rules[3]->apply(make<Project>(Project::ProjectList{key}, sort)));
        auto new_sort = result ? cast<const Sort>(result->child()) : PlanningBorrow<const Sort>{};
        auto pruned = new_sort ? cast<const Project>(new_sort->child()) : PlanningBorrow<const Project>{};
        check(pruned && pruned->project_list().size() == 1 && pruned->project_list()[0] == key &&
            pruned->projection_options().candidate_limit == 17,
            "rewrite subquery ColumnPruning uses captured nondefault options after GC");
    });
    root.reset();
    heap.collect();
}

void typed_string_operator_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"SimplifyCasts", "LikeSimplification", "CombineConcats"}) {
        std::weak_ptr<duckdb::Connection> retained_connection;
        std::weak_ptr<duckdb::Connection> unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            const Captures captures{qualify_native(connection)};
            args.simplify_casts.is_safe_numeric_widening = decltype(args.simplify_casts.is_safe_numeric_widening)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const duckdb::LogicalType &source,
                        const duckdb::LogicalType &target) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).is_safe_numeric_widening(source, target);
                });
            args.simplify_casts.bind_cast = decltype(args.simplify_casts.bind_cast)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::Cast> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_cast(request);
                });
            args.combine_concats.can_flatten = decltype(args.combine_concats.can_flatten)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::Concat &outer, const c::Concat &inner) {
                    if (!lemo::can_flatten_native_concat(outer, inner)) return false;
                    const auto connection = std::get<0>(stored).get().get();
                    (void)lemo::restore_native_concat(*connection, outer);
                    (void)lemo::restore_native_concat(*connection, inner);
                    return true;
                });
            args.combine_concats.can_distribute_cast = decltype(args.combine_concats.can_distribute_cast)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::Concat &outer, const c::Cast &cast,
                        const c::Concat &inner) {
                    const auto connection = std::get<0>(stored).get().get();
                    if (!lemo::can_distribute_native_concat_cast(*connection, outer, cast, inner)) return false;
                    (void)lemo::restore_native_concat(*connection, outer);
                    (void)lemo::restore_native_concat(*connection, inner);
                    return true;
                });
            args.combine_concats.bind_concat = decltype(args.combine_concats.bind_concat)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::Concat &original,
                        c::Expression::Children children) {
                    return lemo::bind_native_concat(*std::get<0>(stored).get().get(), std::move(children), original.function()->kind());
                });
            args.like_simplification.validate_source = decltype(args.like_simplification.validate_source)::make(access, captures,
                [](c::PlanningOwnerAccess &access, const Captures &stored, const c::Expression::Ptr &expression) {
                    const auto connection = std::get<0>(stored).get().get();
                    if (const auto like = access.cast<const c::Like>(expression)) {
                        (void)lemo::restore_native_like(*connection, *like);
                        return;
                    }
                    const auto multi = access.cast<const c::MultiLikeBase>(expression);
                    if (!multi) throw std::invalid_argument("LikeSimplification source must be Like or MultiLike");
                    (void)lemo::restore_native_multi_like(*connection, *multi);
                });
            args.like_simplification.bind_string_predicate = decltype(args.like_simplification.bind_string_predicate)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::StringPredicate> &request) {
                    return lemo::bind_native_string_predicate(*std::get<0>(stored).get().get(), request);
                });
            args.like_simplification.bind_length = decltype(args.like_simplification.bind_length)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::Length> &request) {
                    return lemo::bind_native_string_unary(*std::get<0>(stored).get().get(), request);
                });
            args.like_simplification.bind_comparison = decltype(args.like_simplification.bind_comparison)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::BinaryComparison> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_comparison(request);
                });
            args.like_simplification.bind_multi = decltype(args.like_simplification.bind_multi)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::MultiLikeBase> &request) {
                    return lemo::bind_native_multi_like(*std::get<0>(stored).get().get(), request);
                });
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                return probe->operator_optimization_rule_set();
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling typed/string consumer adds no full-service expansion");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "typed/string rule honors actual construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "independent typed/string rule retains only its native binding connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto connection = retained_connection.lock();
            const auto rewritten = [&](const Expression::Ptr &expression) {
                auto result = cast<const Project>(rule->apply(project(expression)));
                return cast<const Alias>(result->project_list()[0])->child();
            };
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            if (short_name == "SimplifyCasts") {
                auto source = make<Literal>(duckdb::Value::INTEGER(7));
                auto inner = compiler.bind_cast(make<Cast>(source, duckdb::LogicalType::BIGINT));
                auto outer = compiler.bind_cast(make<Cast>(inner, duckdb::LogicalType::DECIMAL(22, 1)));
                auto result = cast<const Cast>(rewritten(outer));
                check(result && result->child() == source && result->binding_matches_input() &&
                    result->data_type() == outer->data_type() && compiler.evaluate_constant(result).ToString() == "7.0",
                    "actual cast rule requalifies and binds direct widening after GC");
                auto narrow = compiler.bind_cast(make<Cast>(source, duckdb::LogicalType::SMALLINT));
                auto widening = compiler.bind_cast(make<Cast>(narrow, duckdb::LogicalType::BIGINT));
                check(rewritten(widening) == widening, "unsafe narrowing chain is preserved");
            } else if (short_name == "LikeSimplification") {
                for (const auto &value : std::vector<duckdb::Value>{duckdb::Value("abcdef"), duckdb::Value("xyz"), duckdb::Value(duckdb::LogicalType::VARCHAR)}) {
                    auto input = make<Literal>(value);
                    auto pattern = make<Literal>(duckdb::Value("abc%"));
                    auto like = lemo::bind_native_like(*connection, make<Like>(input, pattern));
                    auto result = rewritten(like);
                    auto prefix = cast<const StartsWith>(result);
                    check(prefix && prefix->binding_matches_input() && prefix->left() == input &&
                        cast<const Literal>(prefix->right())->value() == duckdb::Value("abc"),
                        "actual LIKE rule validates source and binds exact prefix predicate after GC");
                    auto observed = compiler.evaluate_constant(result);
                    check(value.IsNull() ? observed.IsNull() : observed == duckdb::Value::BOOLEAN(value.ToString() == "abcdef"),
                        "prefix rewrite preserves fixed matching, nonmatching and NULL results");
                }
            } else {
                for (bool missing : {false, true}) {
                    auto a = make<Literal>(missing ? duckdb::Value(duckdb::LogicalType::VARCHAR) : duckdb::Value("a"));
                    auto b = make<Literal>(duckdb::Value("b"));
                    auto tail = make<Literal>(duckdb::Value("c"));
                    auto inner = lemo::bind_native_concat(*connection, {a, b});
                    auto outer = lemo::bind_native_concat(*connection, {inner, tail});
                    auto result = cast<const Concat>(rewritten(outer));
                    check(result && result->binding_matches_input() && result->children().size() == 3 &&
                        result->children()[0] == a && result->children()[1] == b && result->children()[2] == tail,
                        "actual concat rule qualifies and rebinds exact flattened child order after GC");
                    auto observed = compiler.evaluate_constant(result);
                    check(missing ? observed.IsNull() : observed == duckdb::Value("abc"),
                        "operator concat retains independent string and NULL results");
                }
            }
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last typed/string rule root releases its native binding connection");
    }
}

void membership_case_aggregate_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &test_case : std::vector<std::pair<std::string, int>>{{"OptimizeIn", 2}, {"OptimizeIn", 3}, {"OptimizeIn", -1}, {"SimplifyCaseConversionExpressions", 2}, {"EliminateAggregateFilter", 2}}) {
        const auto &short_name = test_case.first;
        const int threshold = test_case.second;
        std::weak_ptr<duckdb::Connection> retained_connection;
        std::weak_ptr<duckdb::Connection> unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            const Captures captures{qualify_native(connection)};
            args.empty_aggregate = decltype(args.empty_aggregate)::make(access, captures,
                [](c::PlanningOwnerAccess &access, const Captures &stored, const c::AggregateFunction &function) {
                    const auto connection = std::get<0>(stored).get().get();
                    const auto *native_function = dynamic_cast<const c::NativeAggregateFunction *>(&function);
                    if (!native_function)
                        throw c::UnsupportedOptimizerPath("native empty aggregate evaluator requires NativeAggregateFunction");
                    return lemo::evaluate_native_aggregate_empty_result(*connection, *native_function);
                });
            args.case_conversion = decltype(args.case_conversion)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::CaseConversionExpression &outer,
                        const c::CaseConversionExpression &inner) {
                    if (!lemo::can_collapse_native_case_conversion(outer, inner)) return false;
                    const auto connection = std::get<0>(stored).get().get();
                    // A removable inner node must not hide an obsolete native definition.
                    (void)lemo::restore_native_case_conversion(*connection, outer);
                    (void)lemo::restore_native_case_conversion(*connection, inner);
                    return true;
                });
            args.optimize_in.in = decltype(args.optimize_in.in)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::In> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_in(request);
                });
            args.optimize_in.in_set = decltype(args.optimize_in.in_set)::make(access, captures,
                [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::InSet> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_in_set(request);
                });
            args.in_set_conversion_threshold = threshold;
            args.optimize_in.equality = decltype(args.optimize_in.equality)::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &stored, const Expression::Ptr &left, const Expression::Ptr &right) {
                    return owner.cast<const EqualTo>(lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(
                        NodeFactory<EqualTo>::make(owner, left, right)));
                });
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            args.in_set_conversion_threshold = 99;
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                return probe->operator_optimization_rule_set();
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling membership/case/aggregate consumer adds no full-service expansion");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "membership/case/aggregate rule honors actual construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "independent membership/case/aggregate rule retains only its native binding connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto connection = retained_connection.lock();
            const auto rewritten = [&](const Expression::Ptr &expression) {
                auto result = cast<const Project>(rule->apply(project(expression)));
                return cast<const Alias>(result->project_list()[0])->child();
            };
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            if (short_name == "OptimizeIn") {
                auto value = make<AttributeReference>("v", duckdb::LogicalType::INTEGER);
                lemo::CatalystExpressionCompiler membership_compiler(*connection, AttributeSeq({value}));
                auto request = membership_compiler.bind_in(make<In>(value, Expression::Children{literal(1), literal(2), literal(3), literal(1)}, false));
                auto result = rewritten(request);
                const bool convert = threshold < 3;
                if (convert) {
                    auto set = cast<const InSet>(result);
                    check(set && set->binding_matches_input() && set->child() == value && set->hset().size() == 3,
                        "captured strict/negative IN threshold produces native InSet after GC");
                } else {
                    auto in = cast<const In>(result);
                    check(in && in->binding_matches_input() && in->value() == value && in->list().size() == 3,
                        "threshold equality deduplicates and rebinds IN without conversion");
                }
                auto one = rewritten(membership_compiler.bind_in(make<In>(value, Expression::Children{literal(1), literal(1)}, false)));
                auto equality = cast<const EqualTo>(one);
                check(equality && equality->binding_matches_input() && equality->left() == value,
                    "single distinct IN item uses retained native equality binder");
                duckdb::DataChunk input;
                input.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::INTEGER});
                input.SetChildCardinality(3);
                input.data[0].SetValue(0, duckdb::Value::INTEGER(1));
                input.data[0].SetValue(1, duckdb::Value::INTEGER(9));
                input.data[0].SetValue(2, duckdb::Value(duckdb::LogicalType::INTEGER));
                auto native = membership_compiler.compile(result);
                duckdb::DataChunk output;
                output.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::BOOLEAN});
                connection->context->RunFunctionInTransaction([&] {
                    duckdb::ExpressionExecutor executor(*connection->context, *native);
                    executor.Execute(input, output);
                });
                check(output.size() == 3 && output.GetValue(0, 0) == duckdb::Value::BOOLEAN(true) &&
                    output.GetValue(0, 1) == duckdb::Value::BOOLEAN(false) && output.GetValue(0, 2).IsNull(),
                    "native IN and InSet preserve fixed match/no-match/NULL truth table");
            } else if (short_name == "SimplifyCaseConversionExpressions") {
                for (auto outer_kind : {CaseConversionKind::Upper, CaseConversionKind::Lower}) {
                    for (auto inner_kind : {CaseConversionKind::Upper, CaseConversionKind::Lower}) {
                        for (const auto &value : std::vector<duckdb::Value>{duckdb::Value("AbC"), duckdb::Value(duckdb::LogicalType::VARCHAR)}) {
                            auto input = make<Literal>(value);
                            auto inner = lemo::bind_native_case_conversion(*connection, inner_kind, input);
                            auto outer = lemo::bind_native_case_conversion(*connection, outer_kind, inner);
                            auto result = cast<const CaseConversionExpression>(rewritten(outer));
                            check(result && result->binding_matches_input() && result->child() == input &&
                                bool(cast<const Upper>(result)) == (outer_kind == CaseConversionKind::Upper),
                                "native qualified case conversion retains outer operation and original input after GC");
                            auto observed = compiler.evaluate_constant(result);
                            check(value.IsNull() ? observed.IsNull() : observed == duckdb::Value(outer_kind == CaseConversionKind::Upper ? "ABC" : "abc"),
                                "four case nesting combinations preserve fixed ASCII/NULL values");
                        }
                    }
                }
            } else {
                auto count = lemo::bind_native_count(*connection, literal(7));
                auto sum = lemo::bind_native_sum(*connection, literal(7));
                auto falsity = Literal::false_literal();
                auto truth = Literal::true_literal();
                auto false_count = count->to_aggregate_expression(true, falsity);
                auto zero = cast<const Literal>(rewritten(false_count));
                auto null = cast<const Literal>(rewritten(sum->to_aggregate_expression(true, falsity)));
                check(zero && zero->value() == duckdb::Value::BIGINT(0) && null && null->value().IsNull() &&
                    null->data_type() == sum->data_type(),
                    "native empty evaluator returns Count zero and typed Sum NULL after GC");
                auto true_count = count->to_aggregate_expression(true, truth);
                auto unfiltered = cast<const AggregateExpression>(rewritten(true_count));
                check(unfiltered && !unfiltered->filter() && unfiltered->aggregate_function() == count &&
                    unfiltered->is_distinct() && unfiltered->mode() == true_count->mode() && unfiltered->result_id() == true_count->result_id(),
                    "TRUE aggregate filter removal preserves function/mode/distinct/result identity");
                auto null_filter = count->to_aggregate_expression(false, make<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN)));
                check(rewritten(null_filter) == null_filter, "NULL aggregate filter is preserved by this rule");
            }
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last membership/case/aggregate rule root releases its native binding connection");
    }
}

void simple_batch_configuration(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (bool enabled : {false, true}) {
        const int partitions = enabled ? 17 : 13;
        std::weak_ptr<duckdb::Connection> unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            unrelated_connection = connection.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(connection)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, connection);
            args.exclude_subquery_refs_from_remove_redundant_aliases = enabled;
            args.cross_join_enabled = enabled;
            args.partition_expression_options.num_shuffle_partitions = partitions;
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            args.exclude_subquery_refs_from_remove_redundant_aliases = !enabled;
            args.cross_join_enabled = !enabled;
            args.partition_expression_options.num_shuffle_partitions = 99;
            auto probe = make<BatchProbe>(settings);
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            auto operators = [&] { OptimizerAssemblyTrace trace; return probe->operator_optimization_rule_set(); }();
            const auto included = operator_service_record;
            const std::string name = "org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAliases";
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            auto excluded = [&] { OptimizerAssemblyTrace trace; return probe->operator_optimization_rule_set(); }();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls && excluded.size() + 1 == operators.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "Operator alias policy reads no full services and keeps actual exclusion");
            auto selected = std::find_if(operators.begin(), operators.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != operators.end(), "actual Operator alias rule exists");
            auto rewrite = [&] { OptimizerAssemblyTrace trace; return probe->rewrite_subquery_batch(); }();
            check(operator_service_record.services.calls == 0 && operator_service_record.values_expression.calls == 0,
                "subquery batch reads predicate rewrite without full-service expansion");
            auto cartesian = [&] { OptimizerAssemblyTrace trace; return probe->check_cartesian_products_batch(); }();
            check(operator_service_record.completed && operator_service_record.services.calls == 0,
                "Cartesian check reads only its stored boolean");
            auto sorts = [&] { OptimizerAssemblyTrace trace; return probe->eliminate_sorts_batch(); }();
            check(operator_service_record.completed && operator_service_record.services.calls == 0 && sorts.rules.size() == 2,
                "sort elimination reads only partition configuration");
            return custom({{"simple configuration consumers", Optimizer::once,
                {*selected, rewrite.rules[5], cartesian.rules[0], sorts.rules[1]}}});
        });
        heap.collect();
        check(unrelated_connection.expired(), "pure configuration consumers retain no unrelated native connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rules = access.borrow(root)->batches()[0].rules;
            auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
            auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
            auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b});
            for (size_t index : {0u, 1u}) {
                auto alias = make<Alias>(a, "a");
                auto projected = make<Project>(Project::ProjectList{alias, b}, leaf);
                auto exists = make<Exists>(make<LocalRelation>(LogicalPlan::Attributes{a}),
                    Expression::Children{alias->to_attribute()}, ExprId::new_expr_id(), Expression::Children{});
                auto input = make<Filter>(exists, projected);
                auto output = rules[index]->apply(input);
                if (enabled) {
                    check(output == input, "captured alias policy protects subquery reference after GC");
                } else {
                    auto filter = cast<const Filter>(output);
                    auto project = filter ? cast<const Project>(filter->child()) : PlanningBorrow<const Project>{};
                    auto query = filter ? cast<const Exists>(filter->condition()) : PlanningBorrow<const Exists>{};
                    check(project && project->project_list()[0] == a && query &&
                        query->outer_attrs()[0]->references().contains(*a),
                        "both actual alias consumers rewrite outer attribute when protection disabled");
                }
            }
            auto join = make<Join>(make<LocalRelation>(LogicalPlan::Attributes{a}),
                make<LocalRelation>(LogicalPlan::Attributes{b}), make<Inner>(), std::nullopt, JoinHint{});
            bool rejected = false;
            try { rules[2]->apply(join); } catch (const CartesianProductError &) { rejected = true; }
            check(rejected == !enabled, "Cartesian switch retains captured accept/reject behavior after GC");
            auto ascending = make<SortOrder>(a, SortDirection::ascending());
            auto descending = make<SortOrder>(a, SortDirection::descending());
            auto global = make<Sort>(SortOrder::Ordering{ascending}, true, leaf);
            auto local = make<Sort>(SortOrder::Ordering{descending}, false, global);
            auto sorted = cast<const Sort>(rules[3]->apply(local));
            auto repartition = sorted ? cast<const RepartitionByExpression>(sorted->child()) : PlanningBorrow<const RepartitionByExpression>{};
            check(repartition && sorted->order() == local->order() && !sorted->global() &&
                repartition->partition_expressions() == LogicalPlan::Expressions{ascending} && repartition->child() == leaf &&
                repartition->num_partitions() == partitions && !repartition->opt_num_partitions() &&
                !repartition->opt_advisory_partition_size(),
                "sort replacement preserves range keys and captured partition count with AQE optional fields unset");
        });
        root.reset();
        heap.collect();
    }
}

void structural_operator_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"SimplifyExtractValueOps", "OptimizeUpdateFields"}) {
        std::weak_ptr<duckdb::Connection> retained_connection;
        std::weak_ptr<duckdb::Connection> unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            const Captures captures{qualify_native(connection)};
            args.collapse_project.constant_evaluator = args.constant_evaluator;
            args.collapse_project.equality = decltype(args.collapse_project.equality)::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &stored, const Expression::Ptr &left, const Expression::Ptr &right) {
                    return owner.cast<const EqualTo>(lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(
                        NodeFactory<EqualTo>::make(owner, left, right)));
                });
            args.collapse_project.map_keys = decltype(args.collapse_project.map_keys)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, const CreateMap &map, const Expression::Ptr &key) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).map_lookup_rewrite_keys_safe(map, key);
                });
            args.update_fields_binder = OptimizeUpdateFields::Binder::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, const PlanningBorrow<const UpdateFields> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_update_fields(request);
                });
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                return probe->operator_optimization_rule_set();
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling structural consumer adds no full-service expansion");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "structural rule honors actual construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "structural rule retains only its needed native binding connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto connection = retained_connection.lock();
            const auto rewritten = [&](const Expression::Ptr &expression) {
                try {
                    auto result = cast<const Project>(rule->apply(project(expression)));
                    return cast<const Alias>(result->project_list()[0])->child();
                } catch (const std::exception &error) {
                    throw std::runtime_error(short_name + " rewrite " + expression->node_name() + ": " + error.what());
                }
            };
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            if (short_name == "SimplifyExtractValueOps") {
                for (const auto &probe : std::vector<duckdb::Value>{duckdb::Value::INTEGER(1), duckdb::Value::INTEGER(9), duckdb::Value(duckdb::LogicalType::INTEGER)}) {
                    auto map = make<CreateMap>(Expression::Children{literal(1), literal(10), literal(2), literal(20)});
                    auto input = make<GetMapValue>(map, make<Literal>(probe));
                    auto result = rewritten(input);
                    auto conditional = cast<const CaseWhen>(result);
                    check(conditional && conditional->branches().size() == 2,
                        "actual extraction rule consumes retained Map key proof after GC");
                    for (const auto &branch : conditional->branches()) {
                        auto comparison = cast<const EqualTo>(branch.first);
                        check(comparison && comparison->binding_matches_input(),
                            "retained extraction equality callback binds native comparisons");
                    }
                    duckdb::Value observed;
                    try { observed = compiler.evaluate_constant(result); }
                    catch (const std::exception &error) { throw std::runtime_error("map probe " + probe.ToString() + ": " + error.what()); }
                    check(probe.IsNull() || probe.GetValue<int32_t>() == 9 ? observed.IsNull() : observed == duckdb::Value::INTEGER(10),
                        "map extraction preserves fixed matching, missing-key and NULL-probe results");
                }
            } else {
                const auto type = duckdb::LogicalType::STRUCT({{"a1", duckdb::LogicalType::INTEGER}});
                for (bool sensitive : {false, true}) {
                    for (bool missing : {false, true}) {
                        auto input = make<AttributeReference>("s", type, missing);
                        lemo::CatalystExpressionCompiler update_compiler(*connection, AttributeSeq({input}));
                        auto first = make<WithField>("x", literal(4), sensitive);
                        auto last = make<WithField>("x", literal(5), sensitive);
                        auto original = update_compiler.bind_update_fields(make<UpdateFields>(input, UpdateFields::Operations{first, last}));
                        auto result = cast<const UpdateFields>(rewritten(original));
                        check(result && result->binding_matches_input() && result->struct_expr() == input &&
                            result->field_ops().size() == 1 && result->field_ops()[0] == last &&
                            result->data_type() == original->data_type() &&
                            same_type_annotations(result->type_annotations(), original->type_annotations()),
                            "actual field-update rule rebinds last-write operations with exact output contract after GC");
                        auto native = update_compiler.compile(result->eval_expr());
                        duckdb::DataChunk source;
                        source.Initialize(duckdb::Allocator::DefaultAllocator(), {type});
                        source.SetChildCardinality(1);
                        source.data[0].SetValue(0, missing ? duckdb::Value(type) :
                            duckdb::Value::STRUCT({{"a1", duckdb::Value::INTEGER(7)}}));
                        duckdb::DataChunk output;
                        output.Initialize(duckdb::Allocator::DefaultAllocator(), {native->GetReturnType()});
                        connection->context->RunFunctionInTransaction([&] {
                            duckdb::ExpressionExecutor executor(*connection->context, *native);
                            executor.Execute(source, output);
                        });
                        check(output.size() == 1 && output.data[0].GetType() == result->data_type(),
                            "native field update preserves bound output type and input cardinality");
                        auto observed = output.GetValue(0, 0);
                        if (missing) {
                            check(observed.IsNull(), "nullable struct input retains original NULL guard");
                        } else {
                            const auto &values = duckdb::StructValue::GetChildren(observed);
                            check(values.size() == 2 && values[0] == duckdb::Value::INTEGER(7) && values[1] == duckdb::Value::INTEGER(5),
                                "field update preserves fixed original and last-write field values for both resolver modes");
                        }
                    }
                }
            }
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last structural rule root releases its native binding connection");
    }
}

void join_operator_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"ReorderJoin", "EliminateOuterJoin",
            "PushDownLeftSemiAntiJoin", "OptimizeJoinCondition"}) {
        std::weak_ptr<duckdb::Connection> retained_connection, unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            const Captures captures{qualify_native(connection)};
            OptimizerServices::Arguments args;
            const auto evaluator = [&](lemo::NativePlanningConnection lease) {
                return ConstantEvaluator::make(access, Captures{qualify_native(lease)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
            };
            args.constant_evaluator = evaluator(unrelated);
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.reorder_join.star_schema_detection = true;
            args.reorder_join.star_schema.statistics.cbo_enabled = true;
            args.reorder_join.star_schema.fact_table_ratio = 0.8;
            args.reorder_join.star_schema.ndv_max_error = 0.07;
            args.reorder_join.star_schema.collapse_project.constant_evaluator = evaluator(connection);
            args.eliminate_outer_join.evaluate = evaluator(connection);
            args.eliminate_outer_join.constraints.constraint_propagation_enabled = false;
            args.eliminate_outer_join.distinct_keys.propagate_distinct_keys_enabled = false;
            args.join_condition_equality = OptimizeJoinCondition::EqualityFactory::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &stored, const Expression::Ptr &left, const Expression::Ptr &right) {
                    return owner.cast<const EqualNullSafe>(lemo::CatalystExpressionCompiler(
                        *std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(NodeFactory<EqualNullSafe>::make(owner, left, right)));
                });
            args.semi_anti_push_down.join_selection.auto_broadcast_join_threshold = -1;
            args.semi_anti_push_down.join_selection.num_shuffle_partitions = 17;
            args.semi_anti_push_down.conjunction.multi_commutative_op_threshold = 2;
            // Capability fixture for INTEGER keys, not a production hash-layout qualification.
            args.semi_anti_push_down.hash_key_support = JoinSelectionHelper::HashKeySupport::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &, const Expression::Ptr &key) {
                    return key->data_type() == duckdb::LogicalType::INTEGER;
                });
            args.semi_anti_push_down.default_literal = ExtractEquiJoinKeys::DefaultLiteralFactory::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &, const Expression::Ptr &key) -> PlanningBorrow<const Literal> {
                    if (key->data_type() != duckdb::LogicalType::INTEGER) throw std::logic_error("fixture key must be INTEGER");
                    return NodeFactory<Literal>::make(owner, duckdb::Value::INTEGER(0));
                });
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            args.reorder_join.star_schema.fact_table_ratio = 0.1;
            args.eliminate_outer_join.constraints.constraint_propagation_enabled = true;
            args.semi_anti_push_down.join_selection.num_shuffle_partitions = 99;
            const auto reorder = settings.services->reorder_join();
            const auto outer = settings.services->eliminate_outer_join();
            const auto semi = settings.services->semi_anti_push_down();
            check(reorder.star_schema_detection && reorder.star_schema.statistics.cbo_enabled &&
                reorder.star_schema.fact_table_ratio == 0.8 && reorder.star_schema.ndv_max_error == 0.07 &&
                reorder.star_schema.collapse_project.constant_evaluator && !outer.constraints.constraint_propagation_enabled &&
                !outer.distinct_keys.propagate_distinct_keys_enabled && outer.evaluate &&
                semi.join_selection.auto_broadcast_join_threshold == -1 && semi.join_selection.num_shuffle_partitions == 17 &&
                semi.conjunction.multi_commutative_op_threshold == 2 && semi.default_literal && semi.hash_key_support &&
                settings.services->join_condition_equality(), "join dependency reads preserve existing query snapshots and callbacks");
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] { OptimizerAssemblyTrace trace; return probe->operator_optimization_rule_set(); };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == omitted.services.calls &&
                included.values_expression.calls == omitted.values_expression.calls,
                "enabling each join consumer adds no full-service expansion");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "join consumer honors actual construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "independent join rule keeps its own dependencies without unrelated evaluator or window connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            const auto rule = access.borrow(root);
            const auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
            const auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
            const auto left = make<LocalRelation>(LogicalPlan::Attributes{a});
            const auto right = make<LocalRelation>(LogicalPlan::Attributes{b});
            if (short_name == "ReorderJoin") {
                auto c = make<AttributeReference>("c", duckdb::LogicalType::INTEGER, true);
                auto third = make<LocalRelation>(LogicalPlan::Attributes{c});
                auto first = make<Join>(left, right, make<Inner>(), std::optional<Expression::Ptr>{}, JoinHint{});
                auto all = make<Join>(first, third, make<Inner>(), std::optional<Expression::Ptr>{}, JoinHint{});
                auto connection = retained_connection.lock();
                lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
                auto predicate = compiler.bind_equality(make<EqualTo>(a, c));
                auto original = make<Filter>(predicate, all);
                auto result = cast<const Project>(rule->apply(original));
                auto upper = result ? cast<const Join>(result->child()) : PlanningBorrow<const Join>{};
                auto lower = upper ? cast<const Join>(upper->left()) : PlanningBorrow<const Join>{};
                check(lower && lower->left() == left && lower->right() == third && upper->right() == right &&
                    lower->condition() && (*lower->condition())->fast_equals(*predicate) && result->same_output(*original),
                    "captured CBO gate bypasses heuristic star stats; positional reorder keeps condition and restores output");
            } else if (short_name == "EliminateOuterJoin") {
                auto join = make<Join>(left, right, make<LeftOuter>(), std::optional<Expression::Ptr>{}, JoinHint{});
                auto input = make<Filter>(make<IsNotNull>(b), join);
                auto result = cast<const Filter>(rule->apply(input));
                auto changed = result ? cast<const Join>(result->child()) : PlanningBorrow<const Join>{};
                check(changed && cast<const Inner>(changed->join_type()) && changed->left() == left && changed->right() == right &&
                    result->condition() == input->condition(), "retained native evaluator proves right-side NULL rejection after GC");
                auto accepting = make<Filter>(make<IsNull>(b), join);
                check(rule->apply(accepting) == accepting, "NULL-accepting filter preserves outer join");
            } else if (short_name == "PushDownLeftSemiAntiJoin") {
                auto grouped = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, left);
                for (bool anti : {false, true}) {
                    JoinType::Ptr type = anti ? JoinType::Ptr(make<LeftAnti>()) : JoinType::Ptr(make<LeftSemi>());
                    auto equality = make<EqualNullSafe>(a, b);
                    auto input = make<Join>(grouped, right, type, std::optional<Expression::Ptr>{equality}, JoinHint{});
                    check(rule->apply(input) == input, "captured disabled broadcast threshold preserves semi/anti aggregate boundary");
                    auto hinted = make<Join>(grouped, right, type, std::optional<Expression::Ptr>{equality},
                        JoinHint{{}, HintInfo{BROADCAST}});
                    auto result = cast<const Aggregate>(rule->apply(hinted));
                    auto lowered = result ? cast<const Join>(result->child()) : PlanningBorrow<const Join>{};
                    check(lowered && lowered->left() == left && lowered->right() == right && lowered->join_type() == type &&
                        lowered->condition() && (*lowered->condition())->fast_equals(*equality) && result->same_output(*hinted),
                        "broadcast hint uses retained default-literal/hash capabilities for NULL-safe semi/anti pushdown after GC");
                }
            } else {
                auto connection = retained_connection.lock();
                lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
                for (const auto &pair : std::vector<std::pair<duckdb::Value, duckdb::Value>>{
                        {duckdb::Value(duckdb::LogicalType::INTEGER), duckdb::Value(duckdb::LogicalType::INTEGER)},
                        {duckdb::Value::INTEGER(1), duckdb::Value::INTEGER(2)}}) {
                    auto l = make<Literal>(pair.first), r = make<Literal>(pair.second);
                    auto equal = cast<const EqualTo>(compiler.bind_equality(make<EqualTo>(l, r)));
                    auto pattern = make<Or>(equal, make<And>(make<IsNull>(l), make<IsNull>(r)));
                    auto input = make<Join>(left, right, make<Inner>(), std::optional<Expression::Ptr>{pattern}, JoinHint{});
                    auto result = cast<const Join>(rule->apply(input));
                    auto condition = result && result->condition() ? cast<const EqualNullSafe>(*result->condition()) : PlanningBorrow<const EqualNullSafe>{};
                    check(condition && condition->binding_matches_input() && condition->left() == l && condition->right() == r &&
                        compiler.evaluate_constant(condition) == duckdb::Value::BOOLEAN(pair.first.IsNull()),
                        "retained native equality binder gives fixed NULL-pair and unequal-pair join acceptance after GC");
                }
            }
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last join rule root releases its native dependency connection");
    }
}

void subquery_operator_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"RewriteCorrelatedScalarSubquery", "RewriteLateralSubquery"}) {
        std::weak_ptr<duckdb::Connection> retained_connection, unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get();
            unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            const auto evaluator = [&](lemo::NativePlanningConnection lease) {
                return ConstantEvaluator::make(access, Captures{qualify_native(lease)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
            };
            OptimizerServices::Arguments args;
            args.constant_evaluator = evaluator(unrelated);
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.decorrelation.domain.bind_comparison = CorrelationComparisonBinder::make(access, Captures{qualify_native(connection)},
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const BinaryComparison> request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_comparison(request);
                });
            args.decorrelation.domain.decorrelate_set_ops_enabled = false;
            args.scalar_subqueries.domain = args.decorrelation.domain;
            args.scalar_subqueries.evaluator = evaluator(short_name == "RewriteCorrelatedScalarSubquery" ? connection : unrelated);
            args.scalar_subqueries.testing = true;
            args.scalar_subqueries.legacy_duplicate_between_input = true;
            args.scalar_subqueries.legacy_incorrect_count_handling = true;
            using ZeroCaptures = std::tuple<ConstantEvaluator>;
            args.decorrelation.eval_aggregate_on_zero_tuples = decltype(args.decorrelation.eval_aggregate_on_zero_tuples)::make(
                access, ZeroCaptures{args.constant_evaluator},
                [](PlanningOwnerAccess &, const ZeroCaptures &stored, const Aggregate &aggregate) {
                    return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(aggregate, std::get<0>(stored));
                });
            OptimizerSettings settings;
            settings.services = make<OptimizerServices>(args);
            args.scalar_subqueries.testing = false;
            args.decorrelation.domain.decorrelate_set_ops_enabled = true;
            const auto scalar = settings.services->scalar_subqueries();
            const auto domain = settings.services->lateral_domain();
            check(scalar.testing && scalar.legacy_duplicate_between_input && scalar.legacy_incorrect_count_handling &&
                scalar.evaluator && scalar.domain.bind_comparison && !scalar.domain.decorrelate_set_ops_enabled &&
                domain.bind_comparison && !domain.decorrelate_set_ops_enabled,
                "subquery reads preserve existing callbacks and nondefault query snapshots");
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] { OptimizerAssemblyTrace trace; return probe->operator_optimization_rule_set(); };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const std::string other_consumers = "org.apache.spark.sql.catalyst.optimizer.OptimizeRand,"
                "org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAggregates,"
                "org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison,"
                "org.apache.spark.sql.catalyst.optimizer.OptimizeCsvJsonExprs";
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", other_consumers);
            const auto rules = build();
            const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", other_consumers + "," + name);
            const auto excluded = build();
            const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == 0 && omitted.services.calls == 0 &&
                included.values_expression.calls == 0 && omitted.values_expression.calls == 0,
                "subquery consumers assemble without full-service expansion when other wide consumers are excluded");
            const auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() == rules.size() &&
                std::any_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "required subquery lowering remains constructed despite a configured exclusion request");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "subquery rule retains its own capabilities without unrelated window or empty-input service connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            const auto rule = access.borrow(root);
            auto connection = retained_connection.lock();
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            auto a = make<AttributeReference>("outer", duckdb::LogicalType::INTEGER, true);
            auto left = make<LocalRelation>(LogicalPlan::Attributes{a});
            auto hint = std::make_shared<HintInfo>(HintInfo{BROADCAST});
            if (short_name == "RewriteCorrelatedScalarSubquery") {
                auto b = make<AttributeReference>("inner", duckdb::LogicalType::INTEGER, true);
                auto right = make<LocalRelation>(LogicalPlan::Attributes{b});
                auto converted = compiler.bind_cast(make<Cast>(make<Literal>(duckdb::Value("7")), duckdb::LogicalType::INTEGER));
                auto value = make<Alias>(converted, "value");
                auto query = make<Project>(Project::ProjectList{value}, right);
                auto sub = make<ScalarSubquery>(query, Expression::Children{a}, ExprId::new_expr_id(),
                    Expression::Children{}, hint, std::optional<bool>{false}, std::optional<bool>{true});
                auto alias = make<Alias>(sub, "scalar");
                auto input = make<Project>(Project::ProjectList{a, alias}, left);
                auto result = cast<const Project>(rule->apply(input));
                auto middle = result ? cast<const Project>(result->child()) : PlanningBorrow<const Project>{};
                auto join = middle ? cast<const Join>(middle->child()) : PlanningBorrow<const Join>{};
                check(join && cast<const LeftSingle>(join->join_type()) && join->left() == left && join->right() == query &&
                    join->hint().right_hint == std::optional<HintInfo>(*hint) && result->output()[1]->expr_id() == alias->expr_id(),
                    "retained scalar evaluator folds native cast in zero-input analysis and preserves LEFT_SINGLE/output identity/hint");
                auto aggregate = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{value}, right);
                auto aggregate_sub = make<ScalarSubquery>(aggregate, Expression::Children{a}, ExprId::new_expr_id(),
                    Expression::Children{}, hint, std::optional<bool>{true}, std::optional<bool>{false});
                auto corrected = cast<const Project>(rule->apply(make<Project>(
                    Project::ProjectList{make<Alias>(aggregate_sub, "default")}, left)));
                auto defaults = corrected ? cast<const Project>(corrected->child()) : PlanningBorrow<const Project>{};
                auto default_alias = defaults ? cast<const Alias>(defaults->project_list().back()) : PlanningBorrow<const Alias>{};
                auto guard = default_alias ? cast<const If>(default_alias->child()) : PlanningBorrow<const If>{};
                auto default_value = guard ? cast<const Literal>(guard->true_value()) : PlanningBorrow<const Literal>{};
                check(default_value && default_value->value() == duckdb::Value::INTEGER(7),
                    "retained evaluator supplies independently specified native Cast value to empty-input correction");
                auto unannotated = make<ScalarSubquery>(query, Expression::Children{a});
                bool rejected = false;
                try { rule->apply(make<Project>(Project::ProjectList{make<Alias>(unannotated, "missing")}, left)); }
                catch (const std::logic_error &error) { rejected = std::string(error.what()).find("Pullup mayHaveCountBug annotation") != std::string::npos; }
                check(rejected, "captured testing option still rejects missing Pullup count annotation after GC");
            } else {
                auto d1 = make<AttributeReference>("domain1", duckdb::LogicalType::INTEGER, true);
                auto d2 = make<AttributeReference>("domain2", duckdb::LogicalType::INTEGER, true);
                auto first = make<DomainJoin>(LogicalPlan::Attributes{d1}, make<OneRowRelation>());
                auto second = make<DomainJoin>(LogicalPlan::Attributes{d2}, make<OneRowRelation>());
                auto query = make<Union>(first, second);
                auto equality = compiler.bind_comparison(make<EqualNullSafe>(d1, a));
                auto sub = make<LateralSubquery>(query, Expression::Children{a}, ExprId::new_expr_id(), Expression::Children{equality}, hint);
                auto predicate = make<IsNotNull>(a);
                auto input = make<LateralJoin>(left, sub, make<LeftOuter>(), std::optional<Expression::Ptr>{predicate});
                auto result = cast<const Join>(rule->apply(input));
                auto branches = result ? cast<const Union>(result->right()) : PlanningBorrow<const Union>{};
                check(branches && cast<const LeftOuter>(result->join_type()) && result->left() == left &&
                    result->hint().right_hint == std::optional<HintInfo>(*hint) && !result->hint().left_hint && result->same_output(*input),
                    "lateral rewrite retains Join type, output and right hint after GC");
                auto conditions = result->condition() ? cast<const And>(*result->condition()) : PlanningBorrow<const And>{};
                check(conditions && conditions->left() == predicate && conditions->right() == equality,
                    "lateral explicit condition precedes pulled domain equality");
                for (const auto &child : branches->children()) {
                    auto aggregate = cast<const Aggregate>(child);
                    auto output = aggregate ? cast<const Alias>(aggregate->aggregate_expressions()[0]) : PlanningBorrow<const Alias>{};
                    check(aggregate && aggregate->child() == left && aggregate->grouping_expressions().size() == 1 &&
                        aggregate->grouping_expressions()[0] == a && output && output->child() == a,
                        "retained domain binder maps each Union domain to the outer grouping expression");
                }
                check(rule->apply(result) == result, "already lowered lateral plan stays unchanged");
            }
        });
        root.reset();
        heap.collect();
        check(retained_connection.expired(), "last subquery rule root releases its native capability connection");
    }
}

void final_operator_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (const auto &short_name : std::vector<std::string>{"OptimizeRand", "RemoveRedundantAggregates",
            "UnwrapCastInBinaryComparison", "OptimizeCsvJsonExprs"}) {
        std::weak_ptr<duckdb::Connection> retained_connection, unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            const std::string name = "org.apache.spark.sql.catalyst.optimizer." + short_name;
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get(); unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            const Captures captures{qualify_native(connection)};
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.eliminate_outer_join.evaluate = args.constant_evaluator;
            args.scalar_subqueries.evaluator = args.constant_evaluator;
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            // Explicit planning qualification fixture; no native Rand generator is installed.
            args.random_range = OptimizeRand::Qualification::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &, const Rand &) { return true; });
            args.distinct_keys.propagate_distinct_keys_enabled = false;
            args.distinct_keys.default_literal = DefaultLiteralFactory::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &, const Expression::Ptr &key) -> PlanningBorrow<const Literal> {
                    if (key->data_type() != duckdb::LogicalType::INTEGER) throw std::logic_error("fixture requires INTEGER key");
                    return NodeFactory<Literal>::make(owner, duckdb::Value::INTEGER(0));
                });
            args.alias_projection = AliasProjectionOptions{17, true};
            args.format_expressions = make<lemo::NativeFormatOptimizerBackend>(connection);
            args.unwrap_comparison = decltype(args.unwrap_comparison)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const BinaryComparison> request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_comparison(request);
                });
            args.unwrap_in = decltype(args.unwrap_in)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const In> request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_in(request);
                });
            args.unwrap_in_set = decltype(args.unwrap_in_set)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const InSet> request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_in_set(request);
                });
            args.unwrap_numeric_literal = decltype(args.unwrap_numeric_literal)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const Cast> conversion, PlanningBorrow<const Literal> value) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).unwrap_numeric_literal(conversion, value);
                });
            args.unwrap_numeric_qualification = decltype(args.unwrap_numeric_qualification)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const Cast> conversion) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).can_unwrap_numeric_cast(conversion);
                });
            args.unwrap_temporal_literal = decltype(args.unwrap_temporal_literal)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const Cast> conversion, PlanningBorrow<const Literal> value) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).unwrap_temporal_literal(conversion, value);
                });
            OptimizerSettings settings; settings.services = make<OptimizerServices>(args);
            args.alias_projection.candidate_limit = 99;
            args.distinct_keys.propagate_distinct_keys_enabled = true;
            check(!settings.services->distinct_keys().propagate_distinct_keys_enabled &&
                settings.services->alias_projection().candidate_limit == 17 && settings.services->random_range() &&
                settings.services->format_expressions() && settings.services->unwrap_comparison() && settings.services->unwrap_in() &&
                settings.services->unwrap_in_set() && settings.services->unwrap_numeric_literal() &&
                settings.services->unwrap_numeric_qualification() && settings.services->unwrap_temporal_literal(),
                "final dependency readers preserve original callbacks and query snapshots without caller mutation");
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] { OptimizerAssemblyTrace trace; return probe->operator_optimization_rule_set(); };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto rules = build(); const auto included = operator_service_record;
            Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", name);
            const auto excluded = build(); const auto omitted = operator_service_record;
            Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
            check(included.completed && omitted.completed && included.services.calls == 0 && omitted.services.calls == 0 &&
                included.values_expression.calls == 0 && omitted.values_expression.calls == 0,
                "complete actual Operator rule set has zero full-service expansions with each optional rule enabled or excluded");
            auto selected = std::find_if(rules.begin(), rules.end(), [&](const auto &rule) { return rule->rule_name() == name; });
            check(selected != rules.end() && excluded.size() + 1 == rules.size() &&
                std::none_of(excluded.begin(), excluded.end(), [&](const auto &rule) { return rule->rule_name() == name; }),
                "final optional consumers retain construction-time exclusion");
            return *selected;
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "final independent rule roots retain required capabilities without unrelated evaluator/window connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root); auto connection = retained_connection.lock();
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            if (short_name == "OptimizeRand") {
                auto input = project(compiler.bind_comparison(
                    make<LessThan>(Rand::from_seed(5), make<Literal>(duckdb::Value::DOUBLE(1)))));
                auto result = cast<const Project>(rule->apply(input));
                auto value = cast<const Literal>(cast<const Alias>(result->project_list()[0])->child());
                check(value && value->value() == duckdb::Value::BOOLEAN(true) && result->same_output(*input),
                    "retained explicit range fixture applies source Rand less-than-one endpoint after GC");
                check(make<OptimizeRand>()->apply(input) == input,
                    "missing native Rand qualification keeps original comparison; this fixture does not install execution");
            } else if (short_name == "RemoveRedundantAggregates") {
                auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
                auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a});
                auto lower = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, leaf);
                auto upper = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, lower);
                auto result = cast<const Aggregate>(rule->apply(upper));
                auto projection = result ? cast<const Project>(result->child()) : PlanningBorrow<const Project>{};
                check(projection && projection->child() == leaf && projection->project_list()[0] == a &&
                    projection->projection_options().candidate_limit == 17 && !projection->projection_options().empty_to_null_ordering_compatible,
                    "redundant lower aggregate becomes projection with captured limit and existing ordering override");
                auto count = make<Alias>(lemo::bind_native_count(*connection, a)->to_aggregate_expression(), "n");
                auto grouped = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a, count}, leaf);
                auto distinct = make<Aggregate>(Expression::Children{a, count->to_attribute()},
                    Aggregate::AggregateList{a, count->to_attribute()}, grouped);
                check(rule->apply(distinct) == distinct,
                    "captured disabled distinct-key propagation preserves upper grouping on fresh plan");
            } else if (short_name == "OptimizeCsvJsonExprs") {
                const auto type = duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}, {"b", duckdb::LogicalType::VARCHAR}});
                auto parser = cast<const JsonToStructs>(lemo::bind_native_format_expression(*connection,
                    make<JsonToStructs>(AnnotatedType(type), FormatOptions{}, make<Literal>(duckdb::Value("{\"a\":7,\"b\":\"unused\"}")))));
                auto field = make<GetStructField>(parser, 0);
                auto alias = make<Alias>(field, "json", ExprId::new_expr_id(), std::vector<std::string>{}, std::optional<Metadata>{Metadata{}});
                auto input = make<Project>(Project::ProjectList{alias}, make<LocalRelation>(LogicalPlan::Attributes{}));
                auto result = cast<const Project>(rule->apply(input));
                auto extraction = cast<const GetStructField>(cast<const Alias>(result->project_list()[0])->child());
                auto pruned = extraction ? cast<const JsonToStructs>(extraction->child()) : PlanningBorrow<const JsonToStructs>{};
                check(pruned && pruned->binding_matches_input() && duckdb::StructType::GetChildCount(pruned->data_type()) == 1 &&
                    compiler.evaluate_constant(extraction) == duckdb::Value::INTEGER(7) && result->same_output(*input),
                    "retained native format backend prunes JSON schema and preserves fixed field value and output identity");
                check(make<OptimizeCsvJsonExprs>()->apply(input) == input, "missing format backend preserves parser");
            } else {
                auto a = make<AttributeReference>("small", duckdb::LogicalType::SMALLINT, true);
                auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a});
                auto conversion = compiler.bind_cast(make<Cast>(a, duckdb::LogicalType::INTEGER));
                const auto rewrite = [&](const Expression::Ptr &expression) {
                    auto input = make<Project>(Project::ProjectList{make<Alias>(expression, "value")}, leaf);
                    auto result = cast<const Project>(rule->apply(input));
                    check(result->same_output(*input), "native unwrapping preserves public output");
                    return cast<const Alias>(result->project_list()[0])->child();
                };
                auto comparison = cast<const BinaryComparison>(rewrite(compiler.bind_comparison(make<EqualTo>(conversion, literal(10)))));
                check(comparison && comparison->left() == a && comparison->binding_matches_input() &&
                    cast<const Literal>(comparison->right())->value() == duckdb::Value::SMALLINT(10),
                    "retained qualification/literal/comparison services unwrap widening to exact SMALLINT literal");
                for (bool hashed : {false, true}) {
                    Expression::Ptr original;
                    if (hashed) original = compiler.bind_in_set(make<InSet>(conversion,
                        LiteralValueSet({duckdb::Value::INTEGER(10), duckdb::Value::INTEGER(40000), duckdb::Value(duckdb::LogicalType::INTEGER)})));
                    else original = compiler.bind_in(make<In>(conversion, Expression::Children{
                        literal(10), literal(40000), make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER))}));
                    auto result = rewrite(original);
                    auto membership = cast<const In>(result); auto set = cast<const InSet>(result);
                    check((membership && membership->value() == a && membership->binding_matches_input()) ||
                        (set && set->child() == a && set->binding_matches_input()),
                        "retained IN and InSet binders rebuild membership on original SMALLINT input after GC");
                    lemo::CatalystExpressionCompiler row_compiler(*connection, AttributeSeq({a}));
                    auto native = row_compiler.compile(result);
                    duckdb::DataChunk input; input.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::SMALLINT});
                    input.SetChildCardinality(3);
                    input.data[0].SetValue(0, duckdb::Value(duckdb::LogicalType::SMALLINT));
                    input.data[0].SetValue(1, duckdb::Value::SMALLINT(1)); input.data[0].SetValue(2, duckdb::Value::SMALLINT(10));
                    duckdb::DataChunk output; output.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::BOOLEAN});
                    connection->context->RunFunctionInTransaction([&] {
                        duckdb::ExpressionExecutor executor(*connection->context, *native); executor.Execute(input, output);
                    });
                    check(output.size() == 3 && output.GetValue(0, 0).IsNull() && output.GetValue(0, 1).IsNull() &&
                        output.GetValue(0, 2) == duckdb::Value::BOOLEAN(true),
                        "unwrapped membership preserves fixed NULL, missing-with-NULL-list and matching results");
                }
            }
        });
        root.reset(); heap.collect();
        check(retained_connection.expired(), "last final-consumer rule root releases native capability connection");
    }
}

void independent_batch_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (int mode = 0; mode < 6; ++mode) {
        std::weak_ptr<duckdb::Connection> retained_connection, unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            using Conf = lemo::sql::internal::SQLConf;
            Conf::ExistingScope scope(std::make_shared<Conf>());
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get(); unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            const Captures captures{qualify_native(connection)};
            const auto evaluator = [&](lemo::NativePlanningConnection lease) {
                return ConstantEvaluator::make(access, Captures{qualify_native(lease)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
            };
            OptimizerServices::Arguments args;
            args.constant_evaluator = evaluator(unrelated);
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.distinct_keys.propagate_distinct_keys_enabled = false;
            args.distinct_keys.default_literal = DefaultLiteralFactory::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &, const Expression::Ptr &key) -> PlanningBorrow<const Literal> {
                    return NodeFactory<Literal>::make(owner, duckdb::Value(key->data_type()));
                });
            args.statistics.cbo_enabled = true;
            args.statistics.default_size_in_bytes = 12345;
            args.statistics.constant_evaluator = evaluator(connection);
            args.join_reorder.star_schema.statistics = args.statistics;
            args.join_reorder.join_reorder_enabled = true;
            args.join_reorder.dp_threshold = 2;
            args.join_reorder.cardinality_weight = 0.25;
            args.distinct_aggregates.equality = decltype(args.distinct_aggregates.equality)::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &stored, const Expression::Ptr &left, const Expression::Ptr &right) {
                    return owner.cast<const EqualTo>(lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(
                        NodeFactory<EqualTo>::make(owner, left, right)));
                });
            args.distinct_aggregates.max = decltype(args.distinct_aggregates.max)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &child) -> PlanningBorrow<const AggregateFunction> {
                    return lemo::bind_native_max(*std::get<0>(stored).get().get(), child);
                });
            args.distinct_aggregates.first = decltype(args.distinct_aggregates.first)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &child, bool ignore_nulls) -> PlanningBorrow<const AggregateFunction> {
                    return lemo::bind_native_first(*std::get<0>(stored).get().get(), child, ignore_nulls);
                });
            args.set_operations = make<lemo::NativeSetOperationBackend>(connection);
            args.decimal_aggregates = make<lemo::NativeDecimalAggregateBackend>(connection);
            OptimizerSettings settings; settings.services = make<OptimizerServices>(args);
            args.statistics.default_size_in_bytes = 99; args.join_reorder.dp_threshold = 99;
            args.distinct_keys.propagate_distinct_keys_enabled = true;
            check(!settings.services->distinct_keys().propagate_distinct_keys_enabled &&
                settings.services->statistics().cbo_enabled && settings.services->statistics().default_size_in_bytes == 12345 &&
                settings.services->join_reorder().dp_threshold == 2 && settings.services->join_reorder().cardinality_weight == 0.25 &&
                settings.services->join_reorder().star_schema.statistics.default_size_in_bytes == 12345,
                "independent batches keep existing query statistics, key policy and CBO snapshots");
            auto probe = make<BatchProbe>(settings);
            const auto build = [&] {
                OptimizerAssemblyTrace trace;
                switch (mode) {
                case 0: return probe->eliminate_distinct_batch();
                case 1: return probe->update_cte_relation_stats_batch();
                case 2: return probe->join_reorder_batch();
                case 3: return probe->distinct_aggregate_rewrite_batch();
                case 4: return probe->replace_operators_batch();
                default: return probe->decimal_optimizations_batch();
                }
            };
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto batch = build();
            check(operator_service_record.completed && operator_service_record.services.calls == 0 &&
                operator_service_record.values_expression.calls == 0 && batch.rules.size() == (mode == 4 ? 7 : 1),
                "six actual batches assemble their complete rule lists without full-service expansion");
            if (mode == 4 || mode == 5) {
                OptimizerSettings missing; missing.services = make<OptimizerServices>(OptimizerServices::Arguments{});
                bool rejected = false;
                try {
                    auto absent = make<BatchProbe>(missing);
                    if (mode == 4) absent->replace_operators_batch(); else absent->decimal_optimizations_batch();
                } catch (const UnsupportedOptimizerPath &error) {
                    rejected = std::string(error.what()).find(mode == 4 ? "set-operation backend" : "qualified native aggregate backend") != std::string::npos;
                }
                check(rejected, "missing backend keeps existing explicit batch rejection");
                if (mode == 5) {
                    Conf::get()->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.DecimalAggregates");
                    auto excluded = make<BatchProbe>()->decimal_optimizations_batch();
                    Conf::get()->unset_conf("spark.sql.optimizer.excludedRules");
                    check(excluded.rules.empty(), "excluded decimal batch does not read or require a service context");
                }
            }
            return batch.rules[mode == 4 ? 6 : 0];
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "independent batch rule retains its own callbacks/backend without unrelated evaluator/window connection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root); auto connection = retained_connection.lock();
            auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
            auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
            auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a, b});
            if (mode == 0) {
                auto maximum = lemo::bind_native_max(*connection, a)->to_aggregate_expression(true);
                auto count = lemo::bind_native_count(*connection, a)->to_aggregate_expression(true);
                auto input = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{
                    make<Alias>(maximum, "max"), make<Alias>(count, "count")}, leaf);
                auto result = cast<const Aggregate>(rule->apply(input));
                auto first = cast<const AggregateExpression>(cast<const Alias>(result->aggregate_expressions()[0])->child());
                auto second = cast<const AggregateExpression>(cast<const Alias>(result->aggregate_expressions()[1])->child());
                check(!first->is_distinct() && second->is_distinct() && first->aggregate_function() == maximum->aggregate_function() &&
                    first->result_id() == maximum->result_id() && result->same_output(*input),
                    "EliminateDistinct removes only duplicate-agnostic MAX while disabled keys keep COUNT DISTINCT");
            } else if (mode == 1) {
                auto source = make<Range>(0, 7, 1, std::optional<int32_t>{2});
                auto definition = make<CTERelationDef>(source, 51);
                auto reference = make<CTERelationRef>(51, true, source->output(), false);
                auto input = make<WithCTE>(reference, WithCTE::Definitions{definition});
                auto result = cast<const WithCTE>(rule->apply(input));
                auto updated = result ? cast<const CTERelationRef>(result->plan()) : PlanningBorrow<const CTERelationRef>{};
                check(updated && updated->stats_opt() && updated->stats_opt()->row_count == std::optional<BigInt>{BigInt(7)} &&
                    !reference->stats_opt() && result->same_output(*input),
                    "CTE batch transfers exact seven-row Range statistics without mutating input reference");
            } else if (mode == 2) {
                lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
                auto c = make<AttributeReference>("c", duckdb::LogicalType::INTEGER, true);
                auto right = make<LocalRelation>(LogicalPlan::Attributes{c});
                auto middle = make<LocalRelation>(LogicalPlan::Attributes{b});
                auto first = make<Join>(make<LocalRelation>(LogicalPlan::Attributes{a}), middle, make<Inner>(),
                    std::optional<Expression::Ptr>{compiler.bind_equality(make<EqualTo>(a, b))}, JoinHint{});
                auto input = make<Join>(first, right, make<Inner>(), std::optional<Expression::Ptr>{compiler.bind_equality(make<EqualTo>(a, c))}, JoinHint{});
                check(rule->apply(input)->fast_equals(*input), "captured CBO threshold two keeps a three-item join shape and predicates");
            } else if (mode == 3) {
                auto distinct_a = lemo::bind_native_count(*connection, a)->to_aggregate_expression(true,
                    Expression::Ptr(make<IsNotNull>(a)));
                auto distinct_b = lemo::bind_native_count(*connection, b)->to_aggregate_expression(true);
                auto sum = lemo::bind_native_sum(*connection, a)->to_aggregate_expression();
                auto input = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{
                    make<Alias>(distinct_a, "a"), make<Alias>(distinct_b, "b"), make<Alias>(sum, "sum")}, leaf);
                auto result = cast<const Aggregate>(rule->apply(input));
                auto lower = result ? cast<const Aggregate>(result->child()) : PlanningBorrow<const Aggregate>{};
                check(lower && cast<const Expand>(lower->child()) && result->same_output(*input),
                    "retained DISTINCT max/first/equality services build two-level aggregation with Expand after GC");
            } else if (mode == 4) {
                auto input = make<Deduplicate>(LogicalPlan::Attributes{a}, leaf);
                auto result = cast<const Aggregate>(rule->apply(input));
                auto value = result ? cast<const Alias>(result->aggregate_expressions()[1]) : PlanningBorrow<const Alias>{};
                auto call = value ? cast<const AggregateExpression>(value->child()) : PlanningBorrow<const AggregateExpression>{};
                check(result && result->child() == leaf && result->grouping_expressions()[0] == a && call &&
                    call->aggregate_function()->children()[0] == b && result->output()[0]->expr_id() == a->expr_id() &&
                    result->output()[1]->name() == b->name() && result->output()[1]->data_type() == b->data_type() &&
                    result->output()[1]->expr_id() != b->expr_id(),
                    "actual seventh replacement rule keeps key identity and creates native First alias for nonkey output");
                auto parent = cast<const Project>(rule->apply(make<Project>(Project::ProjectList{a, b}, input)));
                auto child = parent ? cast<const Aggregate>(parent->child()) : PlanningBorrow<const Aggregate>{};
                check(child && parent->output()[0]->expr_id() == a->expr_id() &&
                    parent->output()[1]->expr_id() == child->output()[1]->expr_id(),
                    "Deduplicate lowering maps parent references to the fresh nonkey alias identity");
            } else {
                auto amount = make<AttributeReference>("amount", duckdb::LogicalType::DECIMAL(4, 1), true);
                auto source = make<LocalRelation>(LogicalPlan::Attributes{amount});
                auto sum = lemo::bind_native_sum(*connection, amount)->to_aggregate_expression();
                auto input = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{make<Alias>(sum, "sum")}, source);
                auto result = cast<const Aggregate>(rule->apply(input));
                auto value = result ? cast<const Alias>(result->aggregate_expressions()[0]) : PlanningBorrow<const Alias>{};
                auto decimal = value ? cast<const MakeDecimal>(value->child()) : PlanningBorrow<const MakeDecimal>{};
                check(decimal && decimal->precision() == 38 && decimal->scale() == 1 && !decimal->null_on_overflow() &&
                    result->same_output(*input), "retained decimal backend preserves native checked Decimal(38,1) SUM finalization");
            }
        });
        root.reset(); heap.collect();
        check(retained_connection.expired(), "last independent-batch rule root releases its native capabilities");
    }
}

void composite_batch_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (int mode = 0; mode < 8; ++mode) {
        std::weak_ptr<duckdb::Connection> retained_connection, unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get(); unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            const Captures captures{qualify_native(connection)};
            const auto evaluator = [&](lemo::NativePlanningConnection lease) {
                return ConstantEvaluator::make(access, Captures{qualify_native(lease)},
                    [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                        return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                    });
            };
            OptimizerServices::Arguments args;
            args.constant_evaluator = evaluator(unrelated);
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.collapse_project.constant_evaluator = evaluator(connection);
            args.alias_projection = AliasProjectionOptions{17, true};
            args.optimize_one_row_relation_subquery = true;
            args.always_inline_one_row_relation_subquery = false;
            args.pull_out_nested_data_outer_ref_expressions_enabled = false;
            args.pullup_correlated_predicates.scalar_subquery_use_single_join = false;
            args.decorrelation.domain.bind_comparison = CorrelationComparisonBinder::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const BinaryComparison> request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_comparison(request);
                });
            args.predicate_subqueries.domain = args.decorrelation.domain;
            args.predicate_subqueries.optimize_uncorrelated_in_subqueries_in_join_condition = false;
            args.predicate_subqueries.first = decltype(args.predicate_subqueries.first)::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, Expression::Ptr child) -> PlanningBorrow<const AggregateFunction> {
                    return lemo::bind_native_first(*std::get<0>(stored).get().get(), child, false);
                });
            args.infer_filters.constraints.constraint_propagation_enabled = false;
            args.infer_filters.constraints.null_safe_equality = ConstraintOptions::EqualityFactory::make(access, captures,
                [](PlanningOwnerAccess &owner, const Captures &stored, const Expression::Ptr &left, const Expression::Ptr &right) {
                    return owner.cast<const EqualNullSafe>(lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(
                        NodeFactory<EqualNullSafe>::make(owner, left, right)));
                });
            args.infer_filters.projection = args.alias_projection;
            args.infer_filters.conjunction.multi_commutative_op_threshold = 2;
            args.legacy_size_of_null = true;
            args.generate_comparison = InferFiltersFromGenerateOptions::ComparisonBinder::make(access, captures,
                [](PlanningOwnerAccess &, const Captures &stored, PlanningBorrow<const BinaryComparison> request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_comparison(request);
                });
            OptimizerSettings settings; settings.services = make<OptimizerServices>(args);
            args.always_inline_one_row_relation_subquery = true;
            args.infer_filters.constraints.constraint_propagation_enabled = true;
            check(settings.services->optimize_one_row_relation_subquery() && !settings.services->always_inline_one_row_relation_subquery() &&
                !settings.services->pull_out_nested_data_outer_ref_expressions_enabled() &&
                !settings.services->pullup_correlated_predicates().scalar_subquery_use_single_join &&
                !settings.services->predicate_subqueries().optimize_uncorrelated_in_subqueries_in_join_condition &&
                !settings.services->infer_filters().constraints.constraint_propagation_enabled &&
                settings.services->infer_filters().projection.candidate_limit == 17 && settings.services->legacy_size_of_null(),
                "composite batch readers preserve existing nondefault query snapshots");
            auto probe = make<BatchProbe>(settings);
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto batch = [&] {
                OptimizerAssemblyTrace trace;
                if (mode == 0 || mode == 1 || mode == 6) return probe->pullup_correlated_expressions_batch();
                if (mode == 2 || mode == 7) return probe->subquery_batch();
                if (mode == 3) return probe->rewrite_subquery_batch();
                return probe->infer_filters_batch();
            }();
            check(operator_service_record.completed && operator_service_record.services.calls == 0 &&
                operator_service_record.values_expression.calls == 0 && batch.rules.size() ==
                    ((mode == 0 || mode == 1 || mode == 6) ? 3 : mode == 3 ? 7 : 2),
                "four actual complete composite batches assemble without full-service expansion");
            const size_t index = mode == 0 ? 2 : (mode == 2 || mode == 5 || mode == 6) ? 1 : 0;
            return batch.rules[index];
        });
        heap.collect();
        check(retained_connection.expired() == (mode == 6) && unrelated_connection.expired() == (mode != 7),
            "standalone rules retain only required services; recursive OptimizeSubqueries intentionally keeps its optimizer owner");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root);
            auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
            auto left = make<LocalRelation>(LogicalPlan::Attributes{a});
            if (mode == 6 || mode == 7) {
                check(rule->apply(left) == left, "disabled nested extraction or unrelated recursive-subquery root preserves input");
                return;
            }
            auto connection = retained_connection.lock();
            lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
            if (mode == 0) {
                auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
                auto right = make<LocalRelation>(LogicalPlan::Attributes{b});
                auto condition = compiler.bind_comparison(make<EqualTo>(b, make<OuterReference>(a)));
                auto sub = make<Exists>(make<Filter>(condition, right), Expression::Children{a});
                auto input = make<Project>(Project::ProjectList{make<Alias>(sub, "exists")}, left);
                auto result = cast<const Project>(rule->apply(input));
                auto rewritten = cast<const Exists>(cast<const Alias>(result->project_list()[0])->child());
                check(rewritten && rewritten->expr_id() == sub->expr_id() && rewritten->join_cond().size() == 1 &&
                    !SubExprUtils::has_outer_references(*rewritten->plan()),
                    "actual Pullup keeps subquery identity while lifting native correlated equality after GC");
            } else if (mode == 1 || mode == 2) {
                auto inner = make<Project>(Project::ProjectList{make<Alias>(make<OuterReference>(a), "inner")}, make<OneRowRelation>());
                auto sub = make<ScalarSubquery>(inner, Expression::Children{a});
                auto alias = make<Alias>(sub, "value");
                auto input = make<Project>(Project::ProjectList{alias}, left);
                auto result = cast<const Project>(rule->apply(input));
                auto output = cast<const Alias>(result->project_list()[0]);
                check(output && !SubqueryExpression<LogicalPlan>::has_subquery(*output->child()) &&
                    !SubExprUtils::contains_outer(*output->child()) && output->expr_id() == alias->expr_id() && result->child() == left,
                    "both actual OneRow consumers inline simple outer attribute with output identity and no outer wrapper");
            } else if (mode == 3) {
                auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
                auto right = make<LocalRelation>(LogicalPlan::Attributes{b});
                auto list = make<ListQuery>(right, Expression::Children{}, ExprId::new_expr_id(), 1);
                auto predicate = compiler.bind_in_subquery(make<InSubquery>(Expression::Children{a}, list));
                auto input = make<Filter>(predicate, left);
                auto result = rule->apply(input);
                auto join = cast<const Join>(result);
                if (auto project = cast<const Project>(result)) join = cast<const Join>(project->child());
                auto equality = join && join->condition() ? cast<const EqualTo>(*join->condition()) : PlanningBorrow<const EqualTo>{};
                check(join && cast<const LeftSemi>(join->join_type()) && equality && equality->binding_matches_input() &&
                    equality->left() == a && equality->right() == b && result->same_output(*input),
                    "actual predicate rewrite uses retained domain comparison binder for IN semi join");
            } else if (mode == 4) {
                auto array = make<AttributeReference>("items", duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER), true);
                auto source = make<LocalRelation>(LogicalPlan::Attributes{array});
                auto generator = make<Explode>(array);
                auto element = make<AttributeReference>("element", duckdb::LogicalType::INTEGER, true);
                auto input = make<Generate>(generator, std::vector<int32_t>{0}, false,
                    std::optional<std::string>{}, LogicalPlan::Attributes{element}, source);
                auto result = cast<const Generate>(rule->apply(input));
                auto filter = result ? cast<const Filter>(result->child()) : PlanningBorrow<const Filter>{};
                check(filter && filter->child() == source && filter->projection_options().candidate_limit == 17 &&
                    !filter->projection_options().empty_to_null_ordering_compatible,
                    "actual generator inference preserves captured projection limit and existing ordering override");
                bool positive = false, nonnull = false;
                const auto terms = PredicateHelper::split_conjunctive_predicates(filter->condition());
                for (const auto &term : terms) {
                    if (auto comparison = cast<const GreaterThan>(term)) {
                        auto size = cast<const Size>(comparison->left());
                        positive = size && size->child() == array && size->legacy_size_of_null() && comparison->binding_matches_input() &&
                            cast<const Literal>(comparison->right())->value() == duckdb::Value::INTEGER(0);
                    }
                    if (auto check_null = cast<const IsNotNull>(term)) nonnull = check_null->child() == array;
                }
                check(terms.size() == 2 && positive && nonnull, "retained generate binder creates exactly Size(items)>0 and nonnull predicates with captured legacy mode");
            } else {
                auto predicate = compiler.bind_comparison(make<EqualTo>(a, literal(1)));
                auto input = make<Filter>(predicate, left);
                check(rule->apply(input) == input, "captured disabled constraint propagation keeps actual filter unchanged");
            }
        });
        root.reset(); heap.collect();
        check(retained_connection.expired() && unrelated_connection.expired(),
            "last composite rule root releases required services including recursive owner graph");
    }
}

void final_batch_dependencies(lemo::execution::PlanningHeapHost &heap) {
    duckdb::DuckDB database(nullptr);
    for (bool normalizer : {false, true}) {
        std::weak_ptr<duckdb::Connection> retained_connection, unrelated_connection;
        auto root = heap.export_root([&](PlanningOwnerAccess &access) {
            auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            auto unrelated = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
            retained_connection = connection.get(); unrelated_connection = unrelated.get();
            using Captures = std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
            const Captures binder{qualify_native(connection)};
            const Captures other{qualify_native(normalizer ? connection : unrelated)};
            OptimizerServices::Arguments args;
            args.constant_evaluator = ConstantEvaluator::make(access, Captures{qualify_native(unrelated)},
                [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).evaluate_for_folding(expression);
                });
            args.window_functions = lemo::make_native_window_functions_backend(access, unrelated);
            args.normalize_floating_numbers.bind_named_struct = decltype(args.normalize_floating_numbers.bind_named_struct)::make(access, binder,
                [](PlanningOwnerAccess &, const Captures &stored, const PlanningBorrow<const CreateNamedStruct> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_named_struct(request);
                });
            args.normalize_floating_numbers.bind_normalize = decltype(args.normalize_floating_numbers.bind_normalize)::make(access, other,
                [](PlanningOwnerAccess &, const Captures &stored, const PlanningBorrow<const NormalizeNaNAndZero> &request) {
                    return lemo::bind_native_normalize_nan_and_zero(*std::get<0>(stored).get().get(), request);
                });
            args.normalize_floating_numbers.bind_comparison = decltype(args.normalize_floating_numbers.bind_comparison)::make(access, other,
                [](PlanningOwnerAccess &, const Captures &stored, const PlanningBorrow<const BinaryComparison> &request) {
                    return lemo::CatalystExpressionCompiler(*std::get<0>(stored).get().get(), AttributeSeq({})).bind_equality(request);
                });
            args.normalize_floating_numbers.default_literal = DefaultLiteralFactory::make(access, other,
                [](PlanningOwnerAccess &owner, const Captures &, const Expression::Ptr &key) -> PlanningBorrow<const Literal> {
                    if (key->data_type() != duckdb::LogicalType::DOUBLE) throw std::logic_error("fixture requires DOUBLE key");
                    return NodeFactory<Literal>::make(owner, duckdb::Value::DOUBLE(0));
                });
            args.normalize_floating_numbers.qualify_struct_decomposition = decltype(args.normalize_floating_numbers.qualify_struct_decomposition)::make(
                access, other, [](PlanningOwnerAccess &, const Captures &, const Expression::Ptr &) { return false; });
            OptimizerSettings settings; settings.services = make<OptimizerServices>(args);
            check(settings.services->named_struct_binder() && settings.services->normalize_floating_numbers().bind_normalize &&
                settings.services->normalize_floating_numbers().bind_comparison &&
                settings.services->normalize_floating_numbers().qualify_struct_decomposition,
                "last batch readers preserve existing native bindings and qualification callback");
            auto probe = make<BatchProbe>(settings);
            OptimizerAssemblyTrace::Scope observer(record_operator_service_assembly);
            const auto batch = [&] {
                OptimizerAssemblyTrace trace;
                return normalizer ? probe->normalize_floating_numbers_batch() : probe->object_expressions_optimization_batch();
            }();
            check(operator_service_record.completed && operator_service_record.services.calls == 0 &&
                operator_service_record.values_expression.calls == 0 && batch.rules.size() == (normalizer ? 1 : 4),
                "last two actual complete batches assemble without full-service expansion");
            return batch.rules[normalizer ? 0 : 2];
        });
        heap.collect();
        check(!retained_connection.expired() && unrelated_connection.expired(),
            "serializer keeps only nested named-struct binder; normalizer keeps own bindings without unrelated query services");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule = access.borrow(root); auto connection = retained_connection.lock();
            if (!normalizer) {
                auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
                auto leaf = make<LocalRelation>(LogicalPlan::Attributes{a});
                lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({a}));
                auto structure = compiler.bind_named_struct(make<CreateNamedStruct>(Expression::Children{
                    make<Literal>(duckdb::Value("first")), a, make<Literal>(duckdb::Value("kept")), a}));
                auto branch = make<If>(make<IsNull>(a), make<Literal>(duckdb::Value(structure->data_type()), structure->type_annotations()), structure);
                auto payload = make<Alias>(branch, "payload"), unused = make<Alias>(a, "unused");
                auto source = make<SerializeFromObject>(SerializeFromObject::Serializer{payload, unused}, leaf);
                auto input = make<Project>(Project::ProjectList{make<Alias>(make<GetStructField>(payload->to_attribute(), 1), "kept")}, source);
                auto result = cast<const Project>(rule->apply(input));
                auto pruned = result ? cast<const SerializeFromObject>(result->child()) : PlanningBorrow<const SerializeFromObject>{};
                auto conditional = pruned ? cast<const If>(cast<const Alias>(pruned->serializer()[0])->child()) : PlanningBorrow<const If>{};
                check(pruned && pruned->serializer().size() == 1 && conditional &&
                    duckdb::StructType::GetChildCount(conditional->data_type()) == 1 &&
                    conditional->true_value()->data_type() == conditional->false_value()->data_type() && result->same_output(*input),
                    "actual serializer rule prunes unused root/field and rebinds the matching typed NULL branch after GC");
                auto native = compiler.compile(conditional);
                duckdb::DataChunk data; data.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::INTEGER});
                data.SetChildCardinality(2); data.data[0].SetValue(0, duckdb::Value(duckdb::LogicalType::INTEGER));
                data.data[0].SetValue(1, duckdb::Value::INTEGER(7));
                duckdb::DataChunk output; output.Initialize(duckdb::Allocator::DefaultAllocator(), {conditional->data_type()});
                connection->context->RunFunctionInTransaction([&] {
                    duckdb::ExpressionExecutor executor(*connection->context, *native); executor.Execute(data, output);
                });
                check(output.size() == 2 && output.GetValue(0, 0).IsNull() &&
                    duckdb::StructValue::GetChildren(output.GetValue(0, 1))[0] == duckdb::Value::INTEGER(7),
                    "native pruned serializer preserves NULL struct versus retained field value seven");
            } else {
                auto a = make<AttributeReference>("a", duckdb::LogicalType::DOUBLE, true);
                auto b = make<AttributeReference>("b", duckdb::LogicalType::DOUBLE, true);
                auto left = make<LocalRelation>(LogicalPlan::Attributes{a}), right = make<LocalRelation>(LogicalPlan::Attributes{b});
                lemo::CatalystExpressionCompiler compiler(*connection, AttributeSeq({a}));
                auto condition = compiler.bind_equality(make<EqualTo>(a, b));
                auto input = make<Join>(left, right, make<Inner>(), std::optional<Expression::Ptr>{condition}, JoinHint{});
                auto result = cast<const Join>(rule->apply(input));
                auto equality = result && result->condition() ? cast<const EqualTo>(*result->condition()) : PlanningBorrow<const EqualTo>{};
                auto known = equality ? cast<const KnownFloatingPointNormalized>(equality->left()) : PlanningBorrow<const KnownFloatingPointNormalized>{};
                auto normalized = known ? cast<const NormalizeNaNAndZero>(known->child()) : PlanningBorrow<const NormalizeNaNAndZero>{};
                check(normalized && normalized->child() == a && normalized->binding_matches_input() && equality->binding_matches_input() &&
                    cast<const KnownFloatingPointNormalized>(equality->right()) && result->same_output(*input),
                    "actual normalization rule retains native normalizer/equality bindings and Join output contract after GC");
                auto native = compiler.compile(known);
                duckdb::DataChunk data; data.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::DOUBLE});
                data.SetChildCardinality(4); data.data[0].SetValue(0, duckdb::Value(duckdb::LogicalType::DOUBLE));
                data.data[0].SetValue(1, duckdb::Value::DOUBLE(-0.0));
                data.data[0].SetValue(2, duckdb::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()));
                data.data[0].SetValue(3, duckdb::Value::DOUBLE(1.5));
                duckdb::DataChunk output; output.Initialize(duckdb::Allocator::DefaultAllocator(), {duckdb::LogicalType::DOUBLE});
                connection->context->RunFunctionInTransaction([&] {
                    duckdb::ExpressionExecutor executor(*connection->context, *native); executor.Execute(data, output);
                });
                check(output.size() == 4 && output.GetValue(0, 0).IsNull() && output.GetValue(0, 1).GetValue<double>() == 0 &&
                    !std::signbit(output.GetValue(0, 1).GetValue<double>()) && std::isnan(output.GetValue(0, 2).GetValue<double>()) &&
                    output.GetValue(0, 3) == duckdb::Value::DOUBLE(1.5),
                    "retained native normalizer preserves NULL/finite/NaN and canonical positive zero results");
                check(rule->apply(result)->fast_equals(*result), "normalization remains idempotent");
                bool rejected = false;
                try {
                    cast<const NormalizeFloatingNumbers>(rule)->normalize(make<AttributeReference>("struct",
                        duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::DOUBLE}}), true));
                } catch (const UnsupportedNormalizeFloatingNumbersPath &) { rejected = true; }
                check(rejected, "generic struct still requires its existing explicit decomposition qualification");
            }
        });
        root.reset(); heap.collect();
        check(retained_connection.expired(), "last serializer/normalizer root releases its native capability connection");
    }
}

// The query adapter validator brackets successful execution. Exceptions stop
// at their original phase; it is not a finally/cleanup callback.
void settings_validation_boundaries(lemo::execution::PlanningHeapHost &heap) {
    using Conf = lemo::sql::internal::SQLConf;
    duckdb::DuckDB database(nullptr);
    std::weak_ptr<duckdb::Connection> connection_weak;
    auto logs = heap.export_root([](PlanningOwnerAccess &) { return make<Log>(); });
    auto mode = heap.export_root([](PlanningOwnerAccess &) { return make<Counter>(); });
    auto optimizer = heap.export_root([&](PlanningOwnerAccess &access) {
        Conf::ExistingScope scope(Conf::create_native_safe());
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        connection_weak = connection.get();
        using Captures = std::tuple<PlanningBorrow<const Log>, PlanningBorrow<const Counter>,
            QualifiedNative<lemo::NativePlanningConnection>>;
        const Captures captures{access.borrow(logs), access.borrow(mode), qualify_native(connection)};
        OptimizerSettings settings;
        settings.rule_executor.full_validation = false;
        settings.rule_executor.lightweight_validation = false;
        settings.validate_read_plan = decltype(settings.validate_read_plan)::make(access, captures,
            [](PlanningOwnerAccess &, const Captures &stored, const Plan &, OptimizerReadPhase phase) {
                (void)std::get<2>(stored).get().get();
                const auto text = phase == OptimizerReadPhase::Before ? "before" : "after";
                std::get<0>(stored)->entries().emplace_back(PlanChangeLogLevel::Info, text);
                const auto failure = std::get<1>(stored)->value();
                if ((failure == 1 && phase == OptimizerReadPhase::Before) ||
                    (failure == 3 && phase == OptimizerReadPhase::After)) throw std::runtime_error(text);
            });
        settings.log_sink = decltype(settings.log_sink)::make(access, captures,
            [](PlanningOwnerAccess &, const Captures &stored, PlanChangeLogLevel, const std::string &) {
                std::get<0>(stored)->entries().emplace_back(PlanChangeLogLevel::Info, "log");
                if (std::get<1>(stored)->value() == 4) throw std::runtime_error("log");
            });
        auto action = Action::make(access, captures,
            [](PlanningOwnerAccess &, const Captures &stored, const Plan &plan) -> Plan {
                std::get<0>(stored)->entries().emplace_back(PlanChangeLogLevel::Info, "rule");
                if (std::get<1>(stored)->value() == 2) throw std::runtime_error("rule");
                return plan;
            });
        auto rule = make<TraceRule>("fixture.validation_boundary", make<Counter>(), action);
        return custom({{"validation boundary", Optimizer::fixed_point(1), {rule}}}, settings);
    });
    heap.collect();
    check(!connection_weak.expired(), "optimizer keeps validator and rule captures alive across collection");
    heap.invoke([&](PlanningOwnerAccess &access) {
        Conf::ExistingScope scope(Conf::create_native_safe());
        auto owner = access.borrow(optimizer);
        check(owner->has_read_profile() && !custom({})->has_read_profile(),
            "read profile remains the presence of the original validator capability");
        const std::vector<std::vector<std::string>> expected{
            {"before", "rule", "after"}, {"before"}, {"before", "rule"}, {"before", "rule", "after"},
            {"before", "log"}, {"before", "log", "log", "after"}};
        for (int failure : {0, 1, 2, 3, 4, 5, 0}) {
            access.borrow(mode)->value() = failure;
            auto log = access.borrow(logs);
            log->entries().clear();
            const std::string exclusion_key = "spark.sql.optimizer.excludedRules";
            if (failure >= 4) Conf::get()->set_conf_string(exclusion_key, "fixture.validation_boundary");
            else Conf::get()->unset_conf(exclusion_key);
            auto input = row();
            bool rejected = false;
            try { check(owner->execute(input) == input, "successful validation preserves original plan identity"); }
            catch (const std::runtime_error &error) {
                rejected = true;
                const std::string messages[] = {"", "before", "rule", "after", "log", ""};
                check(error.what() == messages[failure], "failure propagates from its original phase");
            }
            check(rejected == (failure >= 1 && failure <= 4), "only requested boundary failure rejects execution");
            std::vector<std::string> actual;
            for (const auto &entry : log->entries()) actual.push_back(entry.second);
            check(actual == expected.at(failure), "validator/rule order and failure short circuit remain unchanged");
        }
    });
    optimizer.reset(); heap.collect();
    check(connection_weak.expired(), "last optimizer root releases callback connection despite observer roots");
    logs.reset(); mode.reset(); heap.collect();
}

void retained_callback(lemo::execution::PlanningHeapHost &heap){
    auto root=heap.export_root([](PlanningOwnerAccess &access){
        auto target=project(literal(7));using Captures=std::tuple<PlanningBorrow<const Project>>;
        auto action=Action::make(access,Captures(target),[](PlanningOwnerAccess &,const Captures &captures,const Plan &) -> Plan{return std::get<0>(captures);});
        auto rule=make<TraceRule>("fixture.retained_callback",make<Counter>(),action);
        return custom({{"retained callback",Optimizer::once,{rule}}});
    });
    heap.collect();
    heap.invoke([&](PlanningOwnerAccess &access){
        auto optimizer=access.borrow(root);auto result=cast<const Project>(optimizer->execute(row()));
        check(bool(result),"Root retains stored batches and closed action graph captures across frames");
        auto value=cast<const Literal>(cast<const Alias>(result->project_list()[0])->child());
        check(value && value->value()==duckdb::Value::INTEGER(7),"retained action yields the independently specified literal result");
        auto rule=cast<const TraceRule>(optimizer->batches().at(0).rules.at(0));
        check(rule && rule->calls()==1,"retained rule increments its actual managed counter exactly once");
    });
}

}

static int run_contract(size_t scenario) {
    try {
        lemo::test::initialize_planner_conf();
        using Conf = lemo::sql::internal::SQLConf;
        lemo::execution::PlanningHeapHost heap;
        if (scenario == 37) {
            settings_validation_boundaries(heap);
        } else if (scenario == 36) {
            final_batch_dependencies(heap);
        } else if (scenario == 35) {
            composite_batch_dependencies(heap);
        } else if (scenario == 34) {
            independent_batch_dependencies(heap);
        } else if (scenario == 33) {
            final_operator_dependencies(heap);
        } else if (scenario == 32) {
            subquery_operator_dependencies(heap);
        } else if (scenario == 31) {
            join_operator_dependencies(heap);
        } else if (scenario == 30) {
            structural_operator_dependencies(heap);
        } else if (scenario == 29) {
            simple_batch_configuration(heap);
        } else if (scenario == 28) {
            membership_case_aggregate_dependencies(heap);
        } else if (scenario == 27) {
            typed_string_operator_dependencies(heap);
        } else if (scenario == 26) {
            shared_batch_service_options(heap);
        } else if (scenario == 25) {
            null_operator_dependencies(heap);
        } else if (scenario == 24) {
            transpose_operator_options(heap);
        } else if (scenario == 23) {
            conditional_operator_ownership(heap);
        } else if (scenario == 22) {
            column_pruning_operator_options(heap);
        } else if (scenario == 21) {
            window_operator_backend(heap);
        } else if (scenario == 20) {
            window_operator_threshold(heap);
        } else if (scenario == 19) {
            predicate_operator_options(heap);
        } else if (scenario == 18) {
            prune_operator_ownership(heap);
        } else if (scenario == 17) {
            limit_consumer_ownership(heap);
        } else if (scenario == 16) {
            arithmetic_consumer_ownership(heap);
        } else if (scenario == 15) {
            project_consumer_ownership(heap);
        } else if (scenario == 14) {
            empty_relation_service_ownership(heap);
        } else if (scenario == 13) {
            local_relation_service_ownership(heap);
        } else if (scenario == 12) {
            retained_callback(heap);
        } else {
            heap.invoke([scenario](PlanningOwnerAccess &) {
                const std::vector<void (*)()> scenarios{
                    native_serialization_identity_contract,
                    object_rule_source_contracts,
                    ordered_filter_native_contracts,
                    optimize_rand_source_contracts,
                    inherited_configuration_scope,
                    native_batch_assembly,
                    explicit_native_assembly_exclusions,
                    assembly_exclusion_snapshot,
                    exclusion_and_flattening,
                    real_rule_and_validation,
                    iterations_and_once,
                    cte_stats
                };
                Conf::with_existing_conf(std::make_shared<Conf>(), scenarios.at(scenario));
            });
        }
        heap.close();
    } catch (const std::exception &e) { ADD_FAILURE() << e.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystOptimizerFramework, NativeSerializationIdentity) {
    const int status = run_contract(0);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, ObjectRuleSourceContracts) {
    const int status = run_contract(1);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, OrderedFilterNativeContracts) {
    const int status = run_contract(2);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, OptimizeRandSourceContracts) {
    const int status = run_contract(3);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, InheritedConfigurationScope) {
    const int status = run_contract(4);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, NativeBatchAssembly) {
    const int status = run_contract(5);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, ExplicitNativeAssemblyExclusions) {
    const int status = run_contract(6);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, AssemblyExclusionSnapshot) {
    const int status = run_contract(7);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, ExclusionAndFlattening) {
    const int status = run_contract(8);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, OptimizerBatchesValidationAndRunAccounting) {
    const int status = run_contract(9);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, IterationsAndOnce) {
    const int status = run_contract(10);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, CteStats) {
    const int status = run_contract(11);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, RetainedCallbackAcrossCollection) {
    const int status = run_contract(12);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, LocalRelationServiceOwnershipAcrossCollection) {
    const int status = run_contract(13);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, EmptyRelationServiceOwnershipAcrossCollection) {
    const int status = run_contract(14);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, ProjectConsumersOwnershipAcrossCollection) {
    const int status = run_contract(15);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, ArithmeticConsumersOwnershipAcrossCollection) {
    const int status = run_contract(16);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, LimitConsumersOwnershipAcrossCollection) {
    const int status = run_contract(17);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystOptimizerFramework, PruneFiltersOperatorServiceOwnership) {
    const int status = run_contract(18);
    if (!HasFailure()) EXPECT_EQ(status, 0);
}

TEST(CatalystOptimizerFramework, PredicateOperatorOptionsAcrossCollection) {
    const int status = run_contract(19);
    if (!HasFailure()) EXPECT_EQ(status, 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}

TEST(CatalystOptimizerFramework, OperatorWindowThresholdIsScalarAndSurvivesGC) {
    EXPECT_EQ(run_contract(20), 0);
}

TEST(CatalystOptimizerFramework, OperatorWindowBackendOwnsOnlyRequiredConnection) {
    EXPECT_EQ(run_contract(21), 0);
}

TEST(CatalystOptimizerFramework, OperatorColumnPruningSnapshotSurvivesGC) {
    EXPECT_EQ(run_contract(22), 0);
}

TEST(CatalystOptimizerFramework, OperatorConditionalEqualityOwnershipAndFailure) {
    EXPECT_EQ(run_contract(23), 0);
}

TEST(CatalystOptimizerFramework, OperatorWindowTransposeOptionsSurviveGC) {
    EXPECT_EQ(run_contract(24), 0);
}

TEST(CatalystOptimizerFramework, OperatorNullDependenciesAndConfigurationSurviveGC) {
    EXPECT_EQ(run_contract(25), 0);
}

TEST(CatalystOptimizerFramework, SharedBatchConsumersUseScopedOptions) {
    EXPECT_EQ(run_contract(26), 0);
}

TEST(CatalystOptimizerFramework, OperatorTypeAndStringBindingsSurviveGC) {
    EXPECT_EQ(run_contract(27), 0);
}

TEST(CatalystOptimizerFramework, OperatorMembershipCaseAndEmptyAggregateSurviveGC) {
    EXPECT_EQ(run_contract(28), 0);
}

TEST(CatalystOptimizerFramework, SimpleConfigurationConsumersSurviveGC) {
    EXPECT_EQ(run_contract(29), 0);
}

TEST(CatalystOptimizerFramework, OperatorStructuralDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(30), 0);
}

TEST(CatalystOptimizerFramework, OperatorJoinDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(31), 0);
}

TEST(CatalystOptimizerFramework, OperatorSubqueryDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(32), 0);
}

TEST(CatalystOptimizerFramework, FinalOperatorDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(33), 0);
}

TEST(CatalystOptimizerFramework, IndependentBatchDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(34), 0);
}

TEST(CatalystOptimizerFramework, CompositeBatchDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(35), 0);
}

TEST(CatalystOptimizerFramework, FinalBatchDependenciesSurviveGC) {
    EXPECT_EQ(run_contract(36), 0);
}

TEST(CatalystOptimizerFramework, SettingsValidationBoundariesAcrossCollection) {
    EXPECT_EQ(run_contract(37), 0);
}
