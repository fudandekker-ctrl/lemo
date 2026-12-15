#include "gtest_runner.hpp"
#include <cmath>
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr = c::Expression::Ptr;
using Children = c::Expression::Children;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) {
        if (std::string(e.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected refusal: " + text);
}
Expr lit(d::Value value) { return planning_node<c::Literal>(std::move(value)); }
Expr number(int i) { return lit(d::Value::INTEGER(i)); }
auto array(Children children, bool string_empty = false) { return planning_node<c::CreateArray>(std::move(children), string_empty); }
auto map(Children children, bool string_empty = false) { return planning_node<c::CreateMap>(std::move(children), string_empty); }
void map_parts() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    lemo::CatalystExpressionCompiler constants(connection,c::AttributeSeq({}));
    auto scalar=[&](const std::string &sql){auto result=connection.Query("SELECT "+sql);if(result->HasError())result->ThrowError();auto batch=result->Fetch();check(batch&&batch->size()==1,"map oracle scalar");return batch->GetValue(0,0);};
    for(const auto &sql:std::vector<std::string>{"map(['a','b'],['1','2'])","map([]::VARCHAR[],[]::VARCHAR[])","NULL::MAP(VARCHAR,VARCHAR)","map(['a','b'],[NULL,'2'])","map([2,1],[{x:42,y:'a'},{x:NULL,y:NULL}])","map()"}) {
        auto input=lit(scalar(sql));
        for(bool keys:{true,false}) {
            Expr expr=keys?Expr(planning_node<c::MapKeys>(input)):Expr(planning_node<c::MapValues>(input));
            auto name=keys?"map_keys":"map_values";
            check(expr->resolved()&&expr->foldable()&&expr->deterministic()&&expr->nullable()==input->nullable()&&expr->null_intolerant()&&expr->throwable(),"MapKeys/Values source unary facts with conservative native throwable");
            check(expr->pretty_name()==name&&expr->type_annotations()->contains_null()==true,"source prettyName and ArrayType default containsNull=true");
            check(d::Value::NotDistinctFrom(constants.evaluate_constant(expr),scalar(std::string(name)+"("+sql+")")),"native map parts differ from fixed backend oracle");
            auto clone=expr->clone();check(clone->fast_equals(*expr)&&clone->hash_code()==expr->hash_code(),"map extraction clone identity");
            auto other=keys?Expr(planning_node<c::MapValues>(input)):Expr(planning_node<c::MapKeys>(input));
            check(!expr->fast_equals(*other),"MapKeys and MapValues remain distinct node types");
        }
    }
    auto invalid=planning_node<c::MapKeys>(number(1));
    check(invalid->check_input_data_types().is_failure()&&!invalid->resolved(),"map family checks reject nonmap without implicit coercion");
    rejects([&]{constants.compile(invalid);},"resolved");
    auto duplicate=map({number(1),number(2),number(1),number(3)});
    rejects([&]{constants.evaluate_constant(planning_node<c::MapKeys>(duplicate));},"unique");
    rejects([&]{constants.evaluate_constant(planning_node<c::MapValues>(duplicate));},"unique");
    auto null_key=map({lit(d::Value(d::LogicalType::INTEGER)),number(1)});
    rejects([&]{constants.evaluate_constant(planning_node<c::MapKeys>(null_key));},"NULL");
    rejects([&]{constants.evaluate_constant(planning_node<c::MapValues>(null_key));},"NULL");
    const auto key_type=d::LogicalType::STRUCT({{"key_field",d::LogicalType::INTEGER}});
    const auto value_type=d::LogicalType::STRUCT({{"value_field",d::LogicalType::VARCHAR}});
    const auto type=d::LogicalType::MAP(key_type,value_type);
    auto key_annotations=c::TypeAnnotations::struct_type(key_type,{{"key_field",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("side",std::string("key")).build(),{}}});
    auto value_annotations=c::TypeAnnotations::struct_type(value_type,{{"value_field",d::LogicalType::VARCHAR,false,c::MetadataBuilder().put("side",std::string("value")).build(),{}}});
    auto a=planning_node<c::AttributeReference>("m",type,false,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},c::TypeAnnotations::map(type,false,key_annotations,value_annotations));
    auto keys=planning_node<c::MapKeys>(a);auto values=planning_node<c::MapValues>(a);
    check(!keys->nullable()&&!values->nullable()&&*keys->type_annotations()->contains_null()&&*values->type_annotations()->contains_null(),"source result element nullability remains conservative despite strict map proofs");
    check(c::same_type_annotations(keys->type_annotations()->children()[0],key_annotations)&&c::same_type_annotations(values->type_annotations()->children()[0],value_annotations),"nested key/value field nullability and metadata remain attached");
    auto changed=planning_node<c::AttributeReference>("other",d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::BIGINT));
    auto remapped=keys->with_new_children({changed});check(remapped->references().contains(*changed)&&remapped->data_type()==d::LogicalType::LIST(d::LogicalType::INTEGER),"child replacement recomputes native result type and references");
    const auto batch_type=d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER);
    auto column=planning_node<c::AttributeReference>("maps",batch_type);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({column}));
    const std::vector<std::string> inputs{"map(['z','a'],[7,NULL])","NULL::MAP(VARCHAR,INTEGER)","map([]::VARCHAR[],[]::INTEGER[])","map(['x'],[9])"};
    std::vector<d::Value> input_values;for(const auto &sql:inputs)input_values.push_back(scalar(sql));
    auto execute=[&](bool keys,bool dictionary) {
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{batch_type});input.SetChildCardinality(inputs.size());
        for(size_t i=0;i<input_values.size();++i)input.data[0].SetValue(i,input_values[i]);
        const std::vector<d::idx_t> selected=dictionary?std::vector<d::idx_t>{3,1,0,0}:std::vector<d::idx_t>{0,1,2,3};
        if(dictionary){d::SelectionVector selection(selected.size());for(size_t i=0;i<selected.size();++i)selection.set_index(i,selected[i]);input.data[0].Slice(selection,selected.size());}
        Expr expr=keys?Expr(planning_node<c::MapKeys>(column)):Expr(planning_node<c::MapValues>(column));
        check(!expr->foldable()&&expr->references()==c::AttributeSet(column),"input-map expression has ordinary attribute dependencies");
        std::vector<d::Value> expected;for(auto row:selected)expected.push_back(scalar(std::string(keys?"map_keys(":"map_values(")+inputs[row]+")"));
        auto native=compiler.compile(expr);
        connection.context->RunFunctionInTransaction([&]{
            d::ExpressionExecutor executor(*connection.context,*native);d::Vector output(expr->data_type());
            executor.ExecuteExpression(input,output);
            // Native map functions borrow argument-vector storage. Consume
            // nested results while the executor and its argument state live.
            for(size_t i=0;i<selected.size();++i)if(!d::Value::NotDistinctFrom(output.GetValue(i),expected[i]))throw std::runtime_error(std::string(keys?"keys":"values")+" dictionary="+std::to_string(dictionary)+" row="+std::to_string(i)+" actual="+output.GetValue(i).ToString()+" expected="+expected[i].ToString());
        });
    };
    for(bool keys_flag:{true,false})for(bool dictionary:{true,false})execute(keys_flag,dictionary);
}
void run() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler constants(connection, c::AttributeSeq({}));
    auto compare = [&](const Expr &expression, const std::string &sql) {
        auto expected = connection.Query("SELECT " + sql);
        if (expected->HasError()) throw std::runtime_error(expected->GetError());
        d::Value value;
        try { value = constants.evaluate_constant(expression); }
        catch (const std::exception &e) { throw std::runtime_error(sql + ": " + e.what()); }
        auto batch = expected->Fetch();
        check(batch && batch->size() == 1 && d::Value::NotDistinctFrom(value, batch->GetValue(0, 0)),
            "permanent collection expression differs from native SQL oracle");
    };
    for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::TINYINT, d::LogicalType::INTEGER, d::LogicalType::BIGINT, d::LogicalType::VARCHAR}) {
        Children elements;
        std::string sql = "list_value(";
        for (int i : {5, 10, 15, 20, 25}) {
            auto value = d::Value::INTEGER(i).DefaultCastAs(type);
            if (!elements.empty()) sql += ',';
            sql += value.ToSQLString();
            elements.push_back(lit(value));
        }
        auto constructed = array(elements);
        check(constructed->foldable() && !constructed->nullable() && constructed->resolved() &&
            constructed->data_type() == d::LogicalType::LIST(type) &&
            !*constructed->type_annotations()->contains_null(), "source array type, foldability and NULL facts");
        compare(constructed, sql + ')');
        elements.push_back(lit(d::Value(type)));
        auto with_null = array(elements);
        check(*with_null->type_annotations()->contains_null(), "array nullable element is retained");
        compare(with_null, sql + ", NULL::" + type.ToString() + ')');
        compare(planning_node<c::Size>(with_null), "6::INTEGER");
    }
    compare(array({}), "list_value()");
    compare(array({}, true), "[]::VARCHAR[]");
    compare(planning_node<c::Size>(array({})), "0::INTEGER");
    compare(planning_node<c::Size>(map({})), "0::INTEGER");
    compare(map({}), "map()");
    compare(map({map({number(1), number(2)}), number(3)}), "map([map([1],[2])], [3])");
    compare(map({}, true), "map([]::VARCHAR[], []::VARCHAR[])");
    compare(map({number(1), lit(d::Value("a")), number(2), lit(d::Value(d::LogicalType::VARCHAR))}),
        "map([1,2], ['a',NULL])");
    auto ordinary_map = map({number(1), number(2), number(3), number(4)});
    check(!ordinary_map->nullable() && ordinary_map->foldable() && ordinary_map->stateful() && ordinary_map->throwable() &&
        ordinary_map->keys().size() == 2 && ordinary_map->values().size() == 2,
        "source map shape/stateful planning contract with native fallible computation");
    check(!*ordinary_map->type_annotations()->contains_null() &&
        dynamic_cast<const c::NoThrow *>(ordinary_map.operator->()) == nullptr, "native map cannot claim constructor is NoThrow");
    compare(planning_node<c::Size>(ordinary_map), "2::INTEGER");
    auto duplicate = map({number(1), number(2), number(1), number(3)});
    rejects([&] { constants.evaluate_constant(duplicate); }, "unique");
    auto null_key = map({lit(d::Value(d::LogicalType::INTEGER)), number(1)});
    rejects([&] { constants.evaluate_constant(null_key); }, "NULL");
    rejects([&] { constants.evaluate_constant(planning_node<c::Size>(null_key)); }, "NULL");
    auto mixed_array = array({number(1), lit(d::Value("x"))});
    check(mixed_array->check_input_data_types().message == "DATA_DIFF_TYPES" && !mixed_array->resolved(), "source array heterogeneous types await explicit coercion");
    rejects([&] { constants.compile(mixed_array); }, "resolved expression");
    check(map({number(1), number(2), lit(d::Value("x")), number(3)})->check_input_data_types().message ==
        "CREATE_MAP_KEY_DIFF_TYPES", "source map key-type diagnostic");
    check(map({number(1), number(2), number(3), lit(d::Value("x"))})->check_input_data_types().message ==
        "CREATE_MAP_VALUE_DIFF_TYPES", "source map value-type diagnostic");
    try {
        map({number(1)})->check_input_data_types();
        throw std::runtime_error("odd arity not rejected");
    } catch (const c::AnalysisException &e) {
        check(e.condition == "WRONG_NUM_ARGS.WITHOUT_SUGGESTION" && e.sql_state == "42605" &&
            e.parameters.at("actualNum") == "1", "source structured odd map arity error");
    }
    const auto list_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto map_type = d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER);
    const auto fixed_type = d::LogicalType::ARRAY(d::LogicalType::INTEGER, 2);
    for (const auto &type : {list_type, map_type, fixed_type}) {
        Expr input = lit(d::Value(type));
        auto modern = planning_node<c::Size>(input);
        check(modern->nullable() && modern->foldable() && modern->resolved(), "Size source NULL/foldability/type contract");
        compare(modern, "NULL::INTEGER");
    }
    compare(planning_node<c::Size>(lit(d::Value::ARRAY(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value::INTEGER(2)}))), "2::INTEGER");
    auto bad_size = planning_node<c::Size>(number(1));
    check(bad_size->check_input_data_types().is_failure(), "Size only accepts collection input types");
    rejects([&] { constants.compile(bad_size); }, "resolved expression");
    rejects([&] { c::NativeInputType::one_of({}); }, "empty native input");
    const auto nested_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto strict = c::TypeAnnotations::collection(nested_type, false);
    const auto loose = c::TypeAnnotations::collection(nested_type, true);
    auto nested = array({planning_node<c::AttributeReference>("x", nested_type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, strict),
        planning_node<c::AttributeReference>("y", nested_type, false, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, loose)});
    check(!*nested->type_annotations()->contains_null() && *nested->type_annotations()->children()[0]->contains_null(),
        "source common nested NULL flags merge independently from native element type");
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::INTEGER);
    auto built = array({a, number(4)});
    auto built_map = map({number(1), a, number(2), number(4)});
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a}));
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER});
    input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(10));
    input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER));
    input.data[0].SetValue(2, d::Value::INTEGER(30));
    for (const Expr &description : std::vector<Expr>{built, built_map}) {
        check(!description->foldable(), "attribute-dependent collection is not foldable");
        auto native = compiler.compile(description);
        d::Vector output(description->data_type());
        std::vector<d::Value> expected_values;
        for(d::idx_t i=0;i<input.size();++i) {
            const auto source=input.GetValue(0,i).ToSQLString();
            auto expected=connection.Query(description==built ? "SELECT list_value("+source+",4)" :
                "SELECT map([1,2],["+source+",4])");
            expected->Complete();if(expected->HasError())expected->ThrowError();
            expected_values.push_back(expected->Collection().GetValue(0,0));
        }
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            executor.ExecuteExpression(input, output);
            for(d::idx_t i=0;i<input.size();++i)
                check(d::Value::NotDistinctFrom(output.GetValue(i),expected_values[i]),
                      "complete native container differs from independent SQL values");
        });
        check(!output.GetValue(1).IsNull(), "native container stays non-NULL when value is NULL");
        Expr lookup;
        if (description == built) lookup = planning_node<c::GetArrayItem>(description, number(0), true);
        else lookup = planning_node<c::GetMapValue>(description, number(1));
        auto lookup_native = compiler.compile(lookup);
        d::Vector extracted(d::LogicalType::INTEGER);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *lookup_native);
            executor.ExecuteExpression(input, extracted);
        });
        for (d::idx_t i = 0; i < 3; ++i) check(d::Value::NotDistinctFrom(extracted.GetValue(i), input.GetValue(0, i)),
            "native construction and extraction preserve row values, positions and NULL");
        auto size_native = compiler.compile(planning_node<c::Size>(description));
        d::Vector lengths(d::LogicalType::INTEGER);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *size_native);
            executor.ExecuteExpression(input, lengths);
        });
        for (d::idx_t i = 0; i < 3; ++i) check(lengths.GetValue(i) == d::Value::INTEGER(2), "native collection length across flat/NULL/constant children");
    }
    compare(planning_node<c::GetMapValue>(ordinary_map, number(3)), "4");
    auto copied = planning_cast<const c::CreateArray>(array({}, true)->clone());
    check(copied->use_string_type_when_empty() && copied->data_type() == d::LogicalType::LIST(d::LogicalType::VARCHAR), "array clone preserves captured empty-type configuration");
    auto fresh_map = ordinary_map->fresh_copy_if_contains_stateful_expression();
    check(fresh_map != ordinary_map && fresh_map->fast_equals(*ordinary_map), "source map stateful freshness clones the planning description");
}
void current_collection_policies() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto scalar=[&](const std::string &sql) {
        auto result=connection.Query("SELECT "+sql); if(result->HasError())result->ThrowError();
        auto batch=result->Fetch(); check(batch&&batch->size()==1,"collection policy oracle"); return batch->GetValue(0,0);
    };
    // Exercise normal native execution: runtime error/lambda nodes need not
    // satisfy the separate constant-folding admission contract.
    auto execute = [&](const Expr &expression) {
        auto native = compiler.compile(expression);
        d::Value value;
        connection.context->RunFunctionInTransaction([&] {
            d::DataChunk input;
            input.Initialize(d::Allocator::DefaultAllocator(), {});
            input.SetCardinality(1);
            d::ExpressionExecutor executor(*connection.context, *native);
            d::Vector output(expression->data_type());
            executor.ExecuteExpression(input, output);
            value = output.GetValue(0);
        });
        return value;
    };
    auto compare=[&](const Expr &expression,const std::string &sql) {
        check(d::Value::NotDistinctFrom(execute(expression),scalar(sql)),"current collection value differs from independent oracle");
        check(expression->clone()->fast_equals(*expression) && expression->clone()->hash_code()==expression->hash_code(),"collection clone/hash keeps current semantics");
    };
    auto input=array({number(1),number(2),number(4)});
    compare(planning_node<c::ArrayInsert>(input,number(-1),number(9)),"[1,2,4,9]");
    compare(planning_node<c::ArrayInsert>(input,number(-2),number(9)),"[1,2,9,4]");
    compare(planning_node<c::ArrayInsert>(input,number(-5),number(9)),"[9,NULL,1,2,4]");
    compare(planning_node<c::ArrayAppend>(input,number(9)),"[1,2,4,9]");
    compare(planning_node<c::ArrayPrepend>(input,number(9)),"[9,1,2,4]");
    compare(planning_node<c::ArrayInsert>(input,number(-1),lit(d::Value(d::LogicalType::INTEGER))),"[1,2,4,NULL]");
    rejects([&]{execute(planning_node<c::ArrayInsert>(input,number(0),number(9)));},"INVALID_INDEX_OF_ZERO");
    const auto pair=[](double key,int value) { return d::Value::STRUCT({{"key",d::Value::DOUBLE(key)},{"value",d::Value::INTEGER(value)}}); };
    auto first=pair(-0.0,1), last=pair(0.0,2);
    auto entries=lit(d::Value::LIST(first.type(),{first,last}));
    auto map_last=planning_node<c::MapFromEntries>(entries,true);
    check(map_last->data_type()==d::LogicalType::MAP(d::LogicalType::DOUBLE,d::LogicalType::INTEGER),"map output uses the ordinary Native MAP type");
    compare(map_last,"map([0.0::DOUBLE],[2])");
    const auto normalized=execute(map_last);
    const auto &normalized_key=d::StructValue::GetChildren(d::MapValue::GetChildren(normalized).at(0)).at(0);
    check(!std::signbit(normalized_key.GetValue<double>()),"signed zero map key is normalized to positive zero");
    rejects([&]{execute(planning_node<c::MapFromEntries>(entries,false));},"DUPLICATED_MAP_KEY");
    compare(planning_node<c::MapFromEntries>(lit(d::Value::LIST(first.type(),{})),false),"map([]::DOUBLE[],[]::INTEGER[])");
    compare(planning_node<c::MapFromEntries>(lit(d::Value(d::LogicalType::LIST(first.type()))),false),"NULL::MAP(DOUBLE,INTEGER)");
    compare(planning_node<c::MapFromEntries>(lit(d::Value::LIST(first.type(),{d::Value(first.type())})),false),"NULL::MAP(DOUBLE,INTEGER)");
    auto null_key=d::Value::STRUCT({{"key",d::Value(d::LogicalType::DOUBLE)},{"value",d::Value::INTEGER(1)}});
    rejects([&]{execute(planning_node<c::MapFromEntries>(lit(d::Value::LIST(first.type(),{null_key})),false));},"NULL_MAP_KEY");
    compare(planning_node<c::MapFromEntries>(lit(d::Value::LIST(first.type(),{null_key,d::Value(first.type())})),false),"NULL::MAP(DOUBLE,INTEGER)");
}

}

TEST(CatalystCollectionCreators, Run) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        run();
    });
    host.close();
}

TEST(CatalystCollectionCreators, MapParts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        map_parts();
    });
    host.close();
}

TEST(CatalystCollectionCreators, CurrentCollectionPolicies) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { current_collection_policies(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
