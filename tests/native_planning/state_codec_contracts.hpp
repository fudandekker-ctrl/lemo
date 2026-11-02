#pragma once
// Codec contracts retained on the current PP pipeline test entry point.
#include "cspark/native_planning/state.hpp"
#include "cspark/native_planning/distribution.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <functional>

namespace cspark::test::state_codec_contracts {
namespace d=duckdb;
using Rows=std::vector<std::vector<std::string>>;
inline void require(bool ok, const std::string &message) { if (!ok) throw std::runtime_error(message); }
inline void execute(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    require(!result->HasError(), result->HasError() ? result->GetError() : "query failed");
}
inline d::unique_ptr<d::SQLStatement> parse(d::Connection &connection, const std::string &sql) {
    d::Parser parser(*connection.context); parser.ParseQuery(sql);
    require(parser.statements.size() == 1, "fixture requires one statement");
    return std::move(parser.statements[0]);
}
inline d::unique_ptr<d::QueryNode> query(d::Connection &connection, const std::string &sql) {
    auto statement = parse(connection, sql);
    return std::move(statement->Cast<d::SelectStatement>().node);
}
inline Rows collect(d::QueryResult &result) {
    require(!result.HasError(), result.HasError() ? result.GetError() : "query failed");
    Rows rows;
    while (auto chunk = result.Fetch()) {
        if (!chunk->size()) break;
        for (d::idx_t row = 0; row < chunk->size(); ++row) {
            std::vector<std::string> values;
            for (d::idx_t column = 0; column < chunk->ColumnCount(); ++column) {
                auto value = chunk->GetValue(column, row);
                values.push_back(value.IsNull() ? "<NULL>" : value.ToString());
            }
            rows.push_back(std::move(values));
        }
    }
    require(!result.HasError(), result.HasError() ? result.GetError() : "fetch failed");
    return rows;
}
inline void fails(const std::function<void()> &action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) {
        require(std::string(error.what()).find(message) != std::string::npos,
            "unexpected error (wanted " + message + "): " + error.what());
        return;
    }
    throw std::runtime_error("expected failure: " + message);
}
inline NativeFragmentSource source_a() {
    return {1, "orders@snapshot-11", {"k", "v", "unused"},
        {d::LogicalType::BIGINT, d::LogicalType::BIGINT, d::LogicalType::VARCHAR}};
}
inline std::vector<NativeFragmentInput> bind_inputs(d::Connection &connection) {
    std::vector<NativeFragmentInput> inputs;
    inputs.push_back({source_a(), query(connection, "SELECT k,v,unused FROM a")});
    return inputs;
}
inline Rows run(d::Connection &connection, const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs) {
    auto root=cspark::restore_native_fragment(connection,fragment,inputs);
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    return collect(*result);
}
inline void setup(d::Connection &connection) {
    execute(connection,"CREATE TABLE a AS SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,'x'),(1,10,'x'),(2,NULL,'y'),(NULL,30,'z'),(3,40,'q')) t(k,v,unused)");
}
struct PackedState {
    std::string bytes;
    d::LogicalType type;
};
inline PackedState pack_state(d::Connection &connection,const std::string &call,const std::string &filter={}) {
    const auto tail=" FROM cspark_fragment_input_1()"+filter;
    auto exported=cspark::plan_native_query(connection,parse(connection,"SELECT "+call+" EXPORT_STATE"+tail));
    auto packed=cspark::plan_native_query(connection,parse(connection,
        "SELECT cspark_native_state_pack_v1("+call+" EXPORT_STATE)"+tail));
    const auto fragment=cspark::serialize_native_fragment(connection,packed);
    require(fragment.state_codec,"packed aggregate did not record state codec");
    bool any_input=false;
    for(const auto &entry:cspark::native_distribution_requirements(*packed.root,5))
        for(const auto &child:entry.children)any_input=any_input || child.kind==cspark::NativeDistributionKind::Any;
    require(any_input,"partial aggregate unexpectedly requires complete group input");
    auto root=cspark::restore_native_fragment(connection,fragment,bind_inputs(connection));
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    require(!result->HasError(),result->HasError()?result->GetError():"state producer failed");
    auto chunk=result->Fetch();require(chunk && chunk->size()==1,"state producer cardinality");
    const auto value=chunk->GetValue(0,0);require(!value.IsNull(),"state envelope was NULL");
    return {d::StringValue::Get(value),exported.types[0]};
}
inline NativeFragment decode_state(d::Connection &connection,const PackedState &state) {
    auto node=d::make_uniq<d::SelectNode>();node->from_table=d::make_uniq<d::EmptyTableRef>();
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    args.push_back(d::ConstantExpression::FromValue(d::Value::BLOB_RAW(state.bytes)));
    args.push_back(d::ConstantExpression::FromValue(d::Value::TYPE(state.type)));
    auto unpack=d::make_uniq<d::FunctionExpression>(d::Identifier(state.type.IsAggregateState()?cspark::native_state_unpack:cspark::native_value_unpack),std::move(args));
    if(state.type.IsAggregateState()) {
        d::vector<d::unique_ptr<d::ParsedExpression>> finalize;finalize.push_back(std::move(unpack));
        node->select_list.push_back(d::make_uniq<d::FunctionExpression>(d::Identifier("finalize"),std::move(finalize)));
    } else node->select_list.push_back(std::move(unpack));
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
    auto plan=cspark::plan_native_query(connection,std::move(statement));
    return cspark::serialize_native_fragment(connection,plan);
}
inline void aggregate_state_contracts() {
    std::vector<NativeFragment> values,invalid;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);setup(owner);
        cspark::register_native_fragment_source(owner,source_a());
        execute(owner,"PRAGMA disable_optimizer");
        const auto average=pack_state(owner,"avg(v)");
        const auto count=pack_state(owner,"count(v)");
        require(cspark::native_state_type_identity(average.type)!=cspark::native_state_type_identity(count.type),
            "different aggregate states share a PP identity");
        require(cspark::native_state_type_identity(average.type)==cspark::native_state_type_identity(pack_state(owner,"avg(v)").type),
            "same aggregate state changed its PP identity");
        values.push_back(decode_state(owner,average));values.push_back(decode_state(owner,count));
        values.push_back(decode_state(owner,pack_state(owner,"avg(v)"," WHERE false")));
        values.push_back(decode_state(owner,pack_state(owner,"count(v)"," WHERE false")));
        auto wrong=average;wrong.type=count.type;invalid.push_back(decode_state(owner,wrong));
        wrong=average;wrong.bytes[0]='X';invalid.push_back(decode_state(owner,wrong));
        wrong=average;wrong.bytes.resize(wrong.bytes.size()/2);invalid.push_back(decode_state(owner,wrong));
        wrong=average;wrong.bytes+="trailing";invalid.push_back(decode_state(owner,wrong));
    } // All producer connections, chunks, bind data and instances are gone.
    d::DuckDB database(nullptr);d::Connection receiver(database);
    const std::vector<Rows> expected{{{"22.5"}},{{"4"}},{{"<NULL>"}},{{"0"}}};
    for(size_t i=0;i<values.size();++i)require(run(receiver,values[i],{})==expected[i],"cross-instance aggregate state changed value/empty semantics");
    fails([&]{run(receiver,invalid[0],{});},"function/type mismatch");
    fails([&]{run(receiver,invalid[1],{});},"envelope version/build/size mismatch");
    fails([&]{run(receiver,invalid[2],{});},"");
    fails([&]{run(receiver,invalid[3],{});},"trailing native aggregate state bytes");
    auto downgraded=values[0];downgraded.state_codec=false;
    fails([&]{run(receiver,downgraded,{});},"state format mismatch");
    require(run(receiver,values[0],{})==expected[0],"state rejection poisoned receiver");
}
inline void wide_integer_contracts() {
    std::vector<NativeFragment> fragments;
    std::vector<std::string> expected;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);
        cspark::register_native_state_functions(owner);
        execute(owner,"PRAGMA disable_optimizer");
        for(bool unsigned_value:{false,true}) {
            const d::LogicalType type=unsigned_value?d::LogicalType::UHUGEINT:d::LogicalType::HUGEINT;
            const std::vector<std::string> numbers=unsigned_value?
                std::vector<std::string>{"340282366920938463463374607431768211455","0","NULL"}:
                std::vector<std::string>{"170141183460469231731687303715884105727",
                    "-170141183460469231731687303715884105728","9007199254740993","NULL"};
            for(const auto &number:numbers) {
                const auto literal=number=="NULL"?"NULL":"'"+number+"'";
                const auto expression="cspark_native_value_pack_v1(CAST("+literal+" AS "+type.ToString()+"))";
                auto result=owner.Query("SELECT "+expression+","+expression);
                require(!result->HasError(),"wide integer pack failed");
                auto chunk=result->Fetch();
                require(chunk->GetValue(0,0)==chunk->GetValue(1,0),"equal wide values have different canonical Hash bytes");
                PackedState value{d::StringValue::Get(chunk->GetValue(0,0)),type};
                fragments.push_back(decode_state(owner,value));
                expected.push_back(number=="NULL"?"<NULL>":number);
            }
        }
    }
    d::DuckDB database(nullptr);d::Connection receiver(database);
    for(size_t i=0;i<expected.size();++i)
        require(run(receiver,fragments[i],{})==Rows{{expected[i]}},
            "wide integer lost precision, sign or NULL across native instances");
    auto bad=fragments[0];bad.state_codec=false;
    fails([&]{run(receiver,bad,{});},"state format mismatch");
}

inline void struct_value_contracts() {
    std::vector<NativeFragment> fragments;
    std::vector<Rows> expected;
    {
        d::DuckDB database(nullptr); d::Connection owner(database);
        cspark::register_native_state_functions(owner);
        const std::vector<std::string> expressions{
            "struct_pack(k := 9007199254740993::BIGINT, v := NULL::BIGINT)",
            "struct_pack(k := NULL::BIGINT, v := NULL::BIGINT)",
            "NULL::STRUCT(k BIGINT, v BIGINT)",
            "struct_pack(k := struct_pack(s := 'x', n := 12.30::DECIMAL(8,2)), v := true)"};
        std::vector<std::string> bytes;
        for (const auto &expression : expressions) {
            auto result = owner.Query("SELECT " + expression + ", cspark_native_value_pack_v1(" + expression +
                "), cspark_native_value_pack_v1(" + expression + ")");
            require(!result->HasError(), result->HasError() ? result->GetError() : "STRUCT pack failed");
            auto chunk = result->Fetch();
            require(chunk->GetValue(1,0) == chunk->GetValue(2,0), "equal STRUCT keys have different Hash bytes");
            expected.push_back({{chunk->GetValue(0,0).IsNull() ? "<NULL>" : chunk->GetValue(0,0).ToString()}});
            bytes.push_back(d::StringValue::Get(chunk->GetValue(1,0)));
            fragments.push_back(decode_state(owner, {bytes.back(), chunk->GetValue(0,0).type()}));
        }
        require(bytes[1] != bytes[2], "NULL STRUCT collapsed into a STRUCT of NULL fields");
        for (const auto &expression : {"struct_pack(x := 0.0::DOUBLE)", "struct_pack(x := [1,2])"}) {
            auto result = owner.Query(std::string("SELECT cspark_native_value_pack_v1(") + expression + ")");
            require(result->HasError(), "unproven STRUCT equality encoding was accepted");
        }
    }
    d::DuckDB database(nullptr); d::Connection receiver(database);
    for (size_t i = 0; i < fragments.size(); ++i)
        require(run(receiver, fragments[i], {}) == expected[i], "STRUCT value changed across native instances");
}

}
