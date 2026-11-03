#pragma once
#include <duckdb/planner/operator/logical_limit.hpp>
// Exercise the Task region adapter, including nested owners and native demand.
inline void verify_shared_region_execution(const std::filesystem::path &directory) {
    namespace d = duckdb;
    namespace codec = cspark::test::state_codec_contracts;
    d::DuckDB database(nullptr); d::Connection compiler(database);
    const Schema schema{{1,"k",{},false},{2,"v",{TypeKind::Double},true}};
    const auto file = directory/"shared-region.parquet";
    codec::execute(compiler,"COPY (SELECT i::BIGINT k, i::DOUBLE v FROM range(4097) t(i)) TO " +
        sql_string(file.string()) + " (FORMAT PARQUET)");
    for (uint32_t port : {1u,2u}) register_native_fragment_source(compiler,
        {port,"shared-region",{"k","v"},{d::LogicalType::BIGINT,d::LogicalType::DOUBLE}});
    const auto fragment = [&](const std::string &sql, std::vector<NativeTaskSource> inputs) {
        const bool zero = sql.size()>=8 && sql.substr(sql.size()-8)==" LIMIT 0";
        auto plan = plan_native_query(compiler,codec::parse(compiler,zero ? sql.substr(0,sql.size()-8) : sql));
        if (zero) {
            // Retain the dormant producer in the frozen template. Optimizing
            // LIMIT 0 before region assembly would prune the entire input.
            auto limit = d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(0),d::BoundLimitNode());
            limit->children.push_back(std::move(plan.root)); plan.root=std::move(limit);
            plan.root->ResolveOperatorTypes();
        }
        return native_task_fragment(serialize_native_fragment(compiler,plan),std::move(inputs),schema);
    };
    const auto producer = fragment("SELECT k,random() v FROM cspark_fragment_input_1()",{{1,"shared-region",schema}});
    const auto identity = fragment("SELECT k,v FROM cspark_fragment_input_1()",{{1,"shared-region",schema}});
    const auto combine = [&](const std::string &suffix) {
        return fragment("SELECT * FROM (SELECT k,v FROM cspark_fragment_input_1() UNION ALL "
            "SELECT k,v FROM cspark_fragment_input_2()) u" + suffix,
            {{1,"shared-region",schema},{2,"shared-region",schema}});
    };
    const auto make = [&](const NativeTaskFragment &input, const std::string &suffix) {
        return make_native_region({{{1,input,{{1,0,1,{}}},true},
            {2,identity,{{1,1,0,{}}},true},{3,combine(suffix),{{1,2,0,{}},{2,2,0,{}}}}}},
            {{1,"shared-region",schema}});
    };
    const auto run = [&](const NativeTaskFragment &region) {
        d::Connection task(database);
        auto root = restore_native_task(task,region,{{1,{file.string()},false,{}}});
        size_t owners = 0;
        const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
            owners += op.type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE;
            for (auto &child : op.children) self(self,*child);
        };
        visit(visit,*root); check(owners==2,"shared region lost nested native CTE owners");
        auto result = task.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        return codec::collect(*result);
    };
    const auto region = make(producer,"");
    {
        d::Connection metadata(database);
        auto restored = restore_native_task_plan(metadata,region);
        check(restored.root && restored.types.size()==schema.size(),
            "shared metadata restoration lost its source registration");
    }
    const auto values = run(region);
    std::map<std::string,std::vector<std::string>> by_key;
    for (const auto &row : values) by_key[row[0]].push_back(row[1]);
    check(by_key.size()==4097 && values.size()==8194,"shared region changed bag multiplicity");
    for (const auto &entry : by_key) check(entry.second.size()==2 && entry.second[0]==entry.second[1],
        "shared producer evaluated random() twice");
    const auto throwing = fragment("SELECT k,CAST(CAST(v AS VARCHAR)||'bad' AS DOUBLE) v FROM cspark_fragment_input_1()",
        {{1,"shared-region",schema}});
    check(run(make(throwing," LIMIT 0")).empty(),"unconsumed shared producer was evaluated");
    codec::fails([&]{(void)run(make(throwing,""));},"Conversion");
    auto forged = decode_native_region(region); forged.nodes[1].shared=false;
    codec::fails([&]{(void)make_native_region(forged,region.sources);},"without native sharing");
    forged=decode_native_region(region); forged.nodes.back().shared=true;
    codec::fails([&]{(void)make_native_region(forged,region.sources);},"root cannot");
    std::filesystem::remove(file);
    std::cout << "PASS shared region single evaluation, nested owners and demand errors" << std::endl;
}
