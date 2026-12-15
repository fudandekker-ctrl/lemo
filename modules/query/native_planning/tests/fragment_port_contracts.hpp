#include "../../../../tests/native_fragment_binding_fixture.hpp"
#pragma once
#include <duckdb.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <stdexcept>
#include <set>

namespace lemo::test {
inline void verify_native_range_key_contracts() {
    namespace d=duckdb;
    d::DuckDB database(nullptr);
    const std::string rows="(VALUES (2::BIGINT),(NULL),(1),(1)) t(k)";
    const auto collect=[](d::QueryResult &result) {
        if(result.HasError())result.ThrowError();
        std::multiset<std::vector<std::string>> values;
        while(auto chunk=result.Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
            std::vector<std::string> fields;
            for(d::idx_t col=0;col<chunk->ColumnCount();++col) {
                const auto value=chunk->GetValue(col,row);
                fields.push_back(value.IsNull()?"<NULL>":value.ToString());
            }
            values.insert(std::move(fields));
        }
        return values;
    };
    for(bool occupied:{false,true})for(bool retain:{false,true})for(bool resample:{false,true}) {
        if(retain && resample)continue;
        d::Connection connection(database);
        const NativeFragmentSource prior{1,"__native_shuffle_input",{"k"},{d::LogicalType::BIGINT}};
        const NativeFragmentSource second{2,"another_input",{"other"},{d::LogicalType::VARCHAR}};
        if(occupied) {
            register_native_fragment_source(connection,prior);
            register_native_fragment_source(connection,second);
        }
        d::Parser parser(*connection.context);parser.ParseQuery("SELECT k FROM "+rows);
        auto input=std::make_shared<NativeLogicalPlan>(lemo::test::bind_fragment(connection,std::move(parser.statements[0])));
        NativeLogicalPlan planned;
        if(retain) {
            NativeRangeMapSpec map;map.input_partitions=1;map.buckets=1;map.keys={{0,false,true}};
            planned=native_range_map_plan(connection,std::move(input),map);
        } else {
            NativeRangeSampleSpec sample;sample.partitions=1;sample.keys={{0,false,true}};
            sample.resample=resample;sample.sample_size=resample?0:4;sample.fraction=resample?1:0;
            planned=native_range_sample_plan(connection,std::move(input),sample,0);
        }
        auto actual=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(planned.root)));
        auto expected=connection.Query("SELECT "+std::string(retain?"k,":"")+
            "create_sort_key(k,'ASC NULLS FIRST',''::VARCHAR,'ASC NULLS LAST') FROM "+rows);
        if(collect(*actual)!=collect(*expected))
            throw std::runtime_error("Range key binding changed DuckDB keys, NULLs or duplicate rows");
        if(occupied) {
            // Both original contracts remain immutable after nested binding.
            register_native_fragment_source(connection,prior);
            register_native_fragment_source(connection,second);
            auto forged=prior;forged.identity="forged_after_range";
            bool rejected=false;
            try { register_native_fragment_source(connection,forged); }
            catch(const std::invalid_argument &) { rejected=true; }
            if(!rejected)throw std::runtime_error("Range proxy weakened original source identity rejection");
        }
    }
}
inline void verify_fragment_port_contracts() {
    namespace d = duckdb;
    const auto check = [](bool valid, const char *message) {
        if (!valid) throw std::runtime_error(message);
    };
    d::DuckDB database(nullptr);
    // Distinct connections may reuse wire port 1 for different contracts.
    for (const auto &type : {d::LogicalType::BIGINT, d::LogicalType::VARCHAR}) {
        d::Connection original(database), encoding(database);
        NativeFragmentSource a{201, "old-a", {"k"}, {type}};
        NativeFragmentSource b{202, "old-b", {"k"}, {type}};
        register_native_fragment_source(original, a);
        register_native_fragment_source(original, b);
        d::Parser parser(*original.context);
        parser.ParseQuery("SELECT a.k AS x,b.k AS y FROM " + native_source_function(201) +
            "() a CROSS JOIN " + native_source_function(202) + "() b");
        auto plan = lemo::test::bind_fragment(original, std::move(parser.statements[0]));
        auto local_a = a; local_a.port = 1; local_a.identity = "local-a";
        auto local_b = b; local_b.port = 2; local_b.identity = "local-b";
        register_native_fragment_source(encoding, local_a);
        register_native_fragment_source(encoding, local_b);
        const auto copy = [&] {
            NativeLogicalPlan result; result.names = plan.names; result.types = plan.types;
            original.context->RunFunctionInTransaction([&] { result.root = plan.root->Copy(*original.context); result.root->ResolveOperatorTypes(); });
            return result;
        };
        const auto inputs = [&](bool eager = false) {
            std::vector<NativeFragmentInput> result;
            const auto query = [&](uint32_t port) {
                auto relation = d::make_shared_ptr<d::TableFunctionRelation>(encoding.context,
                    native_source_function(port), d::vector<d::Value>{}, nullptr, eager);
                return relation->GetQueryNode();
            };
            result.push_back({a, query(1)});
            result.push_back({b, query(2)});
            return result;
        };
        auto owned = copy(); auto bindings = inputs();
        rebind_native_fragment_inputs(encoding, owned, bindings);
        auto eager_owned = copy(); auto eager_bindings = inputs(true);
        rebind_native_fragment_inputs(encoding, eager_owned, eager_bindings);
        check(serialize_native_fragment(encoding, owned).payload ==
            serialize_native_fragment(encoding, eager_owned).payload,
            "lazy source query changed the complete serialized native plan");
        const auto sources = native_fragment_sources(*owned.root);
        check(sources.size() == 2 && sources[0].port == 1 && sources[1].port == 2,
            "owned proxy remap leaked session source IDs");
        check(owned.names == plan.names && owned.types == plan.types, "owned proxy remap changed result signature");
        const auto encoded_before = serialize_native_fragment(encoding, owned).payload;
        validate_native_fragment_inputs(encoding, owned, sources);
        check(serialize_native_fragment(encoding, owned).payload == encoded_before,
            "final source validation rewrote the native plan");
        const auto rejects_final = [&](std::vector<NativeFragmentSource> invalid) {
            bool rejected = false;
            try { validate_native_fragment_inputs(encoding, owned, invalid); }
            catch (const std::invalid_argument &) { rejected = true; }
            check(rejected, "final source validation accepted invalid input contract");
        };
        auto final_missing = sources; final_missing.pop_back(); rejects_final(std::move(final_missing));
        auto final_extra = sources; auto unused_final = local_a; unused_final.port = 3;
        final_extra.push_back(unused_final); rejects_final(std::move(final_extra));
        auto final_duplicate = sources; final_duplicate.push_back(sources.front()); rejects_final(std::move(final_duplicate));
        auto final_identity = sources; final_identity.front().identity = "forged"; rejects_final(std::move(final_identity));
        auto final_schema = sources; final_schema.front().names.front() = "forged"; rejects_final(std::move(final_schema));
        auto final_type = sources; final_type.front().types.front() = d::LogicalType::BOOLEAN;
        rejects_final(std::move(final_type));
        NativeLogicalPlan forged_scan; forged_scan.names=owned.names; forged_scan.types=owned.types;
        encoding.context->RunFunctionInTransaction([&] {
            forged_scan.root=owned.root->Copy(*encoding.context);
            forged_scan.root->ResolveOperatorTypes();
        });
        bool changed_scan=false;
        const auto forge=[&](const auto &self,d::LogicalOperator &op)->void {
            if(!changed_scan && op.type==d::LogicalOperatorType::LOGICAL_GET) {
                auto &get=op.Cast<d::LogicalGet>();
                get.returned_types.front()=d::LogicalType::BOOLEAN;
                get.ResolveOperatorTypes(); changed_scan=true;
            }
            for(auto &child:op.children)self(self,*child);
        };
        forge(forge,*forged_scan.root);
        check(changed_scan,"final source type fixture has no scan");
        bool rejected_scan=false;
        try { validate_native_fragment_inputs(encoding,forged_scan,sources); }
        catch(const std::invalid_argument &) { rejected_scan=true; }
        check(rejected_scan,"final source validation accepted a forged scan type");
        std::vector<NativeFragmentInput> restore_inputs;
        for(const auto &source:sources)
            restore_inputs.push_back({source,encoding.TableFunction(native_source_function(source.port))->GetQueryNode()});
        bool detailed=false;std::string observed="<no rejection>";
        try {rebind_native_fragment_inputs(encoding,forged_scan,restore_inputs);}
        catch(const std::invalid_argument &error) {
            const std::string message=error.what();observed=message;
            detailed=message.find("native fragment projected schema mismatch: port=")!=std::string::npos &&
                message.find("expected=BOOLEAN")!=std::string::npos && message.find("actual=")!=std::string::npos;
        }
        check(detailed,("projected schema rejection must identify the source port and expected/actual types: "+observed).c_str());
        const auto rejects = [&](std::vector<NativeFragmentInput> invalid) {
            auto fresh = copy(); bool rejected = false;
            try { rebind_native_fragment_inputs(encoding, fresh, invalid); }
            catch (const std::invalid_argument &) { rejected = true; }
            check(rejected, "owned proxy remap accepted invalid input contract");
        };
        auto missing = inputs(); missing.pop_back(); rejects(std::move(missing));
        auto extra = inputs(); auto unused = a; unused.port = 203;
        extra.push_back({unused, encoding.TableFunction(native_source_function(1))->GetQueryNode()});
        rejects(std::move(extra));
        auto duplicate = inputs(); duplicate.push_back({a, encoding.TableFunction(native_source_function(1))->GetQueryNode()});
        rejects(std::move(duplicate));
        auto identity = inputs(); identity[0].source.identity = "forged"; rejects(std::move(identity));
        auto schema = inputs(); schema[0].source.names[0] = "forged"; rejects(std::move(schema));
    }
    // Heterogeneous inputs expose column ordinal mistakes that homogeneous
    // single-column port remapping cannot detect. Execute the restored plan,
    // retaining NULL and duplicate rows through pruning and reordering.
    for(const auto &sql : std::vector<std::string>{
            "SELECT amount,tag,amount AS again FROM " + native_source_function(301) + "() WHERE k>0",
            "SELECT tag FROM " + native_source_function(301) + "() WHERE k>0"}) {
        d::Connection sender(database),receiver(database);
        NativeFragmentSource source{301,"mixed-projection",{"k","tag","amount"},
            {d::LogicalType::BIGINT,d::LogicalType::VARCHAR,d::LogicalType::DOUBLE}};
        register_native_fragment_source(sender,source);
        register_native_fragment_source(receiver,source);
        d::Parser parser(*sender.context);parser.ParseQuery(sql);
        auto plan=lemo::test::bind_fragment(sender,std::move(parser.statements[0]));
        auto fragment=serialize_native_fragment(sender,plan);
        d::Parser input(*receiver.context);
        input.ParseQuery("SELECT * FROM (VALUES (1::BIGINT,'a'::VARCHAR,1.5::DOUBLE),"
            "(1,'a',1.5),(2,NULL,NULL),(-1,'skip',9)) t(k,tag,amount)");
        auto query=std::move(input.statements[0]->Cast<d::SelectStatement>().node);
        std::vector<NativeFragmentInput> replacements;replacements.push_back({source,std::move(query)});
        auto restored=restore_native_fragment(receiver,fragment,replacements);
        auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(restored)));
        check(result && !result->HasError(),"pruned/reordered fragment must execute");
        const bool repeated=fragment.types.size()==3;
        size_t rows=0,nonnull=0,nulls=0;
        while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
            ++rows;
            const auto tag=chunk->GetValue(repeated?1:0,row);
            if(tag.IsNull()) {
                ++nulls;
                if(repeated)check(chunk->GetValue(0,row).IsNull() && chunk->GetValue(2,row).IsNull(),
                    "reordered fragment changed NULL fields");
            } else {
                ++nonnull;check(tag.ToString()=="a","pruned fragment changed field mapping");
                if(repeated)check(chunk->GetValue(0,row).GetValue<double>()==1.5 &&
                    chunk->GetValue(2,row).GetValue<double>()==1.5,"reordered heterogeneous fragment changed values");
            }
        }
        check(rows==3 && nonnull==2 && nulls==1,"pruned fragment changed the filtered row bag");
    }
    verify_native_range_key_contracts();
}
} // namespace lemo::test
