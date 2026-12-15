#include "../../../../tests/native_fragment_binding_fixture.hpp"
#pragma once
#include <duckdb.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"
#include "../src/query/cte_scopes.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parser.hpp>
#include <map>
#include <set>
#include <stdexcept>

namespace lemo::test {
inline void verify_cte_scope_contracts() {
    namespace d=duckdb;
    const auto check=[](bool ok,const char *message) {if(!ok)throw std::runtime_error(message);};
    d::DuckDB database(nullptr);d::Connection connection(database);
    NativeFragmentSource source{1,"cte-business",{"k","v"},{d::LogicalType::BIGINT,d::LogicalType::DOUBLE}};
    register_native_fragment_source(connection,source);
    const auto base=native_source_function(1)+"()";
    const auto plan=[&](const std::string &sql) {
        d::Parser parser(*connection.context);parser.ParseQuery(sql);
        return lemo::test::bind_fragment(connection,std::move(parser.statements[0]));
    };
    struct Snapshot {
        std::set<const d::LogicalOperator *> nodes;
        std::map<uint64_t,size_t> owners,reads,tables;
        bool operator==(const Snapshot &other) const {
            return nodes==other.nodes && owners==other.owners && reads==other.reads && tables==other.tables;
        }
    };
    const auto snapshot=[](d::LogicalOperator &root) {
        Snapshot result;
        std::function<void(d::LogicalOperator &)> visit=[&](d::LogicalOperator &node) {
            result.nodes.insert(&node);
            if(node.type==d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE)
                ++result.owners[node.Cast<d::LogicalMaterializedCTE>().table_index.index];
            if(node.type==d::LogicalOperatorType::LOGICAL_CTE_REF) {
                const auto &ref=node.Cast<d::LogicalCTERef>();
                ++result.reads[ref.cte_index.index];++result.tables[ref.table_index.index];
            }
            for(auto &child:node.children)visit(*child);
        };visit(root);return result;
    };
    const auto verify=[&](NativeLogicalPlan &owned,bool moves) {
        const auto before=snapshot(*owned.root);const auto types=owned.root->types;
        const auto bindings=owned.root->GetColumnBindings();
        size_t count=0;
        connection.context->RunFunctionInTransaction([&] {
            count=native_query_detail::normalize_grouping_cte_scopes(owned.root);
        });
        check((count>0)==moves,"CTE scope normalization crossed or missed selected domain");
        check(before==snapshot(*owned.root),"CTE owner movement copied or changed producer/read identity");
        check(types==owned.root->types && bindings==owned.root->GetColumnBindings(),"CTE scope normalization changed public types/bindings");
        for(const auto &owner:before.owners)check(owner.second==1,"CTE owner is not unique");
    };
    for(unsigned branches:{2u,3u}) {
        std::string input="SELECT k,v FROM a UNION ALL SELECT k,v FROM b";
        if(branches==3)input+=" UNION ALL SELECT k,v FROM a";
        auto owned=plan("WITH a AS MATERIALIZED (SELECT k,v FROM "+base+"), b AS MATERIALIZED (SELECT k,v FROM a) "
            "SELECT k,SUM(v) AS total FROM ("+input+") u GROUP BY ROLLUP(k)");
        verify(owned,true);
    }
    {
        // A potentially failing cast remains in the same producer; moving an
        // owner is not eager evaluation or duplication of this expression.
        auto throwing=plan("WITH a AS MATERIALIZED (SELECT k,CAST(CAST(v AS VARCHAR) AS DOUBLE) AS v FROM "+base+") "
            "SELECT k,SUM(v) FROM (SELECT * FROM a UNION ALL SELECT * FROM a) u GROUP BY ROLLUP(k)");
        verify(throwing,true);
        auto created=connection.Query("CREATE SEQUENCE cte_scope_sequence");
        check(created && !created->HasError(),"effectful CTE fixture could not create its local sequence");
        auto effects=plan("WITH a AS MATERIALIZED (SELECT k,nextval('cte_scope_sequence')::DOUBLE AS v FROM "+base+") "
            "SELECT k,SUM(v) FROM (SELECT * FROM a UNION ALL SELECT * FROM a) u GROUP BY ROLLUP(k)");
        verify(effects,false);
    }
    {
        auto unknown=plan("WITH a AS MATERIALIZED (SELECT k,v FROM "+base+") "
            "SELECT SUM(v) FROM (SELECT * FROM a UNION ALL SELECT * FROM a) u GROUP BY ROLLUP(k)");
        bool changed=false;
        std::function<void(d::LogicalOperator &)> make_external=[&](d::LogicalOperator &node) {
            if(node.type==d::LogicalOperatorType::LOGICAL_CTE_REF) {
                node.Cast<d::LogicalCTERef>().cte_index.index=999999; changed=true;
            }
            for(auto &child:node.children)make_external(*child);
        };
        make_external(*unknown.root);
        check(changed,"external CTE scope fixture retained no read");
        verify(unknown,false);
    }
    // These have no admissible common complete UNION domain: neither a Join
    // nor LIMIT may become transparent just to relocate an owner.
    const std::vector<std::string> negatives={
        "WITH a AS MATERIALIZED (SELECT k,v FROM "+base+") SELECT SUM(v) FROM a",
        "WITH a AS MATERIALIZED (SELECT k,v FROM "+base+") SELECT SUM(u.v) FROM (SELECT * FROM a UNION ALL SELECT * FROM a) u JOIN a ON u.k=a.k GROUP BY ROLLUP(u.k)",
        "WITH a AS MATERIALIZED (SELECT k,v FROM "+base+") SELECT SUM(v) FROM (SELECT * FROM a UNION ALL SELECT * FROM a LIMIT 2) u GROUP BY ROLLUP(k)",
        "WITH a AS MATERIALIZED (SELECT k,random() AS v FROM "+base+") SELECT SUM(v) FROM (SELECT * FROM a UNION ALL SELECT * FROM a) u GROUP BY ROLLUP(k)"
    };
    for(const auto &sql:negatives){auto owned=plan(sql);verify(owned,false);}
}
} // namespace lemo::test
