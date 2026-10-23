#include "cspark/frontend/pg_bridge.h"
#include "cspark/plan/statement.hpp"
#include "cspark/protocol/write_result.hpp"
#include <cstring>
#include <iostream>
#include <memory>
using namespace cspark;
void check(bool ok,const char *m){if(!ok)throw std::runtime_error(m);}
using Handle=std::unique_ptr<void,decltype(&cspark_pg_plan_free)>;
int main(){
    try {
        Schema schema{{9,"id",{TypeKind::Integer},false},{42,"amount",{},true}};
        const auto seed=encode_bound_plan(source_binding("orders",TableDefinition({},schema)));
        const char *bindings[]={seed.c_str(),seed.c_str()};const char *aliases[]={"left","right"};CsparkPgError error{};
        Handle binding(cspark_pg_binding(seed.c_str(),&error),cspark_pg_plan_free);CsparkPgField field;
        check(binding && cspark_pg_field(binding.get(),0,&field) && field.id==9,"stable source ID");
        CsparkPgExpr id{CSPARK_PG_COLUMN,5,1,1,0,nullptr,nullptr},amount{CSPARK_PG_COLUMN,0,1,2,0,nullptr,nullptr};
        CsparkPgExpr right{CSPARK_PG_COLUMN,5,2,1,0,nullptr,nullptr};
        CsparkPgOutput output[]{ {"id",&id},{"amount",&amount} };
        CsparkPgQuery q{1,2,0,bindings,aliases,nullptr,nullptr,nullptr,nullptr,output};
        Handle projected(cspark_pg_adapt(&q,&error),cspark_pg_plan_free);check(bool(projected),error.message);
        auto plan=decode_bound_plan(cspark_pg_plan_wire(projected.get()));check(plan.format_version==1 && plan.nodes.back().outputs[1].expression.field_id==42,"PG slot to owned ID");
        TableDefinition target_table;target_table.schema=schema;target_table.snapshot=SourceSnapshot{"native-orders",3,"/tmp/native-snapshot",3};
        const auto target=encode_bound_plan(source_binding("native_orders",target_table));
        Handle inserted(cspark_pg_insert_plan(cspark_pg_plan_wire(projected.get()),target.c_str(),&error),cspark_pg_plan_free);
        check(inserted && cspark_pg_field_count(inserted.get())==0,"INSERT must have no row descriptor");
        const auto statement=decode_statement(cspark_pg_plan_wire(inserted.get()));
        check(statement.insert_target && statement.insert_target->snapshot->table_id=="native-orders","INSERT stable target lost");
        Handle decoded_insert(cspark_pg_decode_plan(cspark_pg_plan_wire(inserted.get()),&error),cspark_pg_plan_free);
        check(decoded_insert && cspark_pg_field_count(decoded_insert.get())==0,"INSERT decode gained result rows");
        check(encode_statement({plan,{}})==encode_bound_plan(plan),"SELECT wire changed");
        Handle no_snapshot(cspark_pg_insert_plan(cspark_pg_plan_wire(projected.get()),seed.c_str(),&error),cspark_pg_plan_free);
        check(!no_snapshot,"INSERT accepted unversioned target");
        const auto receipt=encode_write_result({"pg-test","native-orders","/tmp/native-snapshot",7,4});
        const auto confirmed=decode_write_result(receipt);
        check(confirmed.rows==7 && confirmed.revision==4,"write result count/version lost");
        bool rejected=false;try{decode_write_result(receipt+" trailing");}catch(const std::exception &){rejected=true;}
        check(rejected,"malformed write confirmation accepted");
        const CsparkPgExpr *sum_args[]={&amount};CsparkPgExpr sum{CSPARK_PG_AGGREGATE,1,0,0,1,"sum",sum_args};
        CsparkPgExpr count{CSPARK_PG_AGGREGATE,0,0,0,0,"count_star",nullptr};
        CsparkPgExpr literal{CSPARK_PG_INTEGER,5,0,0,0,"2",nullptr};const CsparkPgExpr *compare_args[]={&count,&literal};
        CsparkPgExpr having{CSPARK_PG_COMPARE,2,0,0,2,">",compare_args};
        CsparkPgOutput aggregates[]={{"key",&id},{"total",&sum},{"number",&count},{"duplicate_sum",&sum}};
        q.outputs=4;q.aggregation=1;q.target=aggregates;q.group=&id;q.having=&having;
        Handle aggregate(cspark_pg_adapt(&q,&error),cspark_pg_plan_free);check(bool(aggregate),error.message);
        auto aggregated=decode_bound_plan(cspark_pg_plan_wire(aggregate.get()));check(aggregated.format_version==2 && aggregated.nodes.back().aggregates.size()==2,"aggregate deduplication");
        check(cspark_pg_field(aggregate.get(),1,&field) && field.type==1 && field.precision==38 && field.scale==0,"SUM adopted schema");
        // Two references to one source stay distinct relations, with no physical paths.
        const CsparkPgExpr *join_args[]={&id,&right};CsparkPgExpr join{CSPARK_PG_COMPARE,2,0,0,2,"=",join_args};
        CsparkPgOutput joined_outputs[]={{"left_id",&id},{"right_id",&right}};
        q={2,2,0,bindings,aliases,&join,nullptr,nullptr,nullptr,joined_outputs};
        Handle joined(cspark_pg_adapt(&q,&error),cspark_pg_plan_free);check(bool(joined),error.message);
        auto relational=decode_bound_plan(cspark_pg_plan_wire(joined.get()));check(relational.relational && relational.relational->relations.size()==2 && relational.relational->relations[1].table=="orders","self Join identity");
        right.slot=3;Handle invalid(cspark_pg_adapt(&q,&error),cspark_pg_plan_free);check(!invalid && !strcmp(error.sqlstate,"0A000"),"exception escaped ABI");
        Handle malformed(cspark_pg_binding("malformed",&error),cspark_pg_plan_free);check(!malformed,"malformed binding accepted");
        std::cout<<"PASS PG-free owned adapter, stable slots, nullable schema, adopted SUM, aggregate reuse/HAVING, self Join and exception boundary\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}
}
