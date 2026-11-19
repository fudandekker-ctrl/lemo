#include "cspark/frontend/pg_bridge.h"
#include "cspark/plan/statement.hpp"
#include "cspark/plan/native_analysis.hpp"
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
        const auto seed=encode_source_binding(source_binding("orders",TableDefinition({},schema)));
        const char *bindings[]={seed.c_str(),seed.c_str()};CsparkPgError error{};
        Handle binding(cspark_pg_binding(seed.c_str(),&error),cspark_pg_plan_free);CsparkPgField field;
        check(binding && cspark_pg_field(binding.get(),0,&field) && field.id==9,"stable source ID");
        CsparkPgExpr id{CSPARK_PG_COLUMN,5,1,1,0,nullptr,nullptr},amount{CSPARK_PG_COLUMN,0,1,2,0,nullptr,nullptr};
        CsparkPgExpr right{CSPARK_PG_COLUMN,5,2,1,0,nullptr,nullptr};
        TableDefinition target_table;target_table.schema=schema;target_table.snapshot=SourceSnapshot{"native-orders",3,"/tmp/native-snapshot",3};
        std::vector<CsparkPgField> source_fields(schema.size());
        for(uint32_t i=0;i<source_fields.size();++i)check(cspark_pg_field(binding.get(),i,&source_fields[i]),"fixed source field");
        const CsparkPgExpr *join_args[]={&id,&right};CsparkPgExpr join{CSPARK_PG_COMPARE,2,0,0,2,"=",join_args};
        CsparkPgOutput joined_outputs[]={{"left_id",&id},{"right_id",&right}};
        CsparkPgField joined_schema[]={{1,5,0,0,1,"left_id"},{2,5,0,0,1,"right_id"}};
        CsparkPgNativeInput joined_inputs[]={{1,0,2,"s1",source_fields.data()},{2,0,2,"s2",source_fields.data()}};
        CsparkPgNativeJoin joined_nodes[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,0,&join}};
        CsparkPgNativeBlock joined{};joined.inputs=2;joined.input=joined_inputs;joined.joins=joined.join_root=3;joined.join=joined_nodes;
        joined.outputs=2;joined.schema=joined_schema;joined.target=joined_outputs;
        CsparkPgQuery q{};q.sources=2;q.bindings=bindings;
        q.native_blocks=q.native_root=1;q.native_block=&joined;q.native_binder_types=1;
        Handle native(cspark_pg_adapt_native_query(&q,&error),cspark_pg_plan_free);check(bool(native),error.message);
        const std::string native_wire=cspark_pg_plan_wire(native.get());const auto native_value=decode_native_query(native_wire);
        check(native_value.native_query_version==19 && native_value.native_blocks[0].joins.size()==3 &&
            native_value.relational->relations[0].table==native_value.relational->relations[1].table &&
            encode_native_query(native_value)==native_wire,"scoped self Join identity/roundtrip");
        check(cspark_pg_native_signature(native_wire.c_str(),native.get(),&error),"native signature rejected itself");
        // Typed expression fixture constructs the same query-block ABI as PG.
        const auto adapt_expression=[&](const CsparkPgExpr &expression,const char *name) {
            auto block=joined;CsparkPgField field{1,expression.type,expression.precision,expression.scale,1,name};
            CsparkPgOutput output{name,&expression};block.outputs=1;block.schema=&field;block.target=&output;
            auto query=q;query.native_block=&block;
            return Handle(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
        };
        {
            CsparkPgExpr seven{CSPARK_PG_INTEGER,0,0,0,0,"7",nullptr};const CsparkPgExpr *arguments[]={&amount,&seven};
            for(const auto &entry:std::vector<std::pair<const char *,ExpressionKind>>{
                {"*",ExpressionKind::Multiply},{"/",ExpressionKind::Divide},{"+",ExpressionKind::Add},{"-",ExpressionKind::Subtract}}) {
                CsparkPgExpr arithmetic{CSPARK_PG_ARITHMETIC,0,0,0,2,entry.first,arguments};
                auto adapted=adapt_expression(arithmetic,"arithmetic");check(bool(adapted),error.message);
                const auto decoded=decode_native_query(cspark_pg_plan_wire(adapted.get()));const auto &expression=decoded.native_blocks[0].projections[0].expression;
                check(expression->kind==entry.second && expression->type==DataType{TypeKind::BigInt} && expression->children.size()==2,"native arithmetic lost operator/type/arguments");
                arithmetic.children=1;auto unary=adapt_expression(arithmetic,"arithmetic");
                check(bool(unary)==(entry.second==ExpressionKind::Add || entry.second==ExpressionKind::Subtract),"native arithmetic unary arity");
            }
        }
        for(const auto &entry:std::vector<std::pair<uint32_t,const char *>>{
            {4,"2026-10-29"},{9,"00112233-4455-6677-8899-aabbccddeeff"},{10,"\\x00\\xff"},
            {11,"2026-10-29 12:34:56.123456"},{12,"24:00:00.000000"},{13,"2026-10-29 12:34:56.123456+00"}}) {
            CsparkPgExpr typed{};typed.kind=entry.first==4?CSPARK_PG_DATE:CSPARK_PG_TEXT;typed.type=entry.first;typed.value=entry.second;
            auto adapted=adapt_expression(typed,"typed");check(bool(adapted),error.message);
            const auto decoded=decode_native_query(cspark_pg_plan_wire(adapted.get()));const auto &expression=decoded.native_blocks[0].projections[0].expression;
            check(expression->kind==ExpressionKind::Cast && unsigned(expression->type.kind)==entry.first &&
                expression->children[0]->kind==ExpressionKind::TextLiteral && expression->children[0]->name==entry.second,"typed literal lost explicit cast/canonical bytes");
            typed.kind=CSPARK_PG_NULL;typed.value=nullptr;auto null_value=adapt_expression(typed,"typed");
            check(bool(null_value) && cspark_pg_native_signature(cspark_pg_plan_wire(adapted.get()),null_value.get(),&error),"typed NULL changed cached signature");
        }
        {
            CsparkPgExpr decimal{};decimal.kind=CSPARK_PG_DECIMAL;decimal.type=1;decimal.precision=18;decimal.scale=4;decimal.value="123.4500";
            auto adapted=adapt_expression(decimal,"decimal");check(bool(adapted),error.message);
            check(decode_native_query(cspark_pg_plan_wire(adapted.get())).native_blocks[0].projections[0].expression->type==DataType{TypeKind::Decimal,18,4},"fixed DECIMAL type changed");
            const std::string cached=cspark_pg_plan_wire(adapted.get());decimal.kind=CSPARK_PG_NULL;decimal.value=nullptr;
            auto null_value=adapt_expression(decimal,"decimal");check(bool(null_value) && cspark_pg_native_signature(cached.c_str(),null_value.get(),&error),"DECIMAL NULL changed cached signature");
        }
        const char *three_bindings[]={bindings[0],bindings[1],bindings[0]};
        auto third=id;third.relation=3;const CsparkPgExpr *third_args[]={&right,&third};
        CsparkPgExpr third_join{CSPARK_PG_COMPARE,2,0,0,2,"=",third_args};
        CsparkPgNativeJoin tree_nodes[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,1,&join},{3,0,0,0,nullptr},{0,3,4,3,&third_join}};
        CsparkPgNativeInput tree_inputs[]={{1,0,2,"s1",source_fields.data()},{2,0,2,"s2",source_fields.data()},{3,0,2,"s3",source_fields.data()}};
        auto tree_block=joined;tree_block.inputs=3;tree_block.input=tree_inputs;tree_block.joins=tree_block.join_root=5;tree_block.join=tree_nodes;
        auto tree=q;tree.sources=3;tree.bindings=three_bindings;tree.native_block=&tree_block;
        Handle tree_plan(cspark_pg_adapt_native_query(&tree,&error),cspark_pg_plan_free);check(bool(tree_plan),error.message);
        const std::string tree_wire=cspark_pg_plan_wire(tree_plan.get());const auto tree_value=decode_native_query(tree_wire);
        check(tree_value.native_query_version==19 && tree_value.native_blocks[0].join_root==5 && tree_value.native_blocks[0].joins[2].kind==NativeJoinKind::Left &&
            tree_value.native_blocks[0].joins[4].kind==NativeJoinKind::Full && tree_value.native_blocks[0].projections[0].expression->nullable && encode_native_query(tree_value)==tree_wire,"native multi Join tree identity/roundtrip");
        check(cspark_pg_native_signature(tree_wire.c_str(),tree_plan.get(),&error),"multi Join signature rejected itself");
        tree_nodes[4].kind=0;
        Handle changed_tree(cspark_pg_adapt_native_query(&tree,&error),cspark_pg_plan_free);check(bool(changed_tree),error.message);
        check(!cspark_pg_native_signature(tree_wire.c_str(),changed_tree.get(),&error),"cached multi Join kind change accepted");
        tree_nodes[4].left=5;Handle cyclic_tree(cspark_pg_adapt_native_query(&tree,&error),cspark_pg_plan_free);check(!cyclic_tree,"cyclic native tree accepted");tree_nodes[4].left=3;
        tree_nodes[3].source=2;Handle duplicate_tree(cspark_pg_adapt_native_query(&tree,&error),cspark_pg_plan_free);check(!duplicate_tree,"duplicate native leaf accepted");
        {
            void *binding=cspark_pg_binding(bindings[0],&error);check(binding,error.message);
            const auto width=cspark_pg_field_count(binding);std::vector<CsparkPgField> fields(width);
            for(uint32_t i=0;i<width;++i)check(cspark_pg_field(binding,i,&fields[i]),"source field");
            CsparkPgField output{1,5,0,0,1,"__pg_col_1"};CsparkPgOutput target{"__pg_col_1",&id};
            CsparkPgNativeInput input{1,0,width,"s1",fields.data()};CsparkPgNativeJoin leaf{1,0,0,0,nullptr};
            CsparkPgNativeBlock blocks[2]{};blocks[0].inputs=1;blocks[0].input=&input;blocks[0].joins=1;blocks[0].join_root=1;blocks[0].join=&leaf;blocks[0].outputs=1;blocks[0].schema=&output;blocks[0].target=&target;blocks[0].materialized=1;
            CsparkPgNativeInput derived{0,1,1,"s1",&output};blocks[1]=blocks[0];blocks[1].input=&derived;blocks[1].distinct=1;blocks[1].materialized=0;
            CsparkPgQuery compose{};compose.sources=1;compose.bindings=bindings;compose.native_blocks=2;compose.native_root=2;compose.native_block=blocks;
            Handle value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(value),error.message);const std::string wire=cspark_pg_plan_wire(value.get());
            check(decode_native_query(wire).native_blocks.size()==2 && cspark_pg_native_signature(wire.c_str(),value.get(),&error),"composition adapter identity/signature");
            auto binder_compose=compose;binder_compose.native_binder_types=1;
            Handle binder_value(cspark_pg_adapt_native_query(&binder_compose,&error),cspark_pg_plan_free);check(bool(binder_value),error.message);
            check(decode_native_query(cspark_pg_plan_wire(binder_value.get())).native_query_version==19 && !cspark_pg_native_signature(wire.c_str(),binder_value.get(),&error),"source-only Binder type ABI did not preserve the old version boundary");
            binder_compose.native_binder_types=2;Handle invalid_binder(cspark_pg_adapt_native_query(&binder_compose,&error),cspark_pg_plan_free);check(!invalid_binder,"invalid Binder type marker accepted");
            blocks[1].distinct=0;Handle changed(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(changed),error.message);check(!cspark_pg_native_signature(wire.c_str(),changed.get(),&error),"cached DISTINCT changed silently");
            CsparkPgNativeBlock set_blocks[3]{blocks[0],blocks[1],{}};
            set_blocks[1].distinct=0;set_blocks[2].left=1;set_blocks[2].right=2;set_blocks[2].outputs=1;set_blocks[2].schema=&output;
            auto set_compose=compose;set_compose.native_blocks=3;set_compose.native_root=3;set_compose.native_block=set_blocks;
            for(uint32_t kind=3;kind<=6;++kind) {
                set_blocks[2].kind=kind;Handle set_value(cspark_pg_adapt_native_query(&set_compose,&error),cspark_pg_plan_free);check(bool(set_value),error.message);
                const std::string set_wire=cspark_pg_plan_wire(set_value.get());const auto set_plan=decode_native_query(set_wire);
                check(set_plan.native_query_version==12 && unsigned(set_plan.native_blocks.back().kind)==kind && encode_native_query(set_plan)==set_wire,"native INTERSECT/EXCEPT ABI kind/version");
                set_blocks[2].kind=kind==6?3:kind+1;Handle changed_set(cspark_pg_adapt_native_query(&set_compose,&error),cspark_pg_plan_free);
                check(bool(changed_set) && !cspark_pg_native_signature(set_wire.c_str(),changed_set.get(),&error),"cached set operation changed silently");
            }
            set_blocks[2].kind=7;Handle invalid_set(cspark_pg_adapt_native_query(&set_compose,&error),cspark_pg_plan_free);check(!invalid_set,"unknown native set kind accepted");
            {
                CsparkPgExpr aggregate_ref{CSPARK_PG_NATIVE_AGGREGATE,0,0,1,0,nullptr,nullptr};
                const CsparkPgExpr *arguments[]={&id};
                CsparkPgExpr condition{CSPARK_PG_IS_NOT_NULL,2,0,0,1,nullptr,arguments};
                CsparkPgNativeAggregate aggregate{};aggregate.function="count";aggregate.type=0;aggregate.arguments=1;aggregate.argument=arguments;aggregate.distinct=1;aggregate.filter=&condition;
                CsparkPgOutput aggregate_target{"__pg_col_1",&aggregate_ref};CsparkPgField aggregate_output{1,0,0,0,1,"__pg_col_1"};
                auto aggregate_block=blocks[0];aggregate_block.aggregation=1;aggregate_block.aggregates=1;aggregate_block.aggregate=&aggregate;
                aggregate_block.target=&aggregate_target;aggregate_block.schema=&aggregate_output;
                auto aggregate_query=compose;aggregate_query.native_blocks=aggregate_query.native_root=1;aggregate_query.native_block=&aggregate_block;
                Handle aggregate_value(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);check(bool(aggregate_value),error.message);
                const std::string aggregate_wire=cspark_pg_plan_wire(aggregate_value.get());const auto aggregate_plan=decode_native_query(aggregate_wire);
                check(aggregate_plan.native_query_version==13 && aggregate_plan.native_blocks[0].aggregates.size()==1 &&
                    aggregate_plan.native_blocks[0].aggregates[0].distinct && aggregate_plan.native_blocks[0].aggregates[0].filter &&
                    cspark_pg_native_signature(aggregate_wire.c_str(),aggregate_value.get(),&error),"native aggregate ABI/version/signature");
                {
                    const CsparkPgExpr *pair_args[]={&id,&id};aggregate.arguments=2;aggregate.argument=pair_args;
                    for(const auto &name:{"count","regr_count"}){aggregate.function=name;Handle compatible(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);check(bool(compatible),error.message);check(decode_native_query(cspark_pg_plan_wire(compatible.get())).native_query_version==16,"native compatible count ABI version");}
                    aggregate.function="count";aggregate.arguments=1;aggregate.argument=arguments;
                }
                aggregate.distinct=0;Handle changed_aggregate(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);
                check(bool(changed_aggregate) && !cspark_pg_native_signature(aggregate_wire.c_str(),changed_aggregate.get(),&error),"cached aggregate DISTINCT changed silently");
                aggregate.distinct=1;aggregate.filter=nullptr;Handle changed_filter(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);
                check(bool(changed_filter) && !cspark_pg_native_signature(aggregate_wire.c_str(),changed_filter.get(),&error),"cached aggregate FILTER changed silently");
                aggregate.filter=&condition;aggregate_ref.slot=2;Handle bad_reference(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);check(!bad_reference,"unknown native aggregate reference accepted");
                aggregate_ref.slot=1;aggregate_block.filter=&aggregate_ref;Handle misplaced(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);check(!misplaced,"native aggregate reference accepted before grouping");
            }
            {
                const CsparkPgExpr *group_args[]={&id};CsparkPgExpr grouping{CSPARK_PG_GROUPING,5,0,0,1,nullptr,group_args};
                CsparkPgOutput target{"__pg_col_1",&grouping};CsparkPgField output{1,5,0,0,0,"__pg_col_1"};
                auto grouping_block=blocks[0];grouping_block.aggregation=1;grouping_block.target=&target;grouping_block.schema=&output;grouping_block.groups=1;grouping_block.group=group_args;
                uint32_t sizes[]={1,0,1},key[]={0};const uint32_t *sets[]={key,nullptr,key};grouping_block.grouping_sets=3;grouping_block.grouping_set_sizes=sizes;grouping_block.grouping_set=sets;
                auto grouping_query=compose;grouping_query.native_blocks=grouping_query.native_root=1;grouping_query.native_block=&grouping_block;
                Handle value(cspark_pg_adapt_native_query(&grouping_query,&error),cspark_pg_plan_free);check(bool(value),error.message);auto wire=std::string(cspark_pg_plan_wire(value.get()));auto plan=decode_native_query(wire);
                check(plan.native_query_version==14 && plan.native_blocks[0].grouping_sets==std::vector<std::vector<uint32_t>>{{0},{},{0}},"native grouping sets ABI/version");
                grouping_block.grouping_sets=0;Handle ordinary(cspark_pg_adapt_native_query(&grouping_query,&error),cspark_pg_plan_free);check(bool(ordinary),error.message);
                check(!cspark_pg_native_signature(wire.c_str(),ordinary.get(),&error),"cached grouping sets changed silently");
                grouping_block.filter=&grouping;Handle invalid(cspark_pg_adapt_native_query(&grouping_query,&error),cspark_pg_plan_free);check(!invalid,"GROUPING accepted in WHERE");
            }
            CsparkPgNativeWindow rank{};rank.function="row_number";rank.type=0;rank.start=0;rank.end=2;
            CsparkPgExpr reference{CSPARK_PG_WINDOW,0,0,1,0,nullptr,nullptr};CsparkPgOutput rank_target{"__pg_col_1",&reference};CsparkPgField rank_output{1,0,0,0,0,"__pg_col_1"};
            blocks[1].windows=1;blocks[1].window=&rank;blocks[1].target=&rank_target;blocks[1].schema=&rank_output;
            Handle window_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(window_value),error.message);
            const std::string window_wire=cspark_pg_plan_wire(window_value.get());check(decode_native_query(window_wire).native_query_version==10 && cspark_pg_native_signature(window_wire.c_str(),window_value.get(),&error),"native window ABI/signature");
            rank.function="dense_rank";Handle changed_window(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(changed_window),error.message);check(!cspark_pg_native_signature(window_wire.c_str(),changed_window.get(),&error),"cached window kind changed silently");
            rank.function="count_star";rank.start=1;rank.start_offset=2;Handle frame_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(frame_value),error.message);const std::string frame_wire=cspark_pg_plan_wire(frame_value.get());rank.start_offset=4;
            Handle changed_offset(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(changed_offset) && cspark_pg_native_signature(frame_wire.c_str(),changed_offset.get(),&error),"frame parameter value changed structural signature");
            CsparkPgOrder window_order{&id,0,0};rank.orders=1;rank.order=&window_order;rank.frame_unit=2;rank.exclusion=3;
            Handle groups_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(groups_value),error.message);
            const std::string groups_wire=cspark_pg_plan_wire(groups_value.get());check(decode_native_query(groups_wire).native_query_version==11,"extended window ABI version");
            rank.start_offset=8;Handle groups_rebound(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(groups_rebound) && cspark_pg_native_signature(groups_wire.c_str(),groups_rebound.get(),&error),"GROUPS parameter changed structural signature");
            rank.exclusion=2;Handle groups_exclusion(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(groups_exclusion) && !cspark_pg_native_signature(groups_wire.c_str(),groups_exclusion.get(),&error),"EXCLUDE changed cached signature silently");
            rank.frame_unit=1;rank.start=0;rank.start_offset=0;Handle range_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(range_value),error.message);
            rank.function="percent_rank";rank.type=6;reference.type=6;rank_output.type=6;rank.frame_unit=0;rank.exclusion=0;
            Handle fractional_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(fractional_value),error.message);check(decode_native_query(cspark_pg_plan_wire(fractional_value.get())).native_query_version==11,"fractional ranking ABI version");
            {
                rank.function="lag";rank.type=0;reference.type=0;rank_output.type=0;const CsparkPgExpr *args[]={&id,&id,&id};rank.arguments=3;rank.argument=args;
                Handle lag_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(lag_value),error.message);
                const auto lag_wire=std::string(cspark_pg_plan_wire(lag_value.get()));check(decode_native_query(lag_wire).native_query_version==15,"value window ABI version");
                rank.function="count";rank.arguments=1;const CsparkPgExpr *condition_args[]={&id};CsparkPgExpr condition{CSPARK_PG_IS_NOT_NULL,2,0,0,1,nullptr,condition_args};rank.filter=&condition;
                Handle filtered(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(filtered),error.message);const auto filter_wire=std::string(cspark_pg_plan_wire(filtered.get()));check(decode_native_query(filter_wire).native_blocks[1].windows[0].filter!=nullptr,"window FILTER missing");
                rank.filter=nullptr;Handle unfiltered(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(unfiltered) && !cspark_pg_native_signature(filter_wire.c_str(),unfiltered.get(),&error),"window FILTER signature changed silently");
                rank.arguments=2;rank.argument=args;rank.filter=&condition;
                for(const auto &name:{"count","regr_count"}){rank.function=name;Handle compatible(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(compatible),error.message);check(decode_native_query(cspark_pg_plan_wire(compatible.get())).native_query_version==16,"native compatible window count ABI version");}
                rank.function="row_number";rank.arguments=0;rank.filter=&condition;Handle invalid_filter(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(!invalid_filter,"ranking FILTER accepted");rank.filter=nullptr;
            }
            {
                rank.function="count_star";rank.type=0;reference.type=0;rank_output.type=0;rank.arguments=0;rank.argument=nullptr;rank.frame_unit=1;rank.start=1;rank.end=2;rank.start_offset=0;
                CsparkPgExpr lexeme{CSPARK_PG_TEXT,3,0,0,0,"",nullptr};const CsparkPgExpr *lexeme_args[]={&lexeme};CsparkPgExpr numeric{CSPARK_PG_SCALAR,1,0,0,1,"__cspark_native_range_numeric",lexeme_args};numeric.precision=38;rank.start_expression=&numeric;
                Handle range_template(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(range_template),error.message);const auto range_wire=std::string(cspark_pg_plan_wire(range_template.get()));check(decode_native_query(range_wire).native_query_version==17,"typed RANGE ABI version");
                for(const auto &value:{"1.500","0.125",""}){lexeme.value=value;Handle bound(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(bound) && cspark_pg_native_signature(range_wire.c_str(),bound.get(),&error),"numeric RANGE scale/NULL changed signature");}
                lexeme.value="100000000000000000000000000000000000000";Handle too_wide(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(!too_wide,"overwide numeric RANGE accepted");
                lexeme.value="NaN";Handle nonfinite(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(!nonfinite,"nonfinite numeric RANGE accepted");lexeme.value="1";
                rank.start_expression=nullptr;CsparkPgCalendarOffset interval{};interval.months=1;rank.start_calendar=&interval;
                Handle calendar_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(calendar_value),error.message);auto calendar_wire=std::string(cspark_pg_plan_wire(calendar_value.get()));interval.operation=1;interval.months=0;
                Handle calendar_null(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(calendar_null) && cspark_pg_native_signature(calendar_wire.c_str(),calendar_null.get(),&error),"calendar NULL changed signature");
                interval.operation=0;interval.infinity=1;Handle infinite(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(!infinite,"infinite interval RANGE accepted");
                rank.start_calendar=nullptr;rank.frame_unit=0;rank.start=0;
            }
            derived.query=2;Handle invalid(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(!invalid,"cyclic native scope accepted");cspark_pg_plan_free(binding);
        }
        {
            CsparkPgError analysis_error{};CsparkPgExpr lexeme{CSPARK_PG_TEXT,3,0,0,0,"1.250",nullptr};const CsparkPgExpr *lexeme_args[]={&lexeme};CsparkPgExpr numeric{CSPARK_PG_SCALAR,1,0,0,1,"__cspark_native_analysis_numeric",lexeme_args};numeric.precision=38;const CsparkPgExpr *cells[]={&numeric};
            CsparkPgField hint{1,1,38,0,1,"v"};uint32_t infer[]={0};CsparkPgNativeInput input{};input.kind=1;input.fields=1;input.alias="v";input.schema=&hint;input.rows=1;input.values=cells;input.infer_numeric_columns=1;input.infer_numeric_column=infer;
            CsparkPgExpr column{CSPARK_PG_COLUMN,1,1,1,0,nullptr,nullptr};column.precision=38;const CsparkPgExpr *children[]={&column};CsparkPgExpr observer{CSPARK_PG_SCALAR,1,0,7,1,"__cspark_native_analysis_expression",children};observer.precision=38;CsparkPgOutput target{"v",&observer};CsparkPgNativeJoin leaf{};leaf.source=1;
            CsparkPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&hint;block.target=&target;
            CsparkPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle analysis(cspark_pg_adapt_native_analysis(&query,&analysis_error),cspark_pg_plan_free);check(bool(analysis),analysis_error.message);const auto wire=std::string(cspark_pg_plan_wire(analysis.get()));check(decode_native_analysis(wire).query.native_analysis_only && cspark_pg_field_count(analysis.get())==0,"analysis handle is not isolated");
            CsparkPgField hidden{};
            check(!cspark_pg_field(analysis.get(),0,&hidden),"analysis handle exposed executable field");
            check(!cspark_pg_native_signature(native_wire.c_str(),analysis.get(),&analysis_error) &&
                !strcmp(analysis_error.sqlstate,"0A000"),"analysis handle accepted by executable signature check");
            query.native_binder_values=1;Handle binder_values(cspark_pg_adapt_native_analysis(&query,&analysis_error),cspark_pg_plan_free);
            check(bool(binder_values) && decode_native_analysis(cspark_pg_plan_wire(binder_values.get())).query.native_query_version==21,"native Binder VALUES ABI/version");query.native_binder_values=0;
            Handle executable(cspark_pg_adapt_native_query(&query,&analysis_error),cspark_pg_plan_free);check(!executable,"analysis observer accepted by executable adapter");Handle decoded(cspark_pg_decode_plan(wire.c_str(),&analysis_error),cspark_pg_plan_free);check(!decoded,"analysis request accepted by executable decoder");
            NativeAnalysisResult result{{{"v",{0,"DECIMAL(4,3)",DataType{TypeKind::Decimal,4,3}}}},{{7,"HUGEINT",{}}}};const auto response=encode_native_analysis_result(result);std::unique_ptr<void,decltype(&cspark_pg_native_analysis_result_free)> output(cspark_pg_native_analysis_result(response.c_str(),&analysis_error),cspark_pg_native_analysis_result_free);check(bool(output),analysis_error.message);
            const char *kernel=nullptr;int public_type=0;CsparkPgField field{};check(cspark_pg_native_analysis_field(output.get(),0,&field,&kernel,&public_type) && public_type && field.precision==4 && field.scale==3 && std::string(kernel)=="DECIMAL(4,3)","analysis field ABI");check(cspark_pg_native_analysis_expression(output.get(),0,&field,&kernel,&public_type) && !public_type && field.id==7 && std::string(kernel)=="HUGEINT","analysis nonpublic expression ABI");
        }
        {
            for(auto kind:{TypeKind::TinyInt,TypeKind::UTinyInt,TypeKind::USmallInt,TypeKind::UInteger,TypeKind::UBigInt}) {
                const DataType source_type{kind},carrier=widened_integer_type(source_type);
                const auto source_wire=encode_source_binding(source_binding("compact",TableDefinition({},{{1,"v",source_type,true}})));
                const char *sources[]={source_wire.c_str()};
                CsparkPgField physical{1,unsigned(kind),0,0,1,"v"};
                CsparkPgField output{1,unsigned(carrier.kind),carrier.precision,carrier.scale,1,"v"};
                CsparkPgExpr column{CSPARK_PG_COLUMN,unsigned(carrier.kind),1,1,0,nullptr,nullptr};
                column.precision=carrier.precision;column.scale=carrier.scale;
                CsparkPgOutput projection{"v",&column};CsparkPgNativeInput input{1,0,1,"s1",&physical};
                CsparkPgNativeJoin leaf{1,0,0,0,nullptr};CsparkPgNativeBlock block{};
                block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;
                block.outputs=1;block.schema=&output;block.target=&projection;
                CsparkPgQuery query{};query.sources=1;query.bindings=sources;
                query.native_blocks=query.native_root=1;query.native_block=&block;query.native_binder_types=1;
                Handle value(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(value),error.message);
                const auto decoded=decode_native_query(cspark_pg_plan_wire(value.get()));
                const auto &expression=decoded.native_blocks[0].projections[0].expression;
                check(expression->kind==ExpressionKind::Cast && expression->type==carrier &&
                    expression->children[0]->type==source_type && decoded.relational->relations[0].definition.schema[0].type==source_type,
                    "compact source lost its lossless PG carrier cast");
                block.schema=&physical;
                Handle invalid(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
                check(!invalid,"executable projection accepted a conflicting public Schema");
                Handle analysis(cspark_pg_adapt_native_analysis(&query,&error),cspark_pg_plan_free);
                check(bool(analysis),error.message);
            }
        }
        {
            CsparkPgExpr one{CSPARK_PG_INTEGER,0,0,0,0,"1",nullptr};
            const CsparkPgExpr *cells[]={&one,&one};CsparkPgField hint{1,0,0,0,1,"v"};
            CsparkPgNativeInput input{};input.kind=1;input.fields=1;input.alias="s1";input.schema=&hint;input.rows=1;input.values=cells;
            CsparkPgExpr column{CSPARK_PG_COLUMN,0,1,1,0,nullptr,nullptr};
            const CsparkPgExpr *sum_args[]={&column,&one};CsparkPgExpr sum{CSPARK_PG_ARITHMETIC,0,0,0,2,"+",sum_args};
            const CsparkPgExpr *keys[]={&sum,&column};CsparkPgOutput target{"v",&column};CsparkPgNativeJoin leaf{};leaf.source=1;
            CsparkPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;
            block.outputs=1;block.schema=&hint;block.target=&target;block.distinct_on=1;block.distinct_on_expression=keys;
            CsparkPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;query.native_binder_types=1;
            Handle cached(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(cached),error.message);
            const std::string wire=cspark_pg_plan_wire(cached.get());
            one.value="2";Handle rebound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(rebound) && cspark_pg_native_signature(wire.c_str(),rebound.get(),&error),"VALUES/DISTINCT ON parameter values changed cached structure");
            block.distinct_on=2;Handle more_keys(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(more_keys) && !cspark_pg_native_signature(wire.c_str(),more_keys.get(),&error),"cached DISTINCT ON key count changed silently");
            block.distinct_on=1;keys[0]=&column;Handle other_key(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(other_key) && !cspark_pg_native_signature(wire.c_str(),other_key.get(),&error),"cached DISTINCT ON key structure changed silently");
            keys[0]=&sum;input.rows=2;Handle more_rows(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(more_rows) && !cspark_pg_native_signature(wire.c_str(),more_rows.get(),&error),"cached VALUES row count changed silently");
            // Fixed numeric parameters export typed NULL during validation,
            // then literal text under the same explicit DECIMAL cast at Bind.
            input.rows=1;hint.type=column.type=1;hint.precision=column.precision=8;hint.scale=column.scale=3;
            CsparkPgExpr numeric_null{CSPARK_PG_NULL,1,0,0,0,nullptr,nullptr};numeric_null.precision=8;numeric_null.scale=3;
            const CsparkPgExpr *cast_args[]={&numeric_null};CsparkPgExpr fixed_cast{CSPARK_PG_CAST,1,0,0,1,nullptr,cast_args};fixed_cast.precision=8;fixed_cast.scale=3;
            cells[0]=&fixed_cast;block.distinct_on=0;
            Handle numeric_cached(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(numeric_cached),error.message);
            const std::string numeric_wire=cspark_pg_plan_wire(numeric_cached.get());
            CsparkPgExpr numeric_value{CSPARK_PG_DECIMAL,1,0,0,0,"1.250",nullptr};numeric_value.precision=8;numeric_value.scale=3;cast_args[0]=&numeric_value;
            Handle numeric_bound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(numeric_bound) && cspark_pg_native_signature(numeric_wire.c_str(),numeric_bound.get(),&error),"fixed numeric parameter literal carrier changed cached signature");
            fixed_cast.scale=2;Handle numeric_changed(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(numeric_changed) && !cspark_pg_native_signature(numeric_wire.c_str(),numeric_changed.get(),&error),"changed fixed numeric boundary escaped cached signature");
            hint.type=column.type=0;hint.precision=column.precision=hint.scale=column.scale=0;block.distinct_on=1;
            input.rows=1;const CsparkPgExpr *cell_args[]={&one,&one};CsparkPgExpr computed_cell{CSPARK_PG_ARITHMETIC,0,0,0,2,"+",cell_args};cells[0]=&computed_cell;
            Handle computed(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);
            check(bool(computed) && !cspark_pg_native_signature(wire.c_str(),computed.get(),&error),"cached VALUES cell structure changed silently");
        }
        {
            CsparkPgExpr one{CSPARK_PG_INTEGER,0,0,0,0,"1",nullptr};const CsparkPgExpr *cells[]={&one};CsparkPgField number{1,0,0,0,1,"v"},boolean{1,2,0,0,1,"v"};
            CsparkPgNativeInput input{};input.kind=1;input.fields=1;input.alias="s1";input.schema=&number;input.rows=1;input.values=cells;
            CsparkPgNativeJoin leaf{};leaf.source=1;CsparkPgExpr column{CSPARK_PG_COLUMN,0,1,1,0,nullptr,nullptr};CsparkPgOutput rhs_target{"v",&column};
            CsparkPgNativeBlock blocks[2]{};blocks[0].inputs=1;blocks[0].input=&input;blocks[0].joins=blocks[0].join_root=1;blocks[0].join=&leaf;blocks[0].outputs=1;blocks[0].schema=&number;blocks[0].target=&rhs_target;blocks[0].parent=2;
            CsparkPgExpr reference{CSPARK_PG_SCALAR,0,0,1,0,"__cspark_native_subquery",nullptr};CsparkPgOutput target{"v",&reference};
            CsparkPgNativeSubquery subquery{};subquery.query=1;
            blocks[1].outputs=1;blocks[1].schema=&number;blocks[1].target=&target;blocks[1].subqueries=1;blocks[1].subquery=&subquery;
            CsparkPgQuery query{};query.native_blocks=query.native_root=2;query.native_block=blocks;
            Handle scalar(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(scalar),error.message);
            const auto plan=decode_native_query(cspark_pg_plan_wire(scalar.get()));check(plan.native_query_version==20 && plan.native_blocks[0].parent==2 && plan.native_blocks[1].subqueries.size()==1,"native lexical scalar ABI/codec");
            TableDefinition scoped_target;scoped_target.schema=statement_query_schema(plan);scoped_target.snapshot=target_table.snapshot;
            const auto scoped_binding=encode_source_binding(source_binding("native_orders",scoped_target));
            Handle scoped_insert(cspark_pg_insert_plan(cspark_pg_plan_wire(scalar.get()),scoped_binding.c_str(),nullptr,&error),cspark_pg_plan_free);check(bool(scoped_insert),error.message);
            const auto scoped_statement=decode_statement(cspark_pg_plan_wire(scoped_insert.get()));check(scoped_statement.query.native_root==2 && scoped_statement.query.native_blocks.size()==2 && statement_query_schema(scoped_statement.query)==scoped_target.schema,"scoped native INSERT lost root schema");
            subquery.kind=1;reference.type=2;blocks[1].schema=&boolean;Handle exists(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(exists),error.message);
            CsparkPgExpr rhs_column{CSPARK_PG_SCALAR,0,0,1,0,"__cspark_native_subquery_column",nullptr};const CsparkPgExpr *predicate_args[]={&one,&rhs_column};CsparkPgExpr predicate{CSPARK_PG_COMPARE,2,0,0,2,"=",predicate_args};
            subquery.kind=2;subquery.test=&predicate;Handle any(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(any),error.message);
            const std::string any_wire=cspark_pg_plan_wire(any.get());one.value="2";Handle rebound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(rebound) && cspark_pg_native_signature(any_wire.c_str(),rebound.get(),&error),"quantified parameter value changed cached signature");
            subquery.kind=3;Handle all(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(all) && !cspark_pg_native_signature(any_wire.c_str(),all.get(),&error),"ANY/ALL semantics changed cached signature silently");
            blocks[1].inputs=1;blocks[1].input=&input;blocks[1].joins=blocks[1].join_root=1;blocks[1].join=&leaf;
            const CsparkPgExpr *outer_args[]={&column};CsparkPgExpr outer{CSPARK_PG_SCALAR,0,0,1,1,"__cspark_native_outer_ref",outer_args};const CsparkPgExpr *correlation_args[]={&column,&outer};CsparkPgExpr correlation{CSPARK_PG_COMPARE,2,0,0,2,"=",correlation_args};blocks[0].filter=&correlation;
            Handle correlated(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(correlated),error.message);
            outer.slot=2;Handle invalid(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!invalid,"invalid lexical outer depth accepted by ABI");
        }
        CsparkPgExpr add{CSPARK_PG_ARITHMETIC,0,0,0,2,"+",join_args};
        CsparkPgOutput expressions[]={{"sum",&add},{"id",&id}};CsparkPgField expression_schema[]={{1,0,0,0,1,"sum"},{2,5,0,0,1,"id"}};
        auto expression_block=joined;expression_block.target=expressions;expression_block.schema=expression_schema;
        auto extended=q;extended.native_block=&expression_block;
        Handle expression_plan(cspark_pg_adapt_native_query(&extended,&error),cspark_pg_plan_free);check(bool(expression_plan),error.message);
        check(decode_native_query(cspark_pg_plan_wire(expression_plan.get())).native_blocks[0].projections[0].expression->kind==ExpressionKind::Add,"native expression projection missing");
        check(!cspark_pg_native_signature(native_wire.c_str(),expression_plan.get(),&error),"native Describe signature changed silently");
        {
            TableDefinition native_target=target_table;native_target.schema=statement_query_schema(native_value);
            const auto target_wire=encode_source_binding(source_binding("native_orders",native_target));
            Handle inserted_native(cspark_pg_insert_plan(native_wire.c_str(),target_wire.c_str(),nullptr,&error),cspark_pg_plan_free);
            check(bool(inserted_native) && cspark_pg_field_count(inserted_native.get())==0,"native INSERT exposed result rows");
            const std::string wire=cspark_pg_plan_wire(inserted_native.get());const auto inserted_statement=decode_statement(wire);
            check(inserted_statement.insert_target && encode_native_query(inserted_statement.query)==native_wire && encode_statement(inserted_statement)==wire,"native INSERT statement changed source/target envelope");
            Handle decoded(cspark_pg_decode_plan(wire.c_str(),&error),cspark_pg_plan_free);check(bool(decoded) && !cspark_pg_field_count(decoded.get()),"native INSERT decode exposed source schema");
            Handle unversioned(cspark_pg_insert_plan(native_wire.c_str(),seed.c_str(),nullptr,&error),cspark_pg_plan_free);check(!unversioned,"native INSERT accepted nonfixed target");
            native_target.schema[0].type={TypeKind::BigInt};const auto incompatible=encode_source_binding(source_binding("native_orders",native_target));
            Handle mismatch(cspark_pg_insert_plan(native_wire.c_str(),incompatible.c_str(),nullptr,&error),cspark_pg_plan_free);check(!mismatch,"native INSERT accepted mismatched target type");
        }
        {
            CsparkPgExpr start{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},end{CSPARK_PG_INTEGER,5,0,0,0,"3",nullptr},step{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr};
            CsparkPgNativeGenerator generator{5,&start,&end,&step,0};CsparkPgField field{1,5,0,0,0,"v"};
            CsparkPgNativeInput input{};input.kind=2;input.fields=1;input.alias="s1";input.schema=&field;input.generator=&generator;
            CsparkPgNativeJoin leaf{};leaf.source=1;CsparkPgExpr column{CSPARK_PG_COLUMN,5,1,1,0,nullptr,nullptr};CsparkPgOutput output{"v",&column};
            CsparkPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&field;block.target=&output;
            CsparkPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle from(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(from),error.message);const std::string wire=cspark_pg_plan_wire(from.get());
            const auto plan=decode_native_query(wire);check(plan.native_query_version==22 && plan.native_blocks[0].inputs[0].generator && encode_native_query(plan)==wire,"native generator ABI/codec lost bounds");
            start.kind=CSPARK_PG_NULL;start.value=nullptr;Handle rebound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(rebound) && cspark_pg_native_signature(wire.c_str(),rebound.get(),&error),"generator NULL parameter changed signature");start.kind=CSPARK_PG_INTEGER;start.value="1";
            CsparkPgField ordinal_fields[]={{1,5,0,0,0,"v"},{2,0,0,0,0,"n"}};generator.ordinality=1;input.fields=2;input.schema=ordinal_fields;
            Handle ordinality(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(ordinality),error.message);generator.ordinality=0;input.fields=1;input.schema=&field;
            generator.type=6;Handle bad_type(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!bad_type,"floating generator ABI accepted");generator.type=5;
            const CsparkPgExpr *args[]={&start,&end};CsparkPgExpr arithmetic{CSPARK_PG_ARITHMETIC,5,0,0,2,"+",args};generator.start=&arithmetic;
            Handle bad_argument(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!bad_argument,"row/arithmetic generator domain widened silently");generator.start=&start;
            auto old=plan;old.native_query_version=21;bool rejected=false;try{encode_native_query(old);}catch(const std::exception &){rejected=true;}check(rejected,"generator leaked into old Query layout");
            CsparkPgNativeProjectSet set{generator,3};CsparkPgExpr generated{CSPARK_PG_SCALAR,5,0,1,0,"__cspark_native_series_value",nullptr};output.expression=&generated;block.inputs=0;block.input=nullptr;block.joins=block.join_root=0;block.join=nullptr;block.project_set=&set;
            Handle project(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(project),error.message);const auto project_wire=std::string(cspark_pg_plan_wire(project.get()));check(decode_native_query(project_wire).native_blocks[0].project_set->phase==NativeQueryProjectSetPhase::AfterOrder,"ProjectSet late phase lost");
            set.phase=2;Handle early(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(early) && !cspark_pg_native_signature(project_wire.c_str(),early.get(),&error),"ProjectSet phase changed cache signature silently");set.phase=4;Handle invalid_phase(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!invalid_phase,"invalid ProjectSet phase accepted");set.phase=3;
            const CsparkPgExpr *wrapped_args[]={&generated,&start};CsparkPgExpr wrapped{CSPARK_PG_ARITHMETIC,5,0,0,2,"+",wrapped_args};output.expression=&wrapped;
            Handle wrapped_value(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(wrapped_value),error.message);check(decode_native_query(cspark_pg_plan_wire(wrapped_value.get())).native_blocks[0].projections[0].expression->kind==ExpressionKind::Add,"wrapped single SRF lost scalar consumer");output.expression=&generated;
            block.project_set=nullptr;Handle unbound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!unbound,"unbound ProjectSet marker accepted");
            bool trailing=false;try{decode_native_query(wire+" trailing");}catch(const std::exception &){trailing=true;}check(trailing,"generator codec accepted trailing data");
        }
        // Terminal, grouping and outer-Join contracts use the production block ABI.
        CsparkPgOutput single_output{"id",&id};CsparkPgField single_schema{1,5,0,0,1,"id"};
        auto single_block=joined;single_block.inputs=1;single_block.joins=single_block.join_root=1;
        single_block.outputs=1;single_block.target=&single_output;single_block.schema=&single_schema;
        auto single=q;single.sources=1;single.native_block=&single_block;
        Handle single_plan(cspark_pg_adapt_native_query(&single,&error),cspark_pg_plan_free);check(bool(single_plan),error.message);
        const std::string single_wire=cspark_pg_plan_wire(single_plan.get());
        check(!cspark_pg_native_signature(single_wire.c_str(),native.get(),&error),"same source name hid Join signature change");
        CsparkPgOrder orders[]={{&id,1,1},{&right,0,0}};
        auto ordered_block=single_block;ordered_block.orders=1;ordered_block.order=orders;
        ordered_block.has_slice=ordered_block.has_limit=1;ordered_block.limit=7;ordered_block.offset=2;
        auto ordered=single;ordered.native_block=&ordered_block;
        Handle ordered_plan(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(bool(ordered_plan),error.message);
        const std::string ordered_wire=cspark_pg_plan_wire(ordered_plan.get());
        const auto ordered_value=decode_native_query(ordered_wire);const auto &terminal=ordered_value.native_blocks[0];
        check(terminal.order.size()==1 && terminal.order[0].descending && terminal.order[0].nulls_first && terminal.limit==7 && terminal.offset==2,"terminal metadata lost");
        ordered_block.with_ties=1;
        Handle tied_plan(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(bool(tied_plan),error.message);
        const auto tied_value=decode_native_query(cspark_pg_plan_wire(tied_plan.get()));
        check(tied_value.native_query_version==23 && tied_value.native_blocks[0].with_ties,"WITH TIES block did not select its wire version");
        ordered_block.with_ties=2;
        Handle invalid_ties(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(!invalid_ties,"invalid block WITH TIES marker accepted");
        ordered_block.with_ties=0;
        const auto saved_outputs=ordered_block.outputs;ordered_block.outputs=0;
        Handle missing_outputs(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(!missing_outputs,"empty root block outputs accepted");ordered_block.outputs=saved_outputs;
        ordered_block.has_limit=0;ordered_block.limit=ordered_block.offset=0;
        Handle unlimited(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(bool(unlimited) && cspark_pg_native_signature(ordered_wire.c_str(),unlimited.get(),&error),"NULL limit changed cached signature");
        orders[0].descending=0;Handle direction(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);
        check(bool(direction) && !cspark_pg_native_signature(ordered_wire.c_str(),direction.get(),&error),"order direction escaped signature");orders[0].descending=1;
        ordered_block.has_slice=0;ordered_block.offset=1;
        Handle no_slice(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(!no_slice,"slice without context accepted");
        ordered_block.has_slice=1;ordered_block.offset=UINT64_MAX;
        Handle oversized(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(!oversized,"oversized slice accepted");
        CsparkPgExpr count_reference{};count_reference.kind=CSPARK_PG_NATIVE_AGGREGATE;count_reference.type=0;count_reference.slot=1;
        CsparkPgNativeAggregate count{};count.function="count_star";count.type=0;
        CsparkPgOutput grouped_output[]={{"n",&count_reference},{"id",&id}};
        CsparkPgField grouped_schema[]={{1,0,0,0,1,"n"},{2,5,0,0,1,"id"}};
        const CsparkPgExpr *groups[]={&id};auto grouped_block=joined;grouped_block.aggregation=1;
        grouped_block.groups=1;grouped_block.group=groups;grouped_block.aggregates=1;grouped_block.aggregate=&count;
        grouped_block.target=grouped_output;grouped_block.schema=grouped_schema;
        auto grouped=q;grouped.native_block=&grouped_block;
        Handle grouped_plan(cspark_pg_adapt_native_query(&grouped,&error),cspark_pg_plan_free);check(bool(grouped_plan),error.message);
        const auto grouped_value=decode_native_query(cspark_pg_plan_wire(grouped_plan.get()));
        check(grouped_value.native_blocks[0].aggregation && grouped_value.native_blocks[0].groups.size()==1 && grouped_value.native_blocks[0].aggregates.size()==1,"grouped aggregate metadata lost");
        for(const auto kind:{1u,2u,3u}) {
            joined_nodes[2].kind=kind;
            Handle outer(cspark_pg_adapt_native_query(&q,&error),cspark_pg_plan_free);check(bool(outer),error.message);
            const std::string outer_wire=cspark_pg_plan_wire(outer.get());const auto outer_value=decode_native_query(outer_wire);
            check(outer_value.native_blocks[0].joins.back().kind==static_cast<NativeJoinKind>(kind) &&
                outer_value.native_blocks[0].projections[kind==1?1:0].expression->nullable &&
                outer_value.relational->relations[1].definition.schema==native_value.relational->relations[1].definition.schema,"outer Join identity/NULL extension lost");
            check(!cspark_pg_native_signature(native_wire.c_str(),outer.get(),&error),"outer Join changed cached INNER signature silently");
            const CsparkPgExpr *null_args[]={&right};CsparkPgExpr null_filter{CSPARK_PG_IS_NULL,2,0,0,1,nullptr,null_args};
            joined.filter=&null_filter;joined.orders=2;joined.order=orders;joined.has_slice=joined.has_limit=1;joined.limit=3;
            Handle filtered(cspark_pg_adapt_native_query(&q,&error),cspark_pg_plan_free);check(bool(filtered),error.message);
            const auto filtered_value=decode_native_query(cspark_pg_plan_wire(filtered.get()));const auto &block=filtered_value.native_blocks[0];
            check(block.joins.back().condition->kind==ExpressionKind::Compare && block.filter->kind==ExpressionKind::IsNull &&
                block.filter->children[0]->nullable && block.order.size()==2 && block.limit==3,"outer ON/WHERE/terminal contract lost");
            joined.filter=nullptr;joined.orders=0;joined.order=nullptr;joined.has_slice=joined.has_limit=0;joined.limit=0;
        }
        joined_nodes[2].kind=4;Handle unknown_join(cspark_pg_adapt_native_query(&q,&error),cspark_pg_plan_free);check(!unknown_join,"unknown Join accepted");joined_nodes[2].kind=0;
        auto retired=q;retired.native_blocks=0;retired.native_block=nullptr;
        Handle legacy(cspark_pg_adapt_native_query(&retired,&error),cspark_pg_plan_free);check(!legacy,"unscoped query accepted");
        right.slot=3;Handle invalid(cspark_pg_adapt_native_query(&q,&error),cspark_pg_plan_free);check(!invalid && !strcmp(error.sqlstate,"0A000"),"exception escaped ABI");
        Handle malformed(cspark_pg_binding("malformed",&error),cspark_pg_plan_free);check(!malformed,"malformed binding accepted");
        std::cout<<"PASS native PG adapter, stable slots, nullable schema, typed queries and exception boundary\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}
}
