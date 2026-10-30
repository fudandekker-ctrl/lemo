#include "pg_graph_fixture.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/protocol/write_result.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include <cstring>
#include <iostream>
#include <memory>
using namespace cspark;
void check(bool ok,const char *m){if(!ok)throw std::runtime_error(m);}
Expression semantic_marker(const BoundPlan &plan,const std::string &name){
    Expression result;for(auto node:plan.graph->operators.nodes)visit_bound_expressions(node,[&](Expression &e){
        std::function<void(const Expression &)> walk=[&](const Expression &v){if(v->kind==ExpressionKind::Scalar && v->name==name)result=v;for(const auto &child:v->children)walk(child);};walk(e);
    });return result;
}
using Handle=std::unique_ptr<void,decltype(&cspark_pg_plan_free)>;
int main(){
    try {
        Schema schema{{9,"id",{TypeKind::Integer},false},{42,"amount",{},true}};
        const auto seed=encode_source_binding(source_binding("orders",TableDefinition({},schema)));
        const char *bindings[]={seed.c_str(),seed.c_str()};const char *aliases[]={"left","right"};CsparkPgError error{};
        Handle binding(cspark_pg_binding(seed.c_str(),&error),cspark_pg_plan_free);CsparkPgField field;
        check(binding && cspark_pg_field(binding.get(),0,&field) && field.id==9,"stable source ID");
        CsparkPgExpr id{CSPARK_PG_COLUMN,5,1,1,0,nullptr,nullptr},amount{CSPARK_PG_COLUMN,0,1,2,0,nullptr,nullptr};
        CsparkPgExpr right{CSPARK_PG_COLUMN,5,2,1,0,nullptr,nullptr};
        CsparkPgOutput output[]{ {"id",&id},{"amount",&amount} };
        CsparkPgQuery q{1,2,0,bindings,aliases,nullptr,nullptr,nullptr,nullptr,output};
        uint32_t project_child=1;
        CsparkPgOperator project_ops[2]{};
        project_ops[0].id=1;project_ops[0].kind=CSPARK_PG_OP_INPUT;project_ops[0].source=1;
        project_ops[1].id=2;project_ops[1].kind=CSPARK_PG_OP_PROJECT;project_ops[1].children=1;project_ops[1].child_ids=&project_child;
        project_ops[1].outputs=2;project_ops[1].target=output;project_ops[1].final_output=1;
        CsparkPgGraph projection{1,2,2,bindings,aliases,project_ops};
        Handle projected(cspark_pg_adapt_graph(&projection,&error),cspark_pg_plan_free);check(bool(projected),error.message);
        auto plan=decode_bound_plan(cspark_pg_plan_wire(projected.get()));
        check(plan.graph && plan.graph->operators.nodes.back().expressions[1]->column_id==42,"PG slot to owned ID");
        TableDefinition target_table;target_table.schema=schema;target_table.snapshot=SourceSnapshot{"native-orders",3,"/tmp/native-snapshot",3};
        const auto target=encode_source_binding(source_binding("native_orders",target_table));
        Handle inserted(cspark_pg_insert_plan(cspark_pg_plan_wire(projected.get()),target.c_str(),&error),cspark_pg_plan_free);
        check(!inserted,"historical graph accepted by native INSERT");
        {
            CsparkPgExpr one{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},missing{CSPARK_PG_NULL,5,0,0,0,nullptr,nullptr};
            const CsparkPgExpr *cells[]={&one,&missing,&one};CsparkPgOutput field{"value",&missing};
            CsparkPgOperator literal{};literal.id=7;literal.kind=CSPARK_PG_OP_VALUES;literal.outputs=1;literal.target=&field;literal.value_rows=3;literal.values=cells;
            CsparkPgGraph graph{0,1,7,nullptr,nullptr,&literal};
            Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));
            check(decoded.graph->sources.empty() && decoded.graph->operators.version==52 && decoded.graph->operators.nodes[0].kind==LocalNodeKind::Values && decoded.graph->operators.nodes[0].expressions.size()==3,"zero-source VALUES descriptor");
            for(unsigned fault=0;fault<4;++fault){auto bad=literal;graph.operators=&bad;
                if(fault==0)bad.value_rows=0;else if(fault==1)bad.values=nullptr;else if(fault==2)bad.outputs=0;else bad.source=1;
                Handle rejected(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!rejected,"malformed VALUES descriptor admitted");
            }
        }
        for(bool empty:{false,true}){
            CsparkPgExpr value{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},missing{CSPARK_PG_NULL,5,0,0,0,nullptr,nullptr};
            const CsparkPgExpr *cells[]={&missing,&value,&value};CsparkPgOutput field{"value",&missing};
            CsparkPgOperator ops[4]{};ops[0].id=1;ops[0].kind=CSPARK_PG_OP_VALUES;ops[0].outputs=1;ops[0].target=&field;ops[0].value_rows=3;ops[0].values=cells;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_EMPTY;
            uint32_t producer[]={2},consumer[]={1};if(!empty){ops[1].kind=CSPARK_PG_OP_PROJECT;ops[1].children=1;ops[1].child_ids=consumer;}ops[2].id=3;ops[2].kind=CSPARK_PG_OP_EXISTS_SUBQUERY;ops[2].children=1;ops[2].child_ids=producer;ops[2].exec_param=17;
            CsparkPgExpr parameter{CSPARK_PG_EXEC_PARAM,2,0,17,0,nullptr,nullptr};CsparkPgOutput result{"present",&parameter};
            ops[3].id=4;ops[3].kind=CSPARK_PG_OP_PROJECT;ops[3].children=1;ops[3].child_ids=consumer;ops[3].outputs=1;ops[3].target=&result;
            CsparkPgGraph graph{0,4,4,nullptr,nullptr,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            CsparkPgField description{};check(cspark_pg_field(owned.get(),0,&description) && description.type==2 && !description.nullable,"EXISTS result must be BOOLEAN NOT NULL");
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));bool limited=false,counted=false;
            for(const auto &node:decoded.graph->operators.nodes){limited|=node.kind==LocalNodeKind::Limit && node.limit==1;counted|=node.kind==LocalNodeKind::Aggregate;}
            check(!limited && !counted && decoded.format_version==7 && decoded.graph->subqueries.size()==1 && decoded.graph->subqueries[0].kind==BoundSubqueryKind::Exists && decoded.graph->subqueries[0].parameters.empty(),"EXISTS was lowered in the translator instead of preserving its semantics");
            ops[2].children=0;Handle rejected(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!rejected,"invalid EXISTS producer accepted");
        }
        { // Blocking demand alone is compile metadata and requires v7.
            CsparkPgExpr one{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr};const CsparkPgExpr *cells[]={&one};CsparkPgOutput field{"v",&one};
            CsparkPgExpr column{CSPARK_PG_CHILD_COLUMN,5,0,1,0,nullptr,nullptr};CsparkPgOrder order{&column,0,0};uint32_t input[]={1};CsparkPgOperator ops[2]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_VALUES;ops[0].outputs=1;ops[0].target=&field;ops[0].value_rows=1;ops[0].values=cells;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_SORT;ops[1].children=1;ops[1].child_ids=input;ops[1].orders=1;ops[1].order=&order;ops[1].blocking_input=1;
            CsparkPgGraph graph{0,2,2,nullptr,nullptr,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));check(decoded.format_version==7 && decoded.graph->blocking_demands.size()==1 && !decoded.graph->blocking_demands[0].complete,"blocking-only metadata lost v7 or streaming proof");
        }
        { // Series bounds and set-producing projection remain raw semantics.
            CsparkPgExpr one{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},three{CSPARK_PG_INTEGER,5,0,0,0,"3",nullptr},no{CSPARK_PG_BOOLEAN,2,0,0,0,"f",nullptr};
            const CsparkPgExpr *arms[]={&no,&three,&one};CsparkPgExpr start{CSPARK_PG_CASE,5,0,0,3,nullptr,arms};CsparkPgOutput field{"v",&one};CsparkPgOperator series{};
            series.id=1;series.kind=CSPARK_PG_OP_INTEGER_SERIES;series.outputs=1;series.target=&field;series.series_start=&start;series.series_end=&three;series.series_step=&one;
            CsparkPgGraph graph{0,1,1,nullptr,nullptr,&series};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto raw=decode_bound_plan(cspark_pg_plan_wire(owned.get()));check(raw.format_version==7 && raw.graph->operators.nodes[0].expressions[0]->kind==ExpressionKind::Case,"translator folded series CASE bounds");
            const CsparkPgExpr *cells[]={&one};CsparkPgOperator ops[2]{};ops[0].id=1;ops[0].kind=CSPARK_PG_OP_VALUES;ops[0].outputs=1;ops[0].target=&field;ops[0].value_rows=1;ops[0].values=cells;
            CsparkPgExpr generated{CSPARK_PG_SERIES_OUTPUT,5,0,0,0,nullptr,nullptr};CsparkPgOutput output{"g",&generated};uint32_t input[]={1};ops[1].id=2;ops[1].kind=CSPARK_PG_OP_PROJECT_SET;ops[1].children=1;ops[1].child_ids=input;ops[1].outputs=1;ops[1].target=&output;ops[1].series_start=&one;ops[1].series_end=&three;ops[1].series_step=&one;
            graph.nodes=2;graph.result=2;graph.operators=ops;Handle projected(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(projected),error.message);
            const auto raw_project=decode_bound_plan(cspark_pg_plan_wire(projected.get()));check(raw_project.format_version==7 && raw_project.graph->project_sets.size()==1 && semantic_marker(raw_project,"__cspark_bound_series_value"),"ProjectSet lost owned generator semantics");
            for(const auto &node:raw_project.graph->operators.nodes)check(node.kind!=LocalNodeKind::IntegerSeries && node.kind!=LocalNodeKind::NestedLoopJoin,"translator lowered set projection into a generator Join");
        }
        { // PG prunes Append targets under COUNT(*); zero-width bags remain.
            CsparkPgExpr one{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr};const CsparkPgExpr *cells[]={&one,&one};CsparkPgOutput field{"ignored",&one};CsparkPgOperator ops[3]{};
            for(unsigned i=0;i<2;++i){ops[i].id=i+1;ops[i].kind=CSPARK_PG_OP_VALUES;ops[i].outputs=1;ops[i].target=&field;ops[i].value_rows=i?1:2;ops[i].values=cells;}
            uint32_t inputs[]={1,2};ops[2].id=3;ops[2].children=2;ops[2].child_ids=inputs;
            for(auto kind:{CSPARK_PG_OP_UNION_ALL,CSPARK_PG_OP_INTERSECT_ALL,CSPARK_PG_OP_EXCEPT_ALL}){
                ops[2].kind=kind;CsparkPgGraph graph{0,3,3,nullptr,nullptr,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
                const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));const auto &set=decoded.graph->operators.nodes.back();check(set.schema.size()==1 && !set.schema[0].nullable && set.children.size()==2,"zero-width set lost presence encoding");
                for(auto child:set.children){const LocalPlanNode *project=nullptr;for(const auto &n:decoded.graph->operators.nodes)if(n.id==child)project=&n;check(project && project->kind==LocalNodeKind::Project && project->expressions.size()==1 && project->expressions[0]->kind==ExpressionKind::Integer && project->expressions[0]->integer==1,"zero-width tuple gained branch target values");}
            }
        }
        { // Capture contracts preserve NUMERIC precision and scale from C.
            CsparkPgExpr typed{CSPARK_PG_NULL,1,0,0,0,nullptr,nullptr};typed.precision=18;typed.scale=2;
            CsparkPgExpr amount{CSPARK_PG_DECIMAL,1,0,0,0,"1.25",nullptr},position{CSPARK_PG_INTEGER,0,0,0,0,"1",nullptr};
            const CsparkPgExpr *parameter_args[]={&typed,&position};CsparkPgExpr parameter{CSPARK_PG_SCALAR,1,0,0,2,"__cspark_bound_parameter",parameter_args};
            CsparkPgOutput field{"price",&typed};const CsparkPgExpr *outer_cells[]={&amount},*inner_cells[]={&parameter};CsparkPgOperator ops[4]{};
            for(unsigned i=0;i<2;++i){ops[i].id=i+1;ops[i].kind=CSPARK_PG_OP_VALUES;ops[i].outputs=1;ops[i].target=&field;ops[i].value_rows=1;ops[i].values=i?inner_cells:outer_cells;}
            CsparkPgExpr binding{CSPARK_PG_CHILD_COLUMN,1,0,1,0,nullptr,nullptr};binding.precision=18;binding.scale=2;const CsparkPgExpr *bindings[]={&binding};uint32_t right[]={2},left[]={1};
            ops[2].id=3;ops[2].kind=CSPARK_PG_OP_CORRELATED_SCALAR;ops[2].children=1;ops[2].child_ids=right;ops[2].parameters=1;ops[2].parameter_args=bindings;ops[2].scope=2;ops[2].exec_param=17;
            CsparkPgExpr result{CSPARK_PG_EXEC_PARAM,1,0,17,0,nullptr,nullptr};CsparkPgOutput output{"result",&result};ops[3].id=4;ops[3].kind=CSPARK_PG_OP_PROJECT;ops[3].children=1;ops[3].child_ids=left;ops[3].outputs=1;ops[3].target=&output;
            CsparkPgGraph graph{0,4,4,nullptr,nullptr,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));check(decoded.graph->subqueries.size()==1 && decoded.graph->subqueries[0].parameters==std::vector<DataType>{{TypeKind::Decimal,18,2}},"capture NUMERIC typmod was widened or truncated");
        }
        // PG may simplify truth-only conjuncts to one-sided BOOLEANs.
        // Preserve the predicate; master selects the sided Mark representation.
        for(unsigned mode=0;mode<6;++mode){
            CsparkPgExpr one{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},missing{CSPARK_PG_NULL,5,0,0,0,nullptr,nullptr};
            const CsparkPgExpr *cells[]={&missing,&one};CsparkPgOutput field{"value",&missing};
            CsparkPgOperator ops[4]{};for(unsigned i=0;i<2;++i){ops[i].id=i+1;ops[i].kind=CSPARK_PG_OP_VALUES;ops[i].outputs=1;ops[i].target=&field;ops[i].value_rows=2;ops[i].values=cells;}
            CsparkPgExpr left_column{CSPARK_PG_CHILD_COLUMN,5,0,1,0,nullptr,nullptr},right_column{CSPARK_PG_SUBLINK_COLUMN,5,0,1,0,nullptr,nullptr};
            const CsparkPgExpr *left_args[]={&left_column},*right_args[]={&right_column};
            CsparkPgExpr left_null{CSPARK_PG_IS_NULL,2,0,0,1,nullptr,left_args},right_null{CSPARK_PG_IS_NULL,2,0,0,1,nullptr,right_args};
            const CsparkPgExpr *flipped_args[]={&right_column,&left_column},*mixed_args[]={&left_null,&right_null};
            CsparkPgExpr flipped{CSPARK_PG_COMPARE,2,0,0,2,"<",flipped_args},mixed{CSPARK_PG_OR,2,0,0,2,nullptr,mixed_args};
            const CsparkPgExpr *same_args[]={&right_null,&right_null};CsparkPgExpr same{CSPARK_PG_OR,2,0,0,2,nullptr,same_args};
            CsparkPgExpr absolute{CSPARK_PG_SCALAR,5,0,0,1,"abs",left_args};const CsparkPgExpr *absolute_args[]={&absolute};CsparkPgExpr unsafe{CSPARK_PG_IS_NULL,2,0,0,1,nullptr,absolute_args};
            const CsparkPgExpr *predicates[]={&right_null,&left_null,&flipped,&mixed,&same,&unsafe};
            uint32_t rhs[]={2},lhs[]={1};ops[2].id=3;ops[2].kind=CSPARK_PG_OP_MARK_SUBQUERY;ops[2].children=1;ops[2].child_ids=rhs;ops[2].exec_param=17;ops[2].mark_true_only=1;ops[2].predicate=predicates[mode];
            CsparkPgExpr parameter{CSPARK_PG_EXEC_PARAM,2,0,17,0,nullptr,nullptr};CsparkPgOutput output{"marked",&parameter};
            ops[3].id=4;ops[3].kind=CSPARK_PG_OP_PROJECT;ops[3].children=1;ops[3].child_ids=lhs;ops[3].outputs=1;ops[3].target=&output;
            CsparkPgGraph graph{0,4,4,nullptr,nullptr,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);
            check(bool(owned),error.message);const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));
            const auto mark=semantic_marker(decoded,"__cspark_bound_mark_true");
            check(mark && decoded.format_version==7 && decoded.graph->subqueries.size()==1 && decoded.graph->subqueries[0].kind==BoundSubqueryKind::TrueOnly,"truth-only owned predicate missing");
            for(const auto &node:decoded.graph->operators.nodes)check(node.kind!=LocalNodeKind::LeftMarkJoin,"translator selected a Mark Join");
            const auto predicate=mark->children[2];const auto expected=mode==2?ExpressionKind::Compare:(mode==3 || mode==4)?ExpressionKind::Or:ExpressionKind::IsNull;
            check(predicate->kind==expected,"translator changed predicate form");
            if(mode==2)check(predicate->name=="<" && predicate->children[0]->name=="__cspark_bound_mark_output" && predicate->children[1]->kind==ExpressionKind::Column,"translator flipped Mark comparison");
            if(mode==5)check(expression_requires_acceptance(predicate),"translator removed fallible predicate semantics");
        }
        { // A new projection's child slots must not reuse its input-slot map.
            CsparkPgExpr one{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},hundred{CSPARK_PG_INTEGER,5,0,0,0,"100",nullptr};
            const CsparkPgExpr *cells[]={&one,&hundred};CsparkPgOutput fields[]={{"key",&one},{"value",&hundred}};CsparkPgOperator ops[5]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_VALUES;ops[0].outputs=2;ops[0].target=fields;ops[0].value_rows=1;ops[0].values=cells;
            CsparkPgExpr first{CSPARK_PG_CHILD_COLUMN,5,0,1,0,nullptr,nullptr},second{CSPARK_PG_CHILD_COLUMN,5,0,2,0,nullptr,nullptr},rhs{CSPARK_PG_SUBLINK_COLUMN,5,0,1,0,nullptr,nullptr};
            uint32_t input[]={1};CsparkPgOutput reordered[]={{"value",&second},{"key",&first}};ops[1].id=2;ops[1].kind=CSPARK_PG_OP_PROJECT;ops[1].children=1;ops[1].child_ids=input;ops[1].outputs=2;ops[1].target=reordered;
            const CsparkPgExpr *right_cells[]={&hundred};CsparkPgOutput right_field{"candidate",&hundred};ops[2].id=3;ops[2].kind=CSPARK_PG_OP_VALUES;ops[2].outputs=1;ops[2].target=&right_field;ops[2].value_rows=1;ops[2].values=right_cells;
            const CsparkPgExpr *arguments[]={&first,&rhs};CsparkPgExpr predicate{CSPARK_PG_COMPARE,2,0,0,2,"=",arguments};uint32_t right[]={3},left[]={2};
            ops[3].id=4;ops[3].kind=CSPARK_PG_OP_MARK_SUBQUERY;ops[3].children=1;ops[3].child_ids=right;ops[3].exec_param=17;ops[3].mark_true_only=1;ops[3].predicate=&predicate;
            CsparkPgExpr parameter{CSPARK_PG_EXEC_PARAM,2,0,17,0,nullptr,nullptr};CsparkPgOutput output{"marked",&parameter};ops[4].id=5;ops[4].kind=CSPARK_PG_OP_PROJECT;ops[4].children=1;ops[4].child_ids=left;ops[4].outputs=1;ops[4].target=&output;
            CsparkPgGraph graph{0,5,5,nullptr,nullptr,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));const auto mark=semantic_marker(decoded,"__cspark_bound_mark_true");
            check(mark && mark->children[2]->kind==ExpressionKind::Compare,"reordered Mark predicate missing");
            const auto &result=decoded.graph->operators.nodes.back();const LocalPlanNode *consumer_input=nullptr;
            for(const auto &node:decoded.graph->operators.nodes)if(node.id==result.children[0])consumer_input=&node;
            check(consumer_input && mark->children[2]->children[0]->column_id==consumer_input->schema[0].id,"Mark reused a previous projection's input slot");
        }
        const CsparkPgExpr *sum_args[]={&amount};CsparkPgExpr sum{CSPARK_PG_AGGREGATE,1,0,0,1,"sum",sum_args};
        CsparkPgExpr count{CSPARK_PG_AGGREGATE,0,0,0,0,"count_star",nullptr};
        CsparkPgExpr literal{CSPARK_PG_INTEGER,5,0,0,0,"2",nullptr};const CsparkPgExpr *compare_args[]={&count,&literal};
        CsparkPgExpr having{CSPARK_PG_COMPARE,2,0,0,2,">",compare_args};
        CsparkPgOutput aggregates[]={{"key",&id},{"total",&sum},{"number",&count},{"duplicate_sum",&sum}};
        uint32_t aggregate_child=1;const CsparkPgExpr *groups[]={&id};
        CsparkPgOperator aggregate_ops[2]{};
        aggregate_ops[0].id=1;aggregate_ops[0].kind=CSPARK_PG_OP_INPUT;aggregate_ops[0].source=1;
        aggregate_ops[1].id=2;aggregate_ops[1].kind=CSPARK_PG_OP_AGGREGATE;aggregate_ops[1].children=1;aggregate_ops[1].child_ids=&aggregate_child;
        aggregate_ops[1].outputs=4;aggregate_ops[1].target=aggregates;aggregate_ops[1].groups=1;aggregate_ops[1].group=groups;
        aggregate_ops[1].predicate=&having;aggregate_ops[1].final_output=1;
        CsparkPgGraph aggregation{1,2,2,bindings,aliases,aggregate_ops};
        Handle aggregate(cspark_pg_adapt_graph(&aggregation,&error),cspark_pg_plan_free);check(bool(aggregate),error.message);
        auto aggregated=decode_bound_plan(cspark_pg_plan_wire(aggregate.get()));
        const LocalPlanNode *grouped=nullptr;
        for(const auto &node:aggregated.graph->operators.nodes)if(node.kind==LocalNodeKind::Aggregate)grouped=&node;
        check(aggregated.format_version==7 && grouped && grouped->aggregates.size()==2,"graph aggregate association/deduplication");
        check(aggregated.graph->operators.nodes[aggregated.graph->operators.nodes.size()-2].kind==LocalNodeKind::Filter,"HAVING filter lost");
        check(cspark_pg_field(aggregate.get(),1,&field) && field.type==1 && field.precision==38 && field.scale==0,"SUM adopted schema");
        {
            uint32_t child[]={1};CsparkPgExpr win{CSPARK_PG_WINDOW,1,1,0,1,"sum",sum_args};
            CsparkPgOutput targets[]={{"id",&id},{"total",&win},{"same_total",&win}};
            CsparkPgOperator ops[2]{};ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_WINDOW_AGGREGATE;ops[1].children=1;ops[1].child_ids=child;
            ops[1].outputs=3;ops[1].target=targets;ops[1].window_ref=1;
            CsparkPgGraph graph{1,2,2,bindings,aliases,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto window=decode_bound_plan(cspark_pg_plan_wire(owned.get()));const auto &g=window.graph->operators;
            check(g.version==7 && g.nodes[g.nodes.size()-2].kind==LocalNodeKind::WindowAggregate && g.nodes[g.nodes.size()-2].aggregates.size()==1,"window output association/deduplication");
            check(g.nodes.back().schema[1].type==DataType{TypeKind::Decimal,38,0},"window SUM result type");
            win.value="avg";Handle mean(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(mean),error.message);
            const auto average=decode_bound_plan(cspark_pg_plan_wire(mean.get()));
            check(average.graph->operators.version==8 && average.graph->operators.nodes.back().schema[1].type==DataType{TypeKind::Double} && average.graph->operators.nodes.back().schema[1].nullable,"window AVG type/NULL contract");
            CsparkPgOrder order{&id,1,1};ops[1].order=&order;ops[1].orders=1;ops[1].kind=CSPARK_PG_OP_WINDOW_ROWS;
            Handle running(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(running),error.message);
            auto cumulative=decode_bound_plan(cspark_pg_plan_wire(running.get()));check(cumulative.graph->operators.version==10 && cumulative.graph->operators.nodes[cumulative.graph->operators.nodes.size()-2].kind==LocalNodeKind::WindowRows,"cumulative frame lost");
            win.value="stddev_samp";ops[1].kind=CSPARK_PG_OP_WINDOW_RANGE;
            Handle deviation(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(deviation),error.message);
            auto stats=decode_bound_plan(cspark_pg_plan_wire(deviation.get()));check(stats.graph->operators.nodes.back().schema[1].type==DataType{TypeKind::Double},"window stddev type");
            ops[1].window_ref=2;Handle bad(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!bad,"window from a different scope accepted");
        }
        {
            uint32_t child[]={1};CsparkPgExpr rank{CSPARK_PG_WINDOW,0,1,0,0,"rank",nullptr};
            CsparkPgOutput targets[]={{"id",&id},{"rank",&rank},{"same_rank",&rank}};
            const CsparkPgExpr *args[]={&rank,&literal};CsparkPgExpr condition{CSPARK_PG_COMPARE,2,0,0,2,"<=",args};
            CsparkPgOrder order{&amount,1,1};CsparkPgOperator ops[2]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_WINDOW_RANK;ops[1].children=1;ops[1].child_ids=child;
            ops[1].outputs=3;ops[1].target=targets;ops[1].window_ref=1;ops[1].orders=1;ops[1].order=&order;ops[1].post_predicate=&condition;
            CsparkPgGraph graph{1,2,2,bindings,aliases,ops};Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));const auto &g=decoded.graph->operators;
            check(decoded.format_version==7 && g.version==18 && g.nodes[g.nodes.size()-2].kind==LocalNodeKind::Filter && g.nodes[g.nodes.size()-3].kind==LocalNodeKind::WindowAggregate && g.nodes[g.nodes.size()-3].window_rankings==std::vector<LocalNodeKind>{LocalNodeKind::WindowRank},"rank lost post-window filtering");
            check(g.nodes.back().schema[1].type==DataType{} && !g.nodes.back().schema[1].nullable,"rank result type/NULL");
            rank.value="dense_rank";Handle dense(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(dense),error.message);
            const auto family=decode_bound_plan(cspark_pg_plan_wire(dense.get()));check(family.format_version==7 && family.graph->operators.version==18 && family.graph->operators.nodes[family.graph->operators.nodes.size()-3].window_rankings==std::vector<LocalNodeKind>{LocalNodeKind::WindowDenseRank},"dense rank dispatch");
            rank.value="ntile";Handle bad(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!bad,"rank accepted another ranking function");
        }
        // Two references to one source stay distinct relations, with no physical paths.
        const CsparkPgExpr *join_args[]={&id,&right};CsparkPgExpr join{CSPARK_PG_COMPARE,2,0,0,2,"=",join_args};
        CsparkPgOutput joined_outputs[]={{"left_id",&id},{"right_id",&right}};
        q={2,2,0,bindings,aliases,&join,nullptr,nullptr,nullptr,joined_outputs};
        uint32_t join_children[]={1,2};CsparkPgOperator join_ops[3]{};
        join_ops[0].id=1;join_ops[0].kind=CSPARK_PG_OP_INPUT;join_ops[0].source=1;
        join_ops[1].id=2;join_ops[1].kind=CSPARK_PG_OP_INPUT;join_ops[1].source=2;
        join_ops[2].id=3;join_ops[2].kind=CSPARK_PG_OP_INNER_JOIN;join_ops[2].children=2;join_ops[2].child_ids=join_children;
        join_ops[2].predicate=&join;join_ops[2].outputs=2;join_ops[2].target=joined_outputs;join_ops[2].final_output=1;
        CsparkPgGraph join_graph{2,3,3,bindings,aliases,join_ops};
        Handle joined(cspark_pg_adapt_graph(&join_graph,&error),cspark_pg_plan_free);check(bool(joined),error.message);
        auto relational=decode_bound_plan(cspark_pg_plan_wire(joined.get()));
        check(relational.graph && relational.graph->sources.size()==2 && relational.graph->sources[0].id!=relational.graph->sources[1].id && relational.graph->sources[1].table=="orders","self Join identity");
        Handle native(cspark_pg_adapt_native_query(&q,&error),cspark_pg_plan_free);check(bool(native),error.message);
        const std::string native_wire=cspark_pg_plan_wire(native.get());
        check(native_wire.rfind("CSPARK_NATIVE_QUERY 2",0)==0,"native Query marker absent");
        const auto native_value=decode_bound_plan(native_wire);
        check(native_value.native_query && native_value.native_query_version==2 && encode_bound_plan(native_value)==native_wire &&
            native_value.relational->output_schema[0].type==schema[0].type,"native Query value roundtrip");
        check(cspark_pg_native_signature(native_wire.c_str(),native.get(),&error),"native signature rejected itself");
        { // Preserve the frontend's typed operator; native Binder selects the implementation.
            CsparkPgExpr seven{CSPARK_PG_INTEGER,0,0,0,0,"7",nullptr};
            const CsparkPgExpr *arguments[]={&amount,&seven};
            for(const auto &entry:std::vector<std::pair<const char *,ExpressionKind>>{
                {"*",ExpressionKind::Multiply},{"/",ExpressionKind::Divide},{"+",ExpressionKind::Add},{"-",ExpressionKind::Subtract}}) {
                CsparkPgExpr arithmetic{CSPARK_PG_ARITHMETIC,0,0,0,2,entry.first,arguments};
                CsparkPgOutput output{"arithmetic",&arithmetic};auto arithmetic_query=q;arithmetic_query.outputs=1;arithmetic_query.target=&output;
                Handle adapted(cspark_pg_adapt_native_query(&arithmetic_query,&error),cspark_pg_plan_free);check(bool(adapted),error.message);
                const auto decoded=decode_bound_plan(cspark_pg_plan_wire(adapted.get()));const auto &expression=decoded.relational->projections[0].expression;
                check(expression->kind==entry.second && expression->type==DataType{TypeKind::BigInt} && expression->children.size()==2,
                    "native arithmetic lost operator, public integer type or arguments");
                arithmetic.children=1;
                Handle unary(cspark_pg_adapt_native_query(&arithmetic_query,&error),cspark_pg_plan_free);
                check(bool(unary)==(entry.second==ExpressionKind::Add || entry.second==ExpressionKind::Subtract),"native arithmetic unary arity");
            }
        }
        // Typed frontend literals use the existing VARCHAR->CAST representation,
        // so no PG output format or new wire literal reaches the master binder.
        for(const auto &entry:std::vector<std::pair<uint32_t,const char *>>{
            {4,"2026-10-29"},{9,"00112233-4455-6677-8899-aabbccddeeff"},{10,"\\x00\\xff"},
            {11,"2026-10-29 12:34:56.123456"},{12,"24:00:00.000000"},{13,"2026-10-29 12:34:56.123456+00"}}) {
            CsparkPgExpr typed{};typed.kind=entry.first==4?CSPARK_PG_DATE:CSPARK_PG_TEXT;typed.type=entry.first;typed.value=entry.second;
            CsparkPgOutput output{"typed",&typed};auto literal_query=q;literal_query.outputs=1;literal_query.target=&output;
            Handle adapted(cspark_pg_adapt_native_query(&literal_query,&error),cspark_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(adapted.get()));const auto &expression=decoded.relational->projections[0].expression;
            check(expression->kind==ExpressionKind::Cast && unsigned(expression->type.kind)==entry.first &&
                expression->children[0]->kind==ExpressionKind::TextLiteral && expression->children[0]->type==DataType{TypeKind::Varchar} &&
                expression->children[0]->name==entry.second,"native typed literal lost explicit cast or canonical bytes");
            typed.kind=CSPARK_PG_NULL;typed.value=nullptr;
            Handle null_value(cspark_pg_adapt_native_query(&literal_query,&error),cspark_pg_plan_free);check(bool(null_value),error.message);
            check(cspark_pg_native_signature(cspark_pg_plan_wire(adapted.get()),null_value.get(),&error),"typed NULL changed native cached signature");
        }
        {
            CsparkPgExpr decimal{};decimal.kind=CSPARK_PG_DECIMAL;decimal.type=1;decimal.precision=18;decimal.scale=4;decimal.value="123.4500";
            CsparkPgOutput output{"decimal",&decimal};auto literal_query=q;literal_query.outputs=1;literal_query.target=&output;
            Handle adapted(cspark_pg_adapt_native_query(&literal_query,&error),cspark_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(adapted.get()));
            check(decoded.relational->projections[0].expression->type==DataType{TypeKind::Decimal,18,4},"native fixed DECIMAL literal type changed");
            const std::string cached=cspark_pg_plan_wire(adapted.get());decimal.kind=CSPARK_PG_NULL;decimal.value=nullptr;
            Handle null_value(cspark_pg_adapt_native_query(&literal_query,&error),cspark_pg_plan_free);check(bool(null_value) && cspark_pg_native_signature(cached.c_str(),null_value.get(),&error),"fixed DECIMAL NULL changed cached signature");
        }
        const char *three_bindings[]={bindings[0],bindings[1],bindings[0]},*three_aliases[]={"a","b","c"};
        auto third=id;third.relation=3;const CsparkPgExpr *third_args[]={&right,&third};
        CsparkPgExpr third_join{CSPARK_PG_COMPARE,2,0,0,2,"=",third_args};
        CsparkPgNativeJoin tree_nodes[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,1,&join},{3,0,0,0,nullptr},{0,3,4,3,&third_join}};
        auto tree=q;tree.sources=3;tree.bindings=three_bindings;tree.aliases=three_aliases;tree.join=nullptr;
        tree.native_joins=5;tree.native_join_root=5;tree.native_join=tree_nodes;
        Handle tree_plan(cspark_pg_adapt_native_query(&tree,&error),cspark_pg_plan_free);check(bool(tree_plan),error.message);
        const std::string tree_wire=cspark_pg_plan_wire(tree_plan.get());const auto tree_value=decode_bound_plan(tree_wire);
        check(tree_value.native_query_version==8 && tree_value.native_join_root==5 && tree_value.native_joins[2].kind==NativeJoinKind::Left &&
            tree_value.native_joins[4].kind==NativeJoinKind::Full && tree_value.relational->projections[0].expression->nullable && encode_bound_plan(tree_value)==tree_wire,"native multi Join tree identity/roundtrip");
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
            CsparkPgQuery compose{};compose.sources=1;compose.bindings=bindings;compose.aliases=aliases;compose.outputs=1;compose.native_blocks=2;compose.native_root=2;compose.native_block=blocks;
            Handle value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(value),error.message);const std::string wire=cspark_pg_plan_wire(value.get());
            check(decode_bound_plan(wire).native_blocks.size()==2 && cspark_pg_native_signature(wire.c_str(),value.get(),&error),"composition adapter identity/signature");
            auto binder_compose=compose;binder_compose.native_binder_types=1;
            Handle binder_value(cspark_pg_adapt_native_query(&binder_compose,&error),cspark_pg_plan_free);check(bool(binder_value),error.message);
            check(decode_bound_plan(cspark_pg_plan_wire(binder_value.get())).native_query_version==19 && !cspark_pg_native_signature(wire.c_str(),binder_value.get(),&error),"source-only Binder type ABI did not preserve the old version boundary");
            binder_compose.native_binder_types=2;Handle invalid_binder(cspark_pg_adapt_native_query(&binder_compose,&error),cspark_pg_plan_free);check(!invalid_binder,"invalid Binder type marker accepted");
            blocks[1].distinct=0;Handle changed(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(changed),error.message);check(!cspark_pg_native_signature(wire.c_str(),changed.get(),&error),"cached DISTINCT changed silently");
            CsparkPgNativeBlock set_blocks[3]{blocks[0],blocks[1],{}};
            set_blocks[1].distinct=0;set_blocks[2].left=1;set_blocks[2].right=2;set_blocks[2].outputs=1;set_blocks[2].schema=&output;
            auto set_compose=compose;set_compose.native_blocks=3;set_compose.native_root=3;set_compose.native_block=set_blocks;
            for(uint32_t kind=3;kind<=6;++kind) {
                set_blocks[2].kind=kind;Handle set_value(cspark_pg_adapt_native_query(&set_compose,&error),cspark_pg_plan_free);check(bool(set_value),error.message);
                const std::string set_wire=cspark_pg_plan_wire(set_value.get());const auto set_plan=decode_bound_plan(set_wire);
                check(set_plan.native_query_version==12 && unsigned(set_plan.native_blocks.back().kind)==kind && encode_bound_plan(set_plan)==set_wire,"native INTERSECT/EXCEPT ABI kind/version");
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
                const std::string aggregate_wire=cspark_pg_plan_wire(aggregate_value.get());const auto aggregate_plan=decode_bound_plan(aggregate_wire);
                check(aggregate_plan.native_query_version==13 && aggregate_plan.native_blocks[0].aggregates.size()==1 &&
                    aggregate_plan.native_blocks[0].aggregates[0].distinct && aggregate_plan.native_blocks[0].aggregates[0].filter &&
                    cspark_pg_native_signature(aggregate_wire.c_str(),aggregate_value.get(),&error),"native aggregate ABI/version/signature");
                {
                    const CsparkPgExpr *pair_args[]={&id,&id};aggregate.arguments=2;aggregate.argument=pair_args;
                    for(const auto &name:{"count","regr_count"}){aggregate.function=name;Handle compatible(cspark_pg_adapt_native_query(&aggregate_query,&error),cspark_pg_plan_free);check(bool(compatible),error.message);check(decode_bound_plan(cspark_pg_plan_wire(compatible.get())).native_query_version==16,"native compatible count ABI version");}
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
                Handle value(cspark_pg_adapt_native_query(&grouping_query,&error),cspark_pg_plan_free);check(bool(value),error.message);auto wire=std::string(cspark_pg_plan_wire(value.get()));auto plan=decode_bound_plan(wire);
                check(plan.native_query_version==14 && plan.native_blocks[0].grouping_sets==std::vector<std::vector<uint32_t>>{{0},{},{0}},"native grouping sets ABI/version");
                grouping_block.grouping_sets=0;Handle ordinary(cspark_pg_adapt_native_query(&grouping_query,&error),cspark_pg_plan_free);check(bool(ordinary),error.message);
                check(!cspark_pg_native_signature(wire.c_str(),ordinary.get(),&error),"cached grouping sets changed silently");
                grouping_block.filter=&grouping;Handle invalid(cspark_pg_adapt_native_query(&grouping_query,&error),cspark_pg_plan_free);check(!invalid,"GROUPING accepted in WHERE");
            }
            CsparkPgNativeWindow rank{};rank.function="row_number";rank.type=0;rank.start=0;rank.end=2;
            CsparkPgExpr reference{CSPARK_PG_WINDOW,0,0,1,0,nullptr,nullptr};CsparkPgOutput rank_target{"__pg_col_1",&reference};CsparkPgField rank_output{1,0,0,0,0,"__pg_col_1"};
            blocks[1].windows=1;blocks[1].window=&rank;blocks[1].target=&rank_target;blocks[1].schema=&rank_output;
            Handle window_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(window_value),error.message);
            const std::string window_wire=cspark_pg_plan_wire(window_value.get());check(decode_bound_plan(window_wire).native_query_version==10 && cspark_pg_native_signature(window_wire.c_str(),window_value.get(),&error),"native window ABI/signature");
            rank.function="dense_rank";Handle changed_window(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(changed_window),error.message);check(!cspark_pg_native_signature(window_wire.c_str(),changed_window.get(),&error),"cached window kind changed silently");
            rank.function="count_star";rank.start=1;rank.start_offset=2;Handle frame_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(frame_value),error.message);const std::string frame_wire=cspark_pg_plan_wire(frame_value.get());rank.start_offset=4;
            Handle changed_offset(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(changed_offset) && cspark_pg_native_signature(frame_wire.c_str(),changed_offset.get(),&error),"frame parameter value changed structural signature");
            CsparkPgOrder window_order{&id,0,0};rank.orders=1;rank.order=&window_order;rank.frame_unit=2;rank.exclusion=3;
            Handle groups_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(groups_value),error.message);
            const std::string groups_wire=cspark_pg_plan_wire(groups_value.get());check(decode_bound_plan(groups_wire).native_query_version==11,"extended window ABI version");
            rank.start_offset=8;Handle groups_rebound(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(groups_rebound) && cspark_pg_native_signature(groups_wire.c_str(),groups_rebound.get(),&error),"GROUPS parameter changed structural signature");
            rank.exclusion=2;Handle groups_exclusion(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(groups_exclusion) && !cspark_pg_native_signature(groups_wire.c_str(),groups_exclusion.get(),&error),"EXCLUDE changed cached signature silently");
            rank.frame_unit=1;rank.start=0;rank.start_offset=0;Handle range_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(range_value),error.message);
            rank.function="percent_rank";rank.type=6;reference.type=6;rank_output.type=6;rank.frame_unit=0;rank.exclusion=0;
            Handle fractional_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(fractional_value),error.message);check(decode_bound_plan(cspark_pg_plan_wire(fractional_value.get())).native_query_version==11,"fractional ranking ABI version");
            {
                rank.function="lag";rank.type=0;reference.type=0;rank_output.type=0;const CsparkPgExpr *args[]={&id,&id,&id};rank.arguments=3;rank.argument=args;
                Handle lag_value(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(lag_value),error.message);
                const auto lag_wire=std::string(cspark_pg_plan_wire(lag_value.get()));check(decode_bound_plan(lag_wire).native_query_version==15,"value window ABI version");
                rank.function="count";rank.arguments=1;const CsparkPgExpr *condition_args[]={&id};CsparkPgExpr condition{CSPARK_PG_IS_NOT_NULL,2,0,0,1,nullptr,condition_args};rank.filter=&condition;
                Handle filtered(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(filtered),error.message);const auto filter_wire=std::string(cspark_pg_plan_wire(filtered.get()));check(decode_bound_plan(filter_wire).native_blocks[1].windows[0].filter!=nullptr,"window FILTER missing");
                rank.filter=nullptr;Handle unfiltered(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(unfiltered) && !cspark_pg_native_signature(filter_wire.c_str(),unfiltered.get(),&error),"window FILTER signature changed silently");
                rank.arguments=2;rank.argument=args;rank.filter=&condition;
                for(const auto &name:{"count","regr_count"}){rank.function=name;Handle compatible(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(compatible),error.message);check(decode_bound_plan(cspark_pg_plan_wire(compatible.get())).native_query_version==16,"native compatible window count ABI version");}
                rank.function="row_number";rank.arguments=0;rank.filter=&condition;Handle invalid_filter(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(!invalid_filter,"ranking FILTER accepted");rank.filter=nullptr;
            }
            {
                rank.function="count_star";rank.type=0;reference.type=0;rank_output.type=0;rank.arguments=0;rank.argument=nullptr;rank.frame_unit=1;rank.start=1;rank.end=2;rank.start_offset=0;
                CsparkPgExpr lexeme{CSPARK_PG_TEXT,3,0,0,0,"",nullptr};const CsparkPgExpr *lexeme_args[]={&lexeme};CsparkPgExpr numeric{CSPARK_PG_SCALAR,1,0,0,1,"__cspark_native_range_numeric",lexeme_args};numeric.precision=38;rank.start_expression=&numeric;
                Handle range_template(cspark_pg_adapt_native_query(&compose,&error),cspark_pg_plan_free);check(bool(range_template),error.message);const auto range_wire=std::string(cspark_pg_plan_wire(range_template.get()));check(decode_bound_plan(range_wire).native_query_version==17,"typed RANGE ABI version");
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
            CsparkPgQuery query{};query.outputs=1;query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle analysis(cspark_pg_adapt_native_analysis(&query,&analysis_error),cspark_pg_plan_free);check(bool(analysis),analysis_error.message);const auto wire=std::string(cspark_pg_plan_wire(analysis.get()));check(decode_native_analysis(wire).query.native_analysis_only && cspark_pg_field_count(analysis.get())==0,"analysis handle is not isolated");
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
                CsparkPgQuery query{};query.sources=1;query.bindings=sources;query.aliases=aliases;
                query.outputs=1;query.native_blocks=query.native_root=1;query.native_block=&block;query.native_binder_types=1;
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
            CsparkPgQuery query{};query.outputs=1;query.native_blocks=query.native_root=1;query.native_block=&block;query.native_relations=1;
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
            CsparkPgQuery query{};query.outputs=1;query.native_blocks=query.native_root=2;query.native_block=blocks;
            Handle scalar(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(scalar),error.message);
            const auto plan=decode_bound_plan(cspark_pg_plan_wire(scalar.get()));check(plan.native_query_version==20 && plan.native_blocks[0].parent==2 && plan.native_blocks[1].subqueries.size()==1,"native lexical scalar ABI/codec");
            TableDefinition scoped_target;scoped_target.schema=statement_query_schema(plan);scoped_target.snapshot=target_table.snapshot;
            const auto scoped_binding=encode_source_binding(source_binding("native_orders",scoped_target));
            Handle scoped_insert(cspark_pg_insert_plan(cspark_pg_plan_wire(scalar.get()),scoped_binding.c_str(),&error),cspark_pg_plan_free);check(bool(scoped_insert),error.message);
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
        CsparkPgOutput expressions[]={{"sum",&add},{"id",&id}};auto extended=q;extended.target=expressions;
        Handle expression_plan(cspark_pg_adapt_native_query(&extended,&error),cspark_pg_plan_free);check(bool(expression_plan),error.message);
        check(decode_bound_plan(cspark_pg_plan_wire(expression_plan.get())).relational->projections[0].expression->kind==ExpressionKind::Add,"native expression projection missing");
        check(!cspark_pg_native_signature(native_wire.c_str(),expression_plan.get(),&error),"native Describe signature changed silently");
        {
            TableDefinition native_target=target_table;native_target.schema=statement_query_schema(native_value);
            const auto target_wire=encode_source_binding(source_binding("native_orders",native_target));
            Handle inserted_native(cspark_pg_insert_plan(native_wire.c_str(),target_wire.c_str(),&error),cspark_pg_plan_free);
            check(bool(inserted_native) && cspark_pg_field_count(inserted_native.get())==0,"native INSERT exposed result rows");
            const std::string wire=cspark_pg_plan_wire(inserted_native.get());const auto inserted_statement=decode_statement(wire);
            check(inserted_statement.query.native_query && inserted_statement.insert_target && encode_bound_plan(inserted_statement.query)==native_wire && encode_statement(inserted_statement)==wire,"native INSERT statement changed source/target envelope");
            Handle decoded(cspark_pg_decode_plan(wire.c_str(),&error),cspark_pg_plan_free);check(bool(decoded) && !cspark_pg_field_count(decoded.get()),"native INSERT decode exposed source schema");
            Handle unversioned(cspark_pg_insert_plan(native_wire.c_str(),seed.c_str(),&error),cspark_pg_plan_free);check(!unversioned,"native INSERT accepted nonfixed target");
            native_target.schema[0].type={TypeKind::BigInt};const auto incompatible=encode_source_binding(source_binding("native_orders",native_target));
            Handle mismatch(cspark_pg_insert_plan(native_wire.c_str(),incompatible.c_str(),&error),cspark_pg_plan_free);check(!mismatch,"native INSERT accepted mismatched target type");
        }
        {
            CsparkPgExpr start{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr},end{CSPARK_PG_INTEGER,5,0,0,0,"3",nullptr},step{CSPARK_PG_INTEGER,5,0,0,0,"1",nullptr};
            CsparkPgNativeGenerator generator{5,&start,&end,&step,0};CsparkPgField field{1,5,0,0,0,"v"};
            CsparkPgNativeInput input{};input.kind=2;input.fields=1;input.alias="s1";input.schema=&field;input.generator=&generator;
            CsparkPgNativeJoin leaf{};leaf.source=1;CsparkPgExpr column{CSPARK_PG_COLUMN,5,1,1,0,nullptr,nullptr};CsparkPgOutput output{"v",&column};
            CsparkPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&field;block.target=&output;
            CsparkPgQuery query{};query.outputs=1;query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle from(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(from),error.message);const std::string wire=cspark_pg_plan_wire(from.get());
            const auto plan=decode_bound_plan(wire);check(plan.native_query_version==22 && plan.native_blocks[0].inputs[0].generator && encode_bound_plan(plan)==wire,"native generator ABI/codec lost bounds");
            start.kind=CSPARK_PG_NULL;start.value=nullptr;Handle rebound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(rebound) && cspark_pg_native_signature(wire.c_str(),rebound.get(),&error),"generator NULL parameter changed signature");start.kind=CSPARK_PG_INTEGER;start.value="1";
            CsparkPgField ordinal_fields[]={{1,5,0,0,0,"v"},{2,0,0,0,0,"n"}};generator.ordinality=1;input.fields=2;input.schema=ordinal_fields;
            Handle ordinality(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(ordinality),error.message);generator.ordinality=0;input.fields=1;input.schema=&field;
            generator.type=6;Handle bad_type(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!bad_type,"floating generator ABI accepted");generator.type=5;
            const CsparkPgExpr *args[]={&start,&end};CsparkPgExpr arithmetic{CSPARK_PG_ARITHMETIC,5,0,0,2,"+",args};generator.start=&arithmetic;
            Handle bad_argument(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!bad_argument,"row/arithmetic generator domain widened silently");generator.start=&start;
            auto old=plan;old.native_query_version=21;bool rejected=false;try{encode_bound_plan(old);}catch(const std::exception &){rejected=true;}check(rejected,"generator leaked into old Query layout");
            CsparkPgNativeProjectSet set{generator,3};CsparkPgExpr generated{CSPARK_PG_SCALAR,5,0,1,0,"__cspark_native_series_value",nullptr};output.expression=&generated;block.inputs=0;block.input=nullptr;block.joins=block.join_root=0;block.join=nullptr;block.project_set=&set;
            Handle project(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(project),error.message);const auto project_wire=std::string(cspark_pg_plan_wire(project.get()));check(decode_bound_plan(project_wire).native_blocks[0].project_set->phase==NativeQueryProjectSetPhase::AfterOrder,"ProjectSet late phase lost");
            set.phase=2;Handle early(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(early) && !cspark_pg_native_signature(project_wire.c_str(),early.get(),&error),"ProjectSet phase changed cache signature silently");set.phase=4;Handle invalid_phase(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!invalid_phase,"invalid ProjectSet phase accepted");set.phase=3;
            const CsparkPgExpr *wrapped_args[]={&generated,&start};CsparkPgExpr wrapped{CSPARK_PG_ARITHMETIC,5,0,0,2,"+",wrapped_args};output.expression=&wrapped;
            Handle wrapped_value(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(bool(wrapped_value),error.message);check(decode_bound_plan(cspark_pg_plan_wire(wrapped_value.get())).native_blocks[0].projections[0].expression->kind==ExpressionKind::Add,"wrapped single SRF lost scalar consumer");output.expression=&generated;
            block.project_set=nullptr;Handle unbound(cspark_pg_adapt_native_query(&query,&error),cspark_pg_plan_free);check(!unbound,"unbound ProjectSet marker accepted");
            bool trailing=false;try{decode_bound_plan(wire+" trailing");}catch(const std::exception &){trailing=true;}check(trailing,"generator codec accepted trailing data");
        }
        auto grouped=q;grouped.aggregation=1;
        const CsparkPgExpr *group_args[]={&id};grouped.native_groups=1;grouped.native_group=group_args;
        CsparkPgExpr native_count{CSPARK_PG_AGGREGATE,0,0,0,0,"count_star",nullptr};
        CsparkPgOutput aggregate_outputs[]={{"n",&native_count},{"id",&id}};grouped.target=aggregate_outputs;
        Handle grouped_plan(cspark_pg_adapt_native_query(&grouped,&error),cspark_pg_plan_free);check(bool(grouped_plan),error.message);
        const auto grouped_value=decode_bound_plan(cspark_pg_plan_wire(grouped_plan.get()));
        check(grouped_value.native_query_version==3 && grouped_value.native_aggregation && grouped_value.native_groups.size()==1,"native aggregation metadata");
        CsparkPgOutput single_outputs[]={{"left_id",&id}};
        auto single=q;single.sources=1;single.outputs=1;single.join=nullptr;single.target=single_outputs;
        Handle single_plan(cspark_pg_adapt_native_query(&single,&error),cspark_pg_plan_free);check(bool(single_plan),error.message);
        const std::string single_wire=cspark_pg_plan_wire(single_plan.get());
        const auto single_value=decode_bound_plan(single_wire);
        check(single_wire.rfind("CSPARK_NATIVE_QUERY 4",0)==0 && single_value.relational->relations.size()==1 &&
            !single_value.relational->join_condition && encode_bound_plan(single_value)==single_wire,"single native Query roundtrip");
        check(cspark_pg_native_signature(single_wire.c_str(),single_plan.get(),&error),"single native signature rejected itself");
        auto same_output=q;same_output.outputs=1;same_output.target=single_outputs;
        Handle same_schema_join(cspark_pg_adapt_native_query(&same_output,&error),cspark_pg_plan_free);check(bool(same_schema_join),error.message);
        check(!cspark_pg_native_signature(single_wire.c_str(),same_schema_join.get(),&error),"same output hid native source/Join signature change");
        auto wrong_single=single;wrong_single.join=&join;
        Handle unexpected_join(cspark_pg_adapt_native_query(&wrong_single,&error),cspark_pg_plan_free);check(!unexpected_join,"single source accepted Join");
        wrong_single=single;wrong_single.sources=2;
        Handle missing_join(cspark_pg_adapt_native_query(&wrong_single,&error),cspark_pg_plan_free);check(!missing_join,"two sources accepted missing Join");
        CsparkPgOutput single_count[]={{"n",&native_count}};
        auto single_aggregate=single;single_aggregate.aggregation=1;single_aggregate.target=single_count;
        Handle single_global(cspark_pg_adapt_native_query(&single_aggregate,&error),cspark_pg_plan_free);check(bool(single_global),error.message);
        const auto single_global_value=decode_bound_plan(cspark_pg_plan_wire(single_global.get()));
        check(single_global_value.native_query_version==4 && single_global_value.native_aggregation && single_global_value.native_groups.empty(),"single native global aggregate metadata");
        CsparkPgOrder native_orders[]={{&id,1,1},{&right,0,0}};
        auto ordered=single;ordered.native_orders=1;ordered.native_order=native_orders;
        ordered.native_has_slice=1;ordered.native_has_limit=1;ordered.native_limit=7;ordered.native_offset=2;
        Handle ordered_plan(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(bool(ordered_plan),error.message);
        const std::string ordered_wire=cspark_pg_plan_wire(ordered_plan.get());
        const auto ordered_value=decode_bound_plan(ordered_wire);
        check(ordered_value.native_query_version==5 && ordered_value.native_order.size()==1 && ordered_value.native_order[0].descending &&
            ordered_value.native_order[0].nulls_first && ordered_value.native_has_slice && ordered_value.native_limit==7 && ordered_value.native_offset==2 &&
            encode_bound_plan(ordered_value)==ordered_wire,"native terminal value roundtrip");
        auto rebound=ordered;rebound.native_has_limit=0;rebound.native_limit=0;rebound.native_offset=0;
        Handle unlimited(cspark_pg_adapt_native_query(&rebound,&error),cspark_pg_plan_free);check(bool(unlimited),error.message);
        check(cspark_pg_native_signature(ordered_wire.c_str(),unlimited.get(),&error),"NULL bound changed cached native terminal signature");
        native_orders[0].descending=0;
        Handle direction(cspark_pg_adapt_native_query(&ordered,&error),cspark_pg_plan_free);check(bool(direction),error.message);
        check(!cspark_pg_native_signature(ordered_wire.c_str(),direction.get(),&error),"ordering direction escaped cached signature");
        native_orders[0].descending=1;
        auto ordered_join=q;ordered_join.native_orders=2;ordered_join.native_order=native_orders;
        Handle join_order(cspark_pg_adapt_native_query(&ordered_join,&error),cspark_pg_plan_free);check(bool(join_order),error.message);
        check(decode_bound_plan(cspark_pg_plan_wire(join_order.get())).native_query_version==5,"ordered Join did not select native v5");
        auto left_join=q;left_join.native_join_kind=1;
        Handle left_plan(cspark_pg_adapt_native_query(&left_join,&error),cspark_pg_plan_free);check(bool(left_plan),error.message);
        const std::string left_wire=cspark_pg_plan_wire(left_plan.get());const auto left_value=decode_bound_plan(left_wire);
        check(left_wire.rfind("CSPARK_NATIVE_QUERY 6",0)==0 && left_value.native_join_kind==NativeJoinKind::Left &&
            left_value.relational->projections[1].expression->nullable &&
            left_value.relational->relations[1].definition.schema==native_value.relational->relations[1].definition.schema &&
            encode_bound_plan(left_value)==left_wire,"native LEFT Join identity/nullability/roundtrip");
        check(cspark_pg_native_signature(left_wire.c_str(),left_plan.get(),&error),"native LEFT signature rejected itself");
        check(!cspark_pg_native_signature(native_wire.c_str(),left_plan.get(),&error),"LEFT Join changed cached INNER semantics");
        const CsparkPgExpr *right_null_args[]={&right};CsparkPgExpr right_null{CSPARK_PG_IS_NULL,2,0,0,1,nullptr,right_null_args};
        left_join.filter=&right_null;
        Handle left_filtered(cspark_pg_adapt_native_query(&left_join,&error),cspark_pg_plan_free);check(bool(left_filtered),error.message);
        const auto left_filtered_value=decode_bound_plan(cspark_pg_plan_wire(left_filtered.get()));
        check(left_filtered_value.relational->join_condition->kind==ExpressionKind::Compare &&
            left_filtered_value.relational->filter->kind==ExpressionKind::IsNull &&
            left_filtered_value.relational->filter->children[0]->nullable,"LEFT ON and post-join WHERE were merged or lost NULL extension");
        left_join.native_orders=2;left_join.native_order=native_orders;left_join.native_has_slice=1;
        left_join.native_has_limit=1;left_join.native_limit=3;left_join.native_offset=1;
        Handle left_ordered(cspark_pg_adapt_native_query(&left_join,&error),cspark_pg_plan_free);check(bool(left_ordered),error.message);
        const auto left_ordered_value=decode_bound_plan(cspark_pg_plan_wire(left_ordered.get()));
        check(left_ordered_value.native_query_version==6 && left_ordered_value.native_order.size()==2 &&
            left_ordered_value.native_limit==3,"native LEFT terminal fields");
        for(const auto kind:{2u,3u}) {
            auto outer=q;outer.native_join_kind=kind;
            Handle outer_plan(cspark_pg_adapt_native_query(&outer,&error),cspark_pg_plan_free);check(bool(outer_plan),error.message);
            const std::string outer_wire=cspark_pg_plan_wire(outer_plan.get());const auto outer_value=decode_bound_plan(outer_wire);
            check(outer_wire.rfind("CSPARK_NATIVE_QUERY 7",0)==0 &&
                outer_value.native_join_kind==(kind==2?NativeJoinKind::Right:NativeJoinKind::Full) &&
                outer_value.relational->projections[0].expression->nullable &&
                outer_value.relational->relations[0].definition.schema==native_value.relational->relations[0].definition.schema &&
                outer_value.relational->relations[1].definition.schema==native_value.relational->relations[1].definition.schema &&
                encode_bound_plan(outer_value)==outer_wire,"native RIGHT/FULL identity/nullability/roundtrip");
            if(kind==3) {
                check(outer_value.relational->projections[1].expression->nullable,"FULL right output lost NULL extension");
                auto right_spec=q;right_spec.native_join_kind=2;
                Handle right_plan(cspark_pg_adapt_native_query(&right_spec,&error),cspark_pg_plan_free);check(bool(right_plan),error.message);
                check(!cspark_pg_native_signature(outer_wire.c_str(),right_plan.get(),&error),"RIGHT changed cached FULL semantics with same value version");
            }
            check(cspark_pg_native_signature(outer_wire.c_str(),outer_plan.get(),&error),"outer signature rejected itself");
            check(!cspark_pg_native_signature(left_wire.c_str(),outer_plan.get(),&error),"outer Join changed cached LEFT semantics");
            outer.native_orders=2;outer.native_order=native_orders;outer.native_has_slice=1;outer.native_has_limit=1;outer.native_limit=3;
            outer.filter=&right_null;
            Handle outer_ordered(cspark_pg_adapt_native_query(&outer,&error),cspark_pg_plan_free);check(bool(outer_ordered),error.message);
            const auto terminal_outer=decode_bound_plan(cspark_pg_plan_wire(outer_ordered.get()));
            check(terminal_outer.native_query_version==7 && terminal_outer.native_order.size()==2 && terminal_outer.native_limit==3 &&
                terminal_outer.relational->join_condition->kind==ExpressionKind::Compare &&
                terminal_outer.relational->filter->kind==ExpressionKind::IsNull,"outer ON/WHERE or terminal metadata lost");
        }
        auto bad_outer=single;bad_outer.native_join_kind=2;
        Handle single_right(cspark_pg_adapt_native_query(&bad_outer,&error),cspark_pg_plan_free);check(!single_right,"single source RIGHT accepted");
        left_join=single;left_join.native_join_kind=1;
        Handle left_single(cspark_pg_adapt_native_query(&left_join,&error),cspark_pg_plan_free);check(!left_single,"single native source accepted LEFT Join");
        left_join=q;left_join.native_join_kind=4;
        Handle unknown_join(cspark_pg_adapt_native_query(&left_join,&error),cspark_pg_plan_free);check(!unknown_join,"unknown native Join kind accepted");
        auto bad_slice=ordered;bad_slice.native_has_slice=0;
        Handle no_slice(cspark_pg_adapt_native_query(&bad_slice,&error),cspark_pg_plan_free);check(!no_slice,"slice value without context accepted");
        bad_slice=ordered;bad_slice.native_offset=UINT64_MAX;
        Handle oversized_slice(cspark_pg_adapt_native_query(&bad_slice,&error),cspark_pg_plan_free);check(!oversized_slice,"oversized native slice accepted");
        native_count.value="count_distinct";
        Handle distinct_native(cspark_pg_adapt_native_query(&grouped,&error),cspark_pg_plan_free);check(!distinct_native,"native DISTINCT accepted");
        right.slot=3;Handle invalid(cspark_pg_adapt_graph(&join_graph,&error),cspark_pg_plan_free);check(!invalid && !strcmp(error.sqlstate,"0A000"),"exception escaped ABI");
        Handle malformed(cspark_pg_binding("malformed",&error),cspark_pg_plan_free);check(!malformed,"malformed binding accepted");
        {
            uint32_t child1=1,child2=2;
            CsparkPgOperator ops[3]{};ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_SHARED_ROOT;ops[1].children=1;ops[1].child_ids=&child1;
            ops[2].id=3;ops[2].kind=CSPARK_PG_OP_PROJECT;ops[2].children=1;ops[2].child_ids=&child2;ops[2].outputs=2;ops[2].target=output;ops[2].final_output=1;
            CsparkPgGraph graph{1,3,3,bindings,aliases,ops};
            Handle shared(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(shared),error.message);
            auto wire=std::string(cspark_pg_plan_wire(shared.get()));auto bound=decode_bound_plan(wire);
            check(bound.format_version==5 && bound.graph->shared_roots.size()==1 && encode_bound_plan(bound)==wire,"shared marker did not become v5 metadata");
            for(unsigned fault=0;fault<3;++fault){auto saved=ops[1];
                if(fault==0)ops[1].children=0;else if(fault==1)ops[1].outputs=1;else ops[1].exec_param=1;
                Handle bad(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!bad && !strcmp(error.sqlstate,"0A000"),"invalid shared marker escaped ABI validation");ops[1]=saved;
            }
        }
        {
            uint32_t child1=1,child2=2,child3=3;
            CsparkPgOperator ops[4]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;ops[0].outputs=2;ops[0].target=output;
            CsparkPgOrder order{&amount,1,1};
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_SORT;ops[1].children=1;ops[1].child_ids=&child1;ops[1].orders=1;ops[1].order=&order;
            ops[2].id=3;ops[2].kind=CSPARK_PG_OP_LIMIT;ops[2].children=1;ops[2].child_ids=&child2;ops[2].has_limit=1;ops[2].limit=0;ops[2].offset=2;
            ops[3].id=4;ops[3].kind=CSPARK_PG_OP_PROJECT;ops[3].children=1;ops[3].child_ids=&child3;ops[3].outputs=2;ops[3].target=output;ops[3].final_output=1;
            CsparkPgGraph graph{1,4,4,bindings,aliases,ops};
            Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            auto wire=std::string(cspark_pg_plan_wire(owned.get()));auto decoded=decode_bound_plan(wire);
            check(decoded.graph && decoded.graph->sources[0].definition.schema==schema,"graph source Schema changed");
            check(encode_bound_plan(decoded)==wire,"operator graph wire roundtrip");
            Handle replay(cspark_pg_decode_plan(wire.c_str(),&error),cspark_pg_plan_free);
            check(bool(replay) && std::string(cspark_pg_plan_wire(replay.get()))==wire &&
                cspark_pg_field_count(replay.get())==cspark_pg_field_count(owned.get()),
                "retained graph differs from canonical decode ABI");
            CsparkPgOutput duplicate_outputs[]={{"same",output[0].expression},{"same",output[1].expression},{"__result_f2",output[0].expression}};
            ops[3].outputs=3;ops[3].target=duplicate_outputs;
            Handle duplicate(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(duplicate),error.message);
            check(std::string(cspark_pg_plan_wire(owned.get()))==wire,
                "retained graph aliases mutated caller descriptors");
            auto duplicate_wire=std::string(cspark_pg_plan_wire(duplicate.get()));auto duplicate_plan=decode_bound_plan(duplicate_wire);
            const auto &unique=duplicate_plan.graph->operators.nodes.back().schema;
            check(unique.size()==3 && unique[0].name=="same" && unique[1].name=="__result_f2_" && unique[2].name=="__result_f2","duplicate display labels collided with physical names");
            check(unique[0].id==1 && unique[1].id==2 && unique[2].id==3 && encode_bound_plan(duplicate_plan)==duplicate_wire,"duplicate labels changed field identity/wire replay");
            ops[3].outputs=2;ops[3].target=output;
            decoded.graph->sources[0].definition.files.push_back("/tmp/forbidden");
            bool physical=false;try{validate_bound_plan(decoded);}catch(const std::invalid_argument &){physical=true;}
            check(physical,"operator graph accepted a physical source");
            uint32_t unknown=99;ops[1].child_ids=&unknown;
            Handle invalid_graph(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!invalid_graph,"operator graph accepted a missing child");
        }
        {
            right.slot=1;uint32_t branches[]={1,2};CsparkPgOperator ops[3]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_INPUT;ops[1].source=2;
            ops[2].id=3;ops[2].kind=CSPARK_PG_OP_LEFT_JOIN;ops[2].children=2;ops[2].child_ids=branches;
            ops[2].predicate=&join;ops[2].outputs=2;ops[2].target=joined_outputs;
            const CsparkPgExpr *args[]={&right};CsparkPgExpr post{CSPARK_PG_IS_NULL,2,0,0,1,nullptr,args};ops[2].post_predicate=&post;
            CsparkPgGraph graph{2,3,3,bindings,aliases,ops};
            Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));
            const auto &g=decoded.graph->operators;check(g.version==5 && g.nodes[g.nodes.size()-2].kind==LocalNodeKind::Filter,"outer WHERE lost post-Join boundary");
            check(!g.nodes.back().schema[0].nullable && g.nodes.back().schema[1].nullable,"outer NULL extension lost preserved-side metadata");
        }
        {
            right.slot=1;uint32_t branches[]={1,2};CsparkPgOperator ops[3]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_INPUT;ops[1].source=2;
            ops[2].id=3;ops[2].kind=CSPARK_PG_OP_INNER_JOIN;ops[2].children=2;ops[2].child_ids=branches;
            ops[2].outputs=2;ops[2].target=joined_outputs;
            CsparkPgGraph graph{2,3,3,bindings,aliases,ops};
            Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));
            check(decoded.graph->operators.version==4 && decoded.graph->operators.nodes.back().kind==LocalNodeKind::NestedLoopJoin,"conditionless Join semantics lost");
        }
        {
            right.slot=1;
            CsparkPgExpr other_amount{CSPARK_PG_COLUMN,0,2,2,0,nullptr,nullptr};
            CsparkPgOutput reversed[]={{"a",&other_amount},{"b",&right}};
            CsparkPgExpr slot1{CSPARK_PG_CHILD_COLUMN,0,0,1,0,nullptr,nullptr},slot2=slot1;slot2.slot=2;
            CsparkPgOutput positions[]={{"x",&slot1},{"y",&slot2}};
            uint32_t branches[]={1,2};CsparkPgOperator ops[3]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;ops[0].outputs=2;ops[0].target=output;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_INPUT;ops[1].source=2;ops[1].outputs=2;ops[1].target=reversed;
            ops[2].id=3;ops[2].kind=CSPARK_PG_OP_UNION_ALL;ops[2].children=2;ops[2].child_ids=branches;ops[2].outputs=2;ops[2].target=positions;
            CsparkPgGraph graph{2,3,3,bindings,aliases,ops};
            Handle owned(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(owned),error.message);
            const auto decoded=decode_bound_plan(cspark_pg_plan_wire(owned.get()));const auto &united=decoded.graph->operators.nodes.back();
            check(united.kind==LocalNodeKind::UnionAll && united.schema[0].type==DataType{} && united.schema[0].nullable && united.schema[1].nullable,"UNION ALL common type/NULL mapping");
            check(united.children.size()==2 && united.schema[0].id==1 && united.schema[1].id==2,"UNION ALL output positions");
            for(auto kind:{CSPARK_PG_OP_INTERSECT,CSPARK_PG_OP_INTERSECT_ALL,CSPARK_PG_OP_EXCEPT,CSPARK_PG_OP_EXCEPT_ALL}) {
                ops[2].kind=kind;Handle set(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(bool(set),error.message);
                const auto result=decode_bound_plan(cspark_pg_plan_wire(set.get()));
                check(result.graph->operators.version==6 && result.graph->operators.nodes.back().schema==united.schema,"set common type/identity/NULL mapping");
            }
            ops[2].kind=CSPARK_PG_OP_UNION_ALL;
            ops[1].outputs=1;
            Handle invalid(cspark_pg_adapt_graph(&graph,&error),cspark_pg_plan_free);check(!invalid,"UNION ALL unequal widths accepted");
            CsparkPgField a{},b{},common{};a.type=b.type=1;a.precision=10;a.scale=2;b.precision=12;b.scale=4;
            check(cspark_pg_union_type(&a,&b,&common,&error) && common.precision==12 && common.scale==4,"UNION ALL decimal common type");
            a.precision=38;a.scale=38;b.type=0;
            check(!cspark_pg_union_type(&a,&b,&common,&error),"UNION ALL silently narrowed DECIMAL integer digits");
            a.type=2;b.type=3;check(!cspark_pg_union_type(&a,&b,&common,&error),"UNION ALL incompatible types accepted");
        }
        {
            Schema decimals{{7,"price",{TypeKind::Decimal,18,2},true},
                            {11,"fraction",{TypeKind::Decimal,38,38},true}};
            auto wire=encode_source_binding(source_binding("money",TableDefinition({},decimals)));
            const char *sources[]={wire.c_str()};
            CsparkPgExpr price{CSPARK_PG_COLUMN,1,1,1,0,nullptr,nullptr};
            CsparkPgExpr fraction{CSPARK_PG_COLUMN,1,1,2,0,nullptr,nullptr};
            CsparkPgOutput outputs[]={{"price",&price},{"fraction",&fraction}};
            const char *names[]={"money"};uint32_t child=1;CsparkPgOperator ops[2]{};
            ops[0].id=1;ops[0].kind=CSPARK_PG_OP_INPUT;ops[0].source=1;
            ops[1].id=2;ops[1].kind=CSPARK_PG_OP_PROJECT;ops[1].children=1;ops[1].child_ids=&child;
            ops[1].outputs=2;ops[1].target=outputs;ops[1].final_output=1;
            CsparkPgGraph decimal_query{1,2,2,sources,names,ops};
            Handle decimal_plan(cspark_pg_adapt_graph(&decimal_query,&error),cspark_pg_plan_free);
            check(bool(decimal_plan),error.message);
            check(cspark_pg_field(decimal_plan.get(),0,&field) && field.precision==18 && field.scale==2,"decimal source precision/scale lost");
            check(cspark_pg_field(decimal_plan.get(),1,&field) && field.precision==38 && field.scale==38,"fraction source precision/scale lost");
            price.type=0;
            Handle wrong_type(cspark_pg_adapt_graph(&decimal_query,&error),cspark_pg_plan_free);
            check(!wrong_type,"decimal source accepted a nonnumeric PG column");
        }
        {
            Schema source{{1,"price",{TypeKind::Decimal,18,2},true}};
            auto binding=encode_source_binding(source_binding("prices",TableDefinition({},source)));const char *sources[]={binding.c_str()},*names[]={"p"};
            CsparkPgOperator placeholder{};CsparkPgGraph graph{1,1,1,sources,names,&placeholder};
            CsparkPgExpr price{};price.kind=CSPARK_PG_COLUMN;price.type=1;price.relation=1;price.slot=1;
            CsparkPgExpr fraction{};fraction.kind=CSPARK_PG_DECIMAL;fraction.type=1;fraction.value="1.5";
            const CsparkPgExpr *args[]={&price,&fraction};CsparkPgExpr product{};product.kind=CSPARK_PG_ARITHMETIC;product.type=1;product.value="*";product.children=2;product.args=args;
            CsparkPgField inferred{};check(cspark_pg_infer_expression(&graph,&product,&inferred,&error),error.message);
            check(inferred.type==1 && inferred.precision==18 && inferred.scale==3,"shared converter DECIMAL multiplication typing");
            const CsparkPgExpr *batch_exprs[]={&product,&product};CsparkPgField batch_fields[2]{};
            check(cspark_pg_infer_expressions(&graph,2,batch_exprs,batch_fields,&error),error.message);
            for(const auto &f:batch_fields)check(f.type==inferred.type && f.precision==inferred.precision && f.scale==inferred.scale,"batch inference differs from independent inference");
            check(!cspark_pg_infer_expressions(&graph,0,batch_exprs,batch_fields,&error),"empty inference batch accepted");
            batch_exprs[1]=nullptr;batch_fields[0].type=99;
            check(!cspark_pg_infer_expressions(&graph,2,batch_exprs,batch_fields,&error) && batch_fields[0].type==99,"failed inference batch published partial output");
            batch_exprs[1]=&product;
            product.value="/";check(cspark_pg_infer_expression(&graph,&product,&inferred,&error) && inferred.type==6,"shared converter division typing");
            CsparkPgExpr mean{};mean.kind=CSPARK_PG_AGGREGATE;mean.type=1;mean.value="avg";mean.children=1;mean.args=args;
            check(cspark_pg_infer_expression(&graph,&mean,&inferred,&error) && inferred.type==6,"shared converter AVG typing");
            CsparkPgExpr member{};member.kind=CSPARK_PG_SCALAR;member.type=2;member.value="in";member.children=2;member.args=args;
            check(cspark_pg_infer_expression(&graph,&member,&inferred,&error) && inferred.type==2,"shared scalar membership typing");
            member.value="unregistered";
            check(!cspark_pg_infer_expression(&graph,&member,&inferred,&error) && !strcmp(error.sqlstate,"0A000"),"unknown scalar escaped converter boundary");
        }
        std::cout<<"PASS PG-free owned adapter, stable slots, nullable schema, adopted SUM, raw aggregate calls/HAVING, self Join and exception boundary\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}
}
