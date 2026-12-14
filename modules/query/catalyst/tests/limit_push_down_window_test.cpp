#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst; namespace d=duckdb;
template<class T,class... Args>auto make(Args&&... args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const lemo::execution::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=c::CurrentAccess::get();return Callback::make(access,captures,fn);}
using LP=c::LogicalPlan::Ptr; using Expr=c::Expression::Ptr;
void check(bool value,const char *message) { if(!value) throw std::runtime_error(message); }
auto number(int32_t value) { return make<c::Literal>(d::Value::INTEGER(value)); }
class UnknownRows final:public c::LeafNode {
    using StoredOutput=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::LogicalPlan>::PreparedChildren children;std::tuple<StoredOutput>fields;};friend struct c::NodeFactory<UnknownRows>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,Attributes output){StoredOutput stored;for(const auto &a:output)stored.push_back(access.member(a));return {capture_origin(),prepare_children(access,{}),{std::move(stored)}};}
public:
    UnknownRows(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=c::CurrentAccess::get();Attributes output;for(const auto &a:fields_.get<0>())output.push_back(access.local(a));return output;}
    std::string node_name()const override{return "UnknownRowsStatisticsFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return make<UnknownRows>(output());}
    bool same_parameters(const c::LogicalPlan &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children)const override{return make<UnknownRows>(output());}
private:c::PlanningFields<StoredOutput>fields_;
};
// A negative classification fixture, not a migrated PercentRank/NTile or a
// callable. A source RowNumberLike subtype is not necessarily RowNumber.
class OtherRowNumberLike final:public c::LeafLike<c::RowNumberLike> {
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::RowNumberLike>::PreparedChildren children;PreparedDefinition definition;};friend struct c::NodeFactory<OtherRowNumberLike>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,c::RankingWindowFunction::Definition definition){return {capture_origin(),prepare_children(access,{}),prepare_definition(access,std::move(definition))};}
public:
    OtherRowNumberLike(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafLike(access,std::move(args.children),std::move(args.origin),std::move(args.definition)){}
    c::RankingWindowKind kind()const override{return c::RankingWindowKind::RowNumber;}
    std::string node_name()const override{return "OtherRowNumberLikeFixture";}
protected:
    Ptr copy_with_children(Children)const override{return make<OtherRowNumberLike>(definition());}
};
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));std::shared_ptr<d::Connection>connection=lease.get();
    c::AttributePtr a=make<c::AttributeReference>("a",d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler{*connection,c::AttributeSeq({a})};
    const std::string source="SELECT * FROM (VALUES (1::INTEGER),(1),(3),(5),(NULL),(9)) t(a)";
    lemo::execution::PlanningBorrow<const c::LocalRelation> leaf;
    int next_alias=0;
    Fixture() {
        auto result=connection->Query(source);if(result->HasError()) result->ThrowError();auto chunk=result->Fetch();
        auto data=std::make_shared<lemo::NativeLocalRelationData>(lease,result->GetTypes(),std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
        leaf=make<c::LocalRelation>(c::LogicalPlan::Attributes{a},lemo::catalyst_local_relation_data(data));
        check(leaf->max_rows()==6,"real native LocalRelation six-row bound");
    }
    lemo::execution::PlanningBorrow<const c::Window> window(c::RankingWindowKind kind=c::RankingWindowKind::RowNumber,LP child={},bool partitioned=false,bool descending=false) {
        lemo::execution::PlanningBorrow<const c::RankingWindowFunction> raw;
        if(kind==c::RankingWindowKind::RowNumber) raw=make<c::RowNumber>();
        else if(kind==c::RankingWindowKind::Rank) raw=make<c::Rank>(c::Expression::Children{a});
        else raw=make<c::DenseRank>(c::Expression::Children{a});
        auto function=lemo::bind_native_ranking_window(*connection,raw);
        auto order=compiler.bind_order(make<c::SortOrder>(a,descending?c::SortDirection::descending():c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
        auto partitions=partitioned?c::Expression::Children{a}:c::Expression::Children{};
        auto frame=cast<const c::WindowFunction>(function)->frame();
        auto spec=make<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
        auto alias=make<c::Alias>(make<c::WindowExpression>(function,spec),"r"+std::to_string(next_alias++));
        return make<c::Window>(c::Window::WindowExpressions{alias},partitions,c::SortOrder::Ordering{order},child?child:leaf);
    }
};
class SourceBatch final:public c::Optimizer {
    using EvalStored=typename c::FieldCodec<c::ConstantEvaluator>::Stored;
    struct GCArgs{BaseGCArgs base;std::tuple<EvalStored,c::EliminateLimitsOptionsStored,int32_t>fields;};friend struct c::NodeFactory<SourceBatch>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,lemo::NativePlanningConnection lease,c::AttributePtr attribute,int32_t threshold=100,c::OptimizerSettings settings={}){
        auto base=prepare_base(access,{},std::move(settings));
        using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::AttributePtr>;
        Captures captures{c::qualify_native(lease),attribute};
        auto eval=closure<c::ConstantEvaluator>(captures,[](lemo::execution::PlanningOwnerAccess &,const Captures &captures,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),c::AttributeSeq({std::get<1>(captures)})).evaluate_for_folding(e);});
        auto least=closure<c::EliminateLimitsOptions::LeastBinder>(captures,[](lemo::execution::PlanningOwnerAccess &,const Captures &captures,const lemo::execution::PlanningBorrow<const c::Least> &e){return lemo::bind_native_least(*std::get<0>(captures).get().get(),e);});
        return {std::move(base),{c::FieldCodec<c::ConstantEvaluator>::store(access,eval),c::FieldCodec<c::EliminateLimitsOptions>::store(access,{eval,least}),threshold}};
    }
public:
    SourceBatch(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch>default_batches()const override{
        auto access=c::CurrentAccess::get();const auto eval=c::FieldRead<EvalStored>::read(access,fields_.get<0>());const auto limits=c::FieldRead<c::EliminateLimitsOptionsStored>::read(access,fields_.get<1>());
        return {{"Limit pushdown through window",fixed_point(100),{make<c::CollapseProject>(),make<c::RemoveNoopOperators>(),make<c::LimitPushDownThroughWindow>(fields_.get<2>()),make<c::EliminateLimits>(limits),make<c::ConstantFolding>(eval),make<c::BooleanSimplification>()}}};
    }
private:c::PlanningFields<EvalStored,c::EliminateLimitsOptionsStored,int32_t>fields_;
};
void structure() {
    Fixture f;auto rule=make<c::LimitPushDownThroughWindow>(100);auto count=number(2);auto window=f.window();
    auto input=make<c::LocalLimit>(count,window);
    auto output=cast<const c::Window>(rule->apply(input));
    check(output && output->window_expressions()==window->window_expressions() && output->order_spec()==window->order_spec() && output->hint()==window->hint(),"replace outer LocalLimit, retain complete Window case-class fields");
    auto global=cast<const c::GlobalLimit>(output->child());
    auto local=cast<const c::LocalLimit>(global->child());
    auto sort=cast<const c::Sort>(local->child());
    check(global->limit_expr()==count && local->limit_expr()==count && sort->global() && sort->order()==window->order_spec() && sort->child()==f.leaf,"original count object and global/local Limit pair above global Sort");
    check(rule->apply(output)==output,"new subtree is stable under repeated rule");
    auto root=make<c::GlobalLimit>(count,input);
    auto changed=cast<const c::GlobalLimit>(rule->apply(root));
    check(changed && changed->limit_expr()==count && cast<const c::Window>(changed->child()),"outer GlobalLimit is retained by single rule");
    auto project=make<c::Project>(c::Project::ProjectList{window->output().back()},window,c::AliasProjectionOptions{});
    auto projected=cast<const c::Project>(rule->apply(make<c::LocalLimit>(count,project)));
    check(projected && projected->project_list().to_vector()==project->project_list().to_vector() && cast<const c::Window>(projected->child()),"Project(Window) source branch restores original projection");
    for(int32_t threshold:{-1,0,1,2}) check(make<c::LimitPushDownThroughWindow>(threshold)->apply(input)==input,"strict threshold equality and signed configuration");
    for(int32_t limit:{6,7,20}) {auto p=make<c::LocalLimit>(number(limit),window);check(rule->apply(p)==p,"strict child.maxRows guard including equality");}
    auto unknown=f.window(c::RankingWindowKind::Rank,make<UnknownRows>(c::LogicalPlan::Attributes{f.a}));
    check(cast<const c::Window>(rule->apply(make<c::LocalLimit>(count,unknown)))!=nullptr,"unknown maxRows preserves source forall eligibility");
    auto partitioned=f.window(c::RankingWindowKind::RowNumber,{},true);
    auto partition_limit=make<c::LocalLimit>(count,partitioned);check(rule->apply(partition_limit)==partition_limit,"logical Window partition blocks global prefix pushdown");
    auto alias=cast<const c::Alias>(partitioned->window_expressions()[0]);
    auto spec_only=make<c::Window>(c::Window::WindowExpressions{alias},c::Expression::Children{},partitioned->order_spec(),f.leaf);
    auto spec_limit=make<c::LocalLimit>(count,spec_only);check(rule->apply(spec_limit)==spec_limit,"individual expression partition guard is independent");
    auto noninteger=make<c::LocalLimit>(make<c::Literal>(d::Value::BIGINT(2)),window);check(rule->apply(noninteger)==noninteger,"IntegerLiteral extractor does not reinterpret BIGINT");
    auto ordinary=make<c::GlobalLimit>(count,window);check(rule->apply(ordinary)==ordinary,"GlobalLimit alone is not the source LocalLimit pattern");
    auto function=cast<const c::WindowExpression>(cast<const c::Alias>(window->window_expressions()[0])->child())->window_function();
    auto other=make<OtherRowNumberLike>(cast<const c::RankingWindowFunction>(function)->definition());
    auto spec=make<c::WindowSpecDefinition>(c::Expression::Children{},window->order_spec(),cast<const c::WindowFunction>(other)->frame());
    auto negative=make<c::Window>(c::Window::WindowExpressions{make<c::Alias>(make<c::WindowExpression>(other,spec),"other")},c::Expression::Children{},window->order_spec(),f.leaf);
    auto negative_limit=make<c::LocalLimit>(count,negative);check(rule->apply(negative_limit)==negative_limit,"a RowNumberLike subtype is not an approved concrete function");
    auto descriptor=cast<const c::WindowExpression>(cast<const c::Alias>(window->window_expressions()[0])->child());
    auto wrong_frame=make<c::SpecifiedWindowFrame>(c::RangeFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());
    auto wrong_spec=make<c::WindowSpecDefinition>(c::Expression::Children{},window->order_spec(),wrong_frame);
    auto malformed=make<c::Window>(c::Window::WindowExpressions{make<c::Alias>(make<c::WindowExpression>(descriptor->window_function(),wrong_spec),"wrong_frame")},c::Expression::Children{},window->order_spec(),f.leaf);
    auto wrong_limit=make<c::LocalLimit>(count,malformed);check(rule->apply(wrong_limit)==wrong_limit,"exact ROWS boundary/frame eligibility");
    auto bare=make<c::Window>(c::Window::WindowExpressions{f.a},c::Expression::Children{},window->order_spec(),f.leaf);
    auto bare_limit=make<c::LocalLimit>(count,bare);check(rule->apply(bare_limit)==bare_limit,"Alias(WindowExpression) is required");
    auto cast_count=f.compiler.bind_cast(make<c::Cast>(count,d::LogicalType::INTEGER));
    auto foldable=make<c::LocalLimit>(cast_count,window);check(rule->apply(foldable)==foldable,"single rule does not evaluate a foldable non-Literal limit");
    auto second=f.window(c::RankingWindowKind::DenseRank);auto multiple=window->window_expressions();
    const auto second_expressions=second->window_expressions();multiple.insert(multiple.end(),second_expressions.begin(),second_expressions.end());
    auto combined=make<c::Window>(multiple,c::Expression::Children{},window->order_spec(),f.leaf);
    check(cast<const c::Window>(rule->apply(make<c::LocalLimit>(count,combined)))!=nullptr,"multiple approved functions are all qualified");
    auto count_function=lemo::bind_native_count(*f.connection,f.a)->to_aggregate_expression();
    auto aggregate_window=make<c::Window>(c::Window::WindowExpressions{make<c::Alias>(make<c::WindowExpression>(count_function,spec),"count")},c::Expression::Children{},window->order_spec(),f.leaf);
    auto aggregate_limit=make<c::LocalLimit>(count,aggregate_window);check(rule->apply(aggregate_limit)==aggregate_limit,"real native Count does not acquire ranking eligibility");
    multiple.push_back(aggregate_window->window_expressions()[0]);
    auto mixed=make<c::Window>(multiple,c::Expression::Children{},window->order_spec(),f.leaf);
    auto mixed_limit=make<c::LocalLimit>(count,mixed);check(rule->apply(mixed_limit)==mixed_limit,"one unsupported function blocks the whole Window");

}
// Test-only direct native consumer for the exact changed operators. It is not
// a production LP compiler; no intermediate SQL, data export or materialization.
d::unique_ptr<d::LogicalOperator> lower(Fixture &f,const LP &plan,uint64_t &next_table) {
    if(auto leaf=cast<const c::LocalRelation>(plan)) {
        check(leaf->fast_equals(*f.leaf),"native fixture accepts only its actual LocalRelation");
        auto statements=f.connection->ExtractStatements(f.source);d::unique_ptr<d::LogicalOperator> result;
        f.connection->context->RunFunctionInTransaction([&]{d::Planner planner(*f.connection->context);planner.CreatePlan(std::move(statements[0]));result=std::move(planner.plan);});return result;
    }
    check(plan->children().size()==1,"native fixture unary domain");
    auto child=lower(f,plan->children()[0],next_table);child->ResolveOperatorTypes();auto bindings=child->GetColumnBindings();
    lemo::CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(plan->children()[0]->output()));
    auto rebase=[&](d::unique_ptr<d::Expression> expression) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));});return expression;
    };
    d::unique_ptr<d::LogicalOperator> result;
    if(auto w=cast<const c::Window>(plan)) {
        auto native=d::make_uniq<d::LogicalWindow>(d::TableIndex(next_table++));
        for(const auto &named:w->window_expressions()) {
            auto alias=cast<const c::Alias>(named);auto expression=cast<const c::WindowExpression>(alias->child());
            auto compiled=rebase(lemo::compile_native_ranking_window_expression(*f.connection,*expression,c::AttributeSeq(w->child()->output())));
            compiled->SetAlias(d::Identifier(alias->name()));native->expressions.push_back(std::move(compiled));
        }result=std::move(native);
    } else if(auto s=cast<const c::Sort>(plan)) {
        d::vector<d::BoundOrderByNode> orders;
        for(const auto &order:s->order()) {auto native=compiler.compile_order(*order);native.expression=rebase(std::move(native.expression));orders.push_back(std::move(native));}
        result=d::make_uniq<d::LogicalOrder>(std::move(orders));
    } else if(auto p=cast<const c::Project>(plan)) {
        d::vector<d::unique_ptr<d::Expression>> expressions;for(const auto &e:p->project_list()) expressions.push_back(rebase(compiler.compile(e)));
        result=d::make_uniq<d::LogicalProjection>(d::TableIndex(next_table++),std::move(expressions));
    } else {
        const auto *global=dynamic_cast<const c::GlobalLimit *>(&*plan);const auto *local=dynamic_cast<const c::LocalLimit *>(&*plan);
        check(global||local,"native fixture only supports changed limit operators");
        auto count=c::IntegerLiteral::unapply(*(global?global->limit_expr():local->limit_expr()));check(bool(count),"native fixture integer limits");
        result=d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(*count),d::BoundLimitNode::ConstantValue(0));
    }
    result->children.push_back(std::move(child));result->ResolveOperatorTypes();return result;
}
std::vector<std::string> execute(Fixture &f,const LP &plan) {
    uint64_t table=1000;auto native=lower(f,plan,table);auto result=f.connection->Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));
    if(result->HasError()) result->ThrowError();result->Complete();std::vector<std::string> rows;
    for(d::idx_t i=0;i<result->RowCount();++i) {std::string row;for(size_t j=0;j<result->GetTypes().size();++j) row+=result->Collection().GetValue(j,i).ToString()+"|";rows.push_back(row);}
    std::sort(rows.begin(),rows.end());return rows;
}
std::vector<std::string> oracle_rows(Fixture &f,const std::string &sql) {
    auto result=f.connection->Query(sql);result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> rows;
    for(d::idx_t i=0;i<result->RowCount();++i){std::string row;
        for(d::idx_t j=0;j<result->ColumnCount();++j)row+=result->Collection().GetValue(j,i).ToString()+"|";
        rows.push_back(std::move(row));}
    std::sort(rows.begin(),rows.end());return rows;
}
void combinations() {
    Fixture f;auto rule=make<c::LimitPushDownThroughWindow>(100);
    for(auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) for(bool descending:{false,true}) for(int n:{0,1,2,4}) {
        auto window=f.window(kind,{},false,descending);auto input=c::Limit::apply(number(n),window);
        const std::string function=kind==c::RankingWindowKind::RowNumber?"row_number":kind==c::RankingWindowKind::Rank?"rank":"dense_rank";
        const auto expected=oracle_rows(f,"SELECT a,"+function+"() OVER (ORDER BY a "+(descending?"DESC":"ASC")+
            " NULLS LAST) AS r FROM ("+f.source+") src LIMIT "+std::to_string(n));
        check(execute(f,input)==expected && execute(f,rule->apply(input))==expected,
            "original and pushed native Window/Sort/Limit match independent SQL NULL/duplicate ranking rows");
    }
    auto one=f.window(),two=f.window(c::RankingWindowKind::DenseRank);auto expressions=one->window_expressions();
    const auto second_expressions=two->window_expressions();expressions.insert(expressions.end(),second_expressions.begin(),second_expressions.end());
    auto multi=make<c::Window>(expressions,c::Expression::Children{},one->order_spec(),f.leaf);
    const auto multi_expected=oracle_rows(f,"SELECT a,row_number() OVER (ORDER BY a ASC NULLS LAST),dense_rank() OVER (ORDER BY a ASC NULLS LAST) FROM ("+f.source+") src LIMIT 2");
    auto multi_limit=c::Limit::apply(number(2),multi);check(execute(f,multi_limit)==multi_expected && execute(f,rule->apply(multi_limit))==multi_expected,"native multi-function window matches independent SQL complete output");
    auto window=f.window(c::RankingWindowKind::Rank);auto project=make<c::Project>(c::Project::ProjectList{window->output().back()},window);
    const auto projected_expected=oracle_rows(f,"SELECT rank() OVER (ORDER BY a ASC NULLS LAST) FROM ("+f.source+") src LIMIT 2");
    auto projected=c::Limit::apply(number(2),project);check(execute(f,projected)==projected_expected && execute(f,rule->apply(projected))==projected_expected,"native Project branch matches independent SQL projected values");
    auto nested=f.window(c::RankingWindowKind::DenseRank,f.window(c::RankingWindowKind::RowNumber),false,true);
    const auto nested_expected=oracle_rows(f,"SELECT a,r1,dense_rank() OVER (ORDER BY a DESC NULLS LAST) FROM (SELECT a,row_number() OVER (ORDER BY a ASC NULLS LAST) AS r1 FROM ("+f.source+") src) inner_window LIMIT 2");
    auto nested_limit=c::Limit::apply(number(2),nested);check(execute(f,nested_limit)==nested_expected && execute(f,rule->apply(nested_limit))==nested_expected,"different-order nested windows match independent SQL using full lower input");
    c::OptimizerSettings testing;testing.rule_executor.testing=true;
    auto source=c::Limit::apply(number(2),f.window());auto optimized=make<SourceBatch>(f.lease,f.a,100,testing)->execute(source);
    check(execute(f,source)==std::vector<std::string>{"1|1|","1|2|"} && execute(f,optimized)==std::vector<std::string>{"1|1|","1|2|"},"original six-rule fixed point matches fixed RowNumber prefix with testing integrity checks");
    int32_t threshold=100;auto captured=make<SourceBatch>(f.lease,f.a,threshold,testing);threshold=1;
    auto configured=c::Limit::apply(number(2),f.window());
    check(captured->execute(configured)->exists([](const LP &p){return dynamic_cast<const c::Sort *>(&*p)!=nullptr;}),"query threshold is captured rather than read from later mutable state");
    auto disabled_by_threshold=c::Limit::apply(number(2),f.window());
    check(!make<SourceBatch>(f.lease,f.a,threshold,testing)->execute(disabled_by_threshold)->exists([](const LP &p){return dynamic_cast<const c::Sort *>(&*p)!=nullptr;}),"different query threshold is consumed by the original rule sequence");
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.LimitPushDownThroughWindow");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            auto without=c::Limit::apply(number(2),f.window());check(make<SourceBatch>(f.lease,f.a,100,testing)->execute(without)->fast_equals(*without),"optional rule exclusion preserves legal unoptimized plan");
        });
    }
}
}
int main(){ lemo::test::initialize_planner_conf();try{lemo::execution::PlanningHeapHost heap;heap.invoke([&](lemo::execution::PlanningOwnerAccess &){structure();combinations();});return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
