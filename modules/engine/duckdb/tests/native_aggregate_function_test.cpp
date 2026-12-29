#include "lemo/duckdb/binding_environment.hpp"
#include <cmath>
#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/catalyst/expressions/collation_key.hpp"
#include "lemo/catalyst/expressions/monotonically_increasing_id.hpp"
#include "lemo/native_planning/detail/aggregate_restoration.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/spark_planner_backend.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/parser/parsed_data/create_aggregate_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <duckdb/common/enums/database_modification_type.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Fn = lemo::execution::PlanningBorrow<const c::NativeAggregateFunction>;
using Access = lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool v,const char *m) { if(!v) throw std::runtime_error(m); }
template<class F> void rejects(F f,const char *text, int line = __builtin_LINE()) {
    try { f(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection at line " + std::to_string(line) + ": " + text);
}
auto attr(const char *name,const d::LogicalType &type) { return planning_node<c::AttributeReference>(name,type); }
auto query(d::Connection &con,const std::string &sql) { auto r=con.Query(sql); r->Complete(); if(r->HasError()) throw std::runtime_error(r->GetError()); return r; }
// Fixture-only input SQL; the aggregate itself is restored from the production
// frozen definition and installed as a native LogicalAggregate, not parsed SQL.
d::Value execute(d::Connection &con,const Fn &function,const std::string &input_sql,bool export_state=false,bool merge=false) {
    d::unique_ptr<d::LogicalOperator> child;
    auto statements=con.ExtractStatements(input_sql);
    check(statements.size()==1,"one fixture input statement");
    con.context->RunFunctionInTransaction([&] {
        d::Planner planner(*con.context);
        planner.CreatePlan(std::move(statements[0]));
        child=std::move(planner.plan);
    });
    const auto bindings=child->GetColumnBindings();
    auto expression=lemo::restore_native_aggregate_function(con,*function,export_state || merge);
    d::unique_ptr<d::Expression> aggregate=std::move(expression);
    const size_t argument_offset=merge ? 1U : 0U;
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(aggregate,[&](auto &ref,auto &node) {
        check(ref.Index()<function->children().size(),"bound template refers to a valid logical argument slot");
        node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(argument_offset+ref.Index()));
    });
    d::vector<d::unique_ptr<d::Expression>> calls; calls.push_back(std::move(aggregate));
    auto partial=d::make_uniq<d::LogicalAggregate>(d::TableIndex(100),d::TableIndex(101),std::move(calls));
    if(merge) partial->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::INTEGER,bindings[0]));
    partial->children.push_back(std::move(child));
    d::unique_ptr<d::LogicalOperator> root=std::move(partial);
    if(merge) {
        auto state_binding=root->GetColumnBindings()[1];
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(function->definition()->state_type(),state_binding));
        d::vector<d::unique_ptr<d::Expression>> combines;
        combines.push_back(lemo::bind_native_aggregate(con,"main","combine_aggr",std::move(arguments)));
        auto combined=d::make_uniq<d::LogicalAggregate>(d::TableIndex(110),d::TableIndex(111),std::move(combines));
        combined->children.push_back(std::move(root)); root=std::move(combined);
    }
    if(export_state || merge) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(function->definition()->state_type(),root->GetColumnBindings()[0]));
        d::vector<d::unique_ptr<d::Expression>> results;
        results.push_back(lemo::bind_native_scalar(con,"main","finalize",std::move(arguments)));
        auto projection=d::make_uniq<d::LogicalProjection>(d::TableIndex(120),std::move(results));
        projection->children.push_back(std::move(root)); root=std::move(projection);
    }
    root->ResolveOperatorTypes();
    auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete();
    if(result->HasError()) throw std::runtime_error(function->pretty_name()+" state="+std::to_string(export_state)+" merge="+std::to_string(merge)+": "+result->GetError());
    check(result->RowCount()==1,"ungrouped native aggregate returns one row"); return result->Collection().GetValue(0,0);
}
// Fixture lowering of a complete grouped LP through real production scalar /
// aggregate definitions. It is not the production Task or distributed backend.
auto execute_grouped(d::Connection &con,lemo::execution::PlanningBorrow<const c::Aggregate> plan,const std::string &input_sql) {
    const auto extracted=c::PhysicalAggregation::unapply(plan);
    d::unique_ptr<d::LogicalOperator> input;
    auto statements=con.ExtractStatements(input_sql);
    con.context->RunFunctionInTransaction([&]{ d::Planner planner(*con.context); planner.CreatePlan(std::move(statements.at(0))); input=std::move(planner.plan); });
    const auto bindings=input->GetColumnBindings();
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(plan->child()->output()));
    const auto columns=[&](d::unique_ptr<d::Expression> expression,const auto &layout) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){
            node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),layout.at(ref.Index()));
        }); return expression;
    };
    d::vector<d::unique_ptr<d::Expression>> calls;
    c::LogicalPlan::Attributes output_attributes;
    for(const auto &group:extracted->grouping_expressions) output_attributes.push_back(group->to_attribute());
    for(const auto &aggregate:extracted->aggregate_expressions) {
        auto function=planning_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        check(bool(function),"group fixture requires real native aggregate definitions");
        d::unique_ptr<d::Expression> call=lemo::restore_native_aggregate_function(con,*function);
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(call,[&](auto &ref,auto &node){
            node=compiler.compile(function->children()[ref.Index()]);
        });
        if (aggregate->filter()) call->Cast<d::BoundAggregateExpression>().GetFilterMutable()=compiler.compile(*aggregate->filter());
        calls.push_back(columns(std::move(call),bindings)); output_attributes.push_back(aggregate->result_attribute());
    }
    auto grouped=d::make_uniq<d::LogicalAggregate>(d::TableIndex(210),d::TableIndex(211),std::move(calls));
    for(const auto &group:extracted->grouping_expressions) grouped->groups.push_back(columns(compiler.compile(group),bindings));
    grouped->children.push_back(std::move(input)); const auto result_bindings=grouped->GetColumnBindings();
    lemo::CatalystExpressionCompiler results(con,c::AttributeSeq(output_attributes));
    d::vector<d::unique_ptr<d::Expression>> projections;
    for(const auto &output:extracted->result_expressions) projections.push_back(columns(results.compile(output),result_bindings));
    auto root=d::make_uniq<d::LogicalProjection>(d::TableIndex(212),std::move(projections)); root->children.push_back(std::move(grouped));
    root->ResolveOperatorTypes(); auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete();
    if(result->HasError()) result->ThrowError(); return result;
}
void equal(const d::Value &a,const d::Value &b,const char *text) {
    check(a.type().EqualsIncludingCollation(b.type()) && d::Value::NotDistinctFrom(a,b),text);
}
// Deliberately copies every public fact and even the COUNT pattern. Only the
// production adapter's verified concrete definition may carry Count identity.
class LookalikeCount final : public c::NativeAggregateDefinition {
    using Fields = c::PlanningFields<cppgc::Member<const c::NativeAggregateDefinition>>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<LookalikeCount>;
    static GCArgs prepare(Access &access,lemo::execution::PlanningBorrow<const c::NativeAggregateDefinition> delegate) {
        return {Fields(std::make_tuple(access.member(delegate)))};
    }
    lemo::execution::PlanningBorrow<const c::NativeAggregateDefinition> delegate() const {
        auto access=lemo::execution::CurrentAccess::get();return access.local(fields_.get<0>());
    }
public:
    LookalikeCount(Access &access,GCArgs &&args) noexcept : NativeAggregateDefinition(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { NativeAggregateDefinition::Trace(visitor);fields_.Trace(visitor); }
    const std::vector<c::AnnotatedType> &argument_types() const override { return delegate()->argument_types(); }
    const c::AnnotatedType &result_type() const override { return delegate()->result_type(); }
    const d::LogicalType &state_type() const override { return delegate()->state_type(); }
    const std::string &name() const override { return delegate()->name(); }
    bool nullable() const override { return delegate()->nullable(); }
    lemo::execution::PlanningBorrow<const c::Literal> default_result() const override { return delegate()->default_result(); }
    bool deterministic() const override { return delegate()->deterministic(); }
    bool throwable() const override { return delegate()->throwable(); }
    bool order_dependent() const override { return delegate()->order_dependent(); }
    std::vector<c::TreePattern> node_patterns() const override { return {c::TreePattern::COUNT}; }
    bool equals(const c::NativeAggregateDefinition &other) const override { return this == &other; }
    size_t hash_code() const override { return delegate()->hash_code(); }
private: Fields fields_;
};
// The real strategy consumes a managed collaborator. Recorded requests retain
// their actual nine fields through the recursive codec, never lexical Borrows.
class AggregateBackend final : public lemo::execution::SparkPlannerBackend {
    using Request=lemo::execution::aggregate::AggregateExecRequest;
    using RequestTuple=std::tuple<decltype(Request::required_child_distribution_expressions),bool,std::optional<int32_t>,
        decltype(Request::grouping_expressions),decltype(Request::aggregate_expressions),decltype(Request::aggregate_attributes),
        int32_t,decltype(Request::result_expressions),decltype(Request::child)>;
    using Stored=typename c::FieldCodec<RequestTuple>::Stored;
    using Fields=c::PlanningFields<std::vector<Stored>>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<AggregateBackend>;
    static GCArgs prepare(Access &) { return {Fields(std::make_tuple(std::vector<Stored>{}))}; }
public:
    AggregateBackend(Access &access,GCArgs &&args) noexcept : SparkPlannerBackend(access),fields_(std::move(args.fields)) {}
    lemo::execution::SparkPlan::Ptr make_aggregate(Request request) const override {
        auto access=lemo::execution::CurrentAccess::get();
        const RequestTuple tuple{request.required_child_distribution_expressions,request.is_streaming,
            request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,
            request.initial_input_buffer_offset,request.result_expressions,request.child};
        fields_.get<0>().push_back(c::FieldCodec<RequestTuple>::store(access,tuple));
        return planning_node<lemo::execution::aggregate::SortAggregateExec>(request.required_child_distribution_expressions,
            request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,
            request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child);
    }
    Expr normalize_key(const Expr &key) const override { return key; } // INTEGER keys need no floating normalization.
    lemo::execution::PlanningBorrow<const c::Literal> default_literal(const Expr &) const override { throw std::logic_error("unused aggregate default backend"); }
    bool hash_key_supported(const Expr &) const override { throw std::logic_error("unused aggregate hash backend"); }
    bool orderable_keys(const c::Expression::Children &) const override { throw std::logic_error("unused aggregate ordering backend"); }
    lemo::execution::PlanningBorrow<const c::HintErrorHandler> hint_error_handler() const override { throw std::logic_error("unused aggregate hint backend"); }
    std::vector<Request> requests() const {
        auto access=lemo::execution::CurrentAccess::get();
        std::vector<Request> result;result.reserve(fields_.get<0>().size());
        for(const auto &stored:fields_.get<0>()) {
            auto tuple=c::FieldRead<Stored>::read(access,stored);
            result.push_back({std::get<0>(tuple),std::get<1>(tuple),std::get<2>(tuple),std::get<3>(tuple),
                std::get<4>(tuple),std::get<5>(tuple),std::get<6>(tuple),std::get<7>(tuple),std::get<8>(tuple)});
        }
        return result;
    }
    void clear_requests() const { fields_.get<0>().clear(); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor); }
private:
    mutable Fields fields_;
};
void count_identity(const Fn &count, const Fn &star, const Fn &other) {
    using Role = lemo::NativeCountRole;
    check(lemo::native_count_role(*count)==Role::Arguments&&lemo::native_count_role(*star)==Role::Star&&lemo::native_count_role(*other)==Role::None,"typed native Count/Star identities are separate from other aggregates");
    check(count->tree_pattern_bits().contains_pattern(c::TreePattern::COUNT)&&!star->tree_pattern_bits().contains_pattern(c::TreePattern::COUNT),"source Count pattern marks argument Count, not native nullary CountStar");
    auto clone=planning_cast<const c::NativeAggregateFunction>(count->clone());
    check(lemo::native_count_role(*clone)==Role::Arguments&&clone->fast_equals(*count),"clone keeps verified Count identity");
    auto stale=planning_cast<const c::NativeAggregateFunction>(count->with_new_children({attr("new_type",d::LogicalType::VARCHAR)}));
    check(lemo::native_count_role(*stale)==Role::None,"incompatible argument binding cannot be matched as Count");
    auto fake=planning_node<c::NativeAggregateFunction>(c::Expression::Children(count->children().begin(),count->children().end()),planning_node<LookalikeCount>(count->definition()));
    check(fake->resolved()&&fake->pretty_name()==count->pretty_name()&&fake->tree_pattern_bits().contains_pattern(c::TreePattern::COUNT),"lookalike preserves name and pattern to test the real identity boundary");
    check(lemo::native_count_role(*fake)==Role::None,"name, shape and COUNT hint cannot forge adapter identity");
}
void count_catalog_identity() {
    d::DuckDB database(nullptr); d::Connection con(database);
    for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::VARCHAR,d::LogicalType::DOUBLE,
            d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}})}) {
        auto function=lemo::bind_native_count(con,attr("input",type));
        check(lemo::native_count_role(*function)==lemo::NativeCountRole::Arguments&&function->binding_matches_input(),"verified Count identity covers actual native type-driven overload binding");
    }
    auto input=attr("v",d::LogicalType::BIGINT);auto count=lemo::bind_native_count(con,input);auto max=lemo::bind_native_max(con,input);
    auto native=lemo::restore_native_aggregate_function(con,*max);
    auto lookalike=*native->Function().GetDefinition();lookalike.SetName("count");
    // Isolated in-memory user catalog supplies a real, differently implemented
    // native aggregate of the same name/result type. The adapter binds system explicitly.
    con.context->RunFunctionInTransaction([&] {
        d::CreateAggregateFunctionInfo info(std::move(lookalike));info.SetSchema(d::Identifier("main"));info.internal=false;
        auto &catalog=d::Catalog::GetCatalog(*con.context,"memory");
        d::MetaTransaction::Get(*con.context).ModifyDatabase(catalog.GetAttached(),d::DatabaseModificationType::CREATE_CATALOG_ENTRY);
        catalog.CreateFunction(*con.context,info);
    });
    const std::string data="SELECT * FROM (VALUES (1::BIGINT),(7),(NULL)) t(v)";
    equal(query(con,"SELECT memory.main.count(v) FROM (VALUES (1::BIGINT),(7),(NULL)) t(v)")->Collection().GetValue(0,0),d::Value::BIGINT(7),"explicit user-catalog count name really selects a different native implementation");
    auto system_count=lemo::bind_native_count(con,input);
    check(lemo::native_count_role(*system_count)==lemo::NativeCountRole::Arguments&&system_count->semantic_equals(*count),"adapter's explicit system catalog binding ignores user name collision");
    equal(execute(con,system_count,data),d::Value::BIGINT(2),"fresh verified system Count is isolated from user-catalog function of same name");
    equal(execute(con,count,data),d::Value::BIGINT(2),"frozen Count restoration stays in system catalog despite user name collision");
}
// Spark MaxByAndMinBy.scala:69-92 uses NULL-aware value/ordering state;
// fixed DuckDB arg_min_null uses HANDLE_ARG_NULL with native state export.
// Its tie policy remains the native one, not Scala's equal-order replacement.
void min_by_contracts() {
    Fn integer_min,struct_min;
    const auto structure=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});
    auto annotations=c::TypeAnnotations::struct_type(structure,
        {{"x",d::LogicalType::INTEGER,true,c::MetadataBuilder().put("origin",std::string("asof-right")).build(),{}}});
    {
        d::DuckDB producer(nullptr);d::Connection con(producer);
        integer_min=lemo::bind_native_min_by(con,attr("v",d::LogicalType::INTEGER),attr("k",d::LogicalType::INTEGER));
        auto value=planning_node<c::AttributeReference>("right_row",structure,false,c::Metadata{},c::ExprId::new_expr_id(),
            std::vector<std::string>{},annotations);
        struct_min=lemo::bind_native_min_by(con,value,attr("distance",d::LogicalType::INTEGER));
        check(integer_min->children().size()==2 && integer_min->binding_matches_input() && integer_min->nullable() &&
            !integer_min->default_result() && integer_min->data_type()==d::LogicalType::INTEGER && !integer_min->foldable(),
            "MinBy preserves two native arguments, value result type and nullable empty default");
        check(struct_min->data_type().EqualsIncludingCollation(structure) &&
            c::same_type_annotations(struct_min->type_annotations(),annotations) &&
            struct_min->definition()->argument_types().size()==2 &&
            c::same_type_annotations(struct_min->definition()->argument_types()[0].annotations,annotations),
            "AsOf struct value result retains the first argument's full native schema and annotations");
        check(integer_min->definition()->state_type().IsAggregateState() &&
            struct_min->definition()->state_type().IsAggregateState() &&
            integer_min->agg_buffer_attributes().size()==1 &&
            integer_min->agg_buffer_attributes()[0]->expr_id()!=integer_min->input_agg_buffer_attributes()[0]->expr_id(),
            "MinBy uses one native exported state with distinct local/input identities");
        const auto duplicate=lemo::bind_native_min_by(con,integer_min->children()[0],integer_min->children()[1]);
        check(integer_min->semantic_equals(*duplicate) && integer_min->semantic_hash()==duplicate->semantic_hash(),
            "separate native MinBy bindings retain calculation identity");
        auto changed=planning_cast<const c::NativeAggregateFunction>(integer_min->with_new_children(
            {integer_min->children()[0],attr("k",d::LogicalType::BIGINT)}));
        check(!changed->resolved() && changed->check_input_data_types().is_failure(),"changed ordering type requires MinBy rebind");
        rejects([&]{lemo::restore_native_aggregate_function(con,*changed);},"require rebinding");
        auto changed_value=planning_cast<const c::NativeAggregateFunction>(integer_min->with_new_children(
            {attr("v",d::LogicalType::VARCHAR),integer_min->children()[1]}));
        check(!changed_value->resolved(),"changed value type cannot reuse result/state definition");
        auto clone=planning_cast<const c::NativeAggregateFunction>(integer_min->clone());
        check(clone && clone->fast_equals(*integer_min) &&
            clone->agg_buffer_attributes()[0]->expr_id()!=integer_min->agg_buffer_attributes()[0]->expr_id(),
            "MinBy clone keeps frozen calculation and refreshes native buffer identity");
    }
    // Every execution below restores after the producer connection/database died.
    d::DuckDB consumer(nullptr);d::Connection con(consumer);query(con,"SET threads=1");
    const std::string ordinary="SELECT * FROM (VALUES (1::INTEGER,5::INTEGER),(2,2),(3,NULL)) t(v,k)";
    equal(execute(con,integer_min,ordinary),d::Value::INTEGER(2),"restored native MinBy ignores NULL ordering and chooses nearest value");
    equal(execute(con,integer_min,ordinary,true),d::Value::INTEGER(2),"native MinBy export/finalize preserves binary argument slots");
    const std::string null_winner="SELECT * FROM (VALUES (1::INTEGER,5::INTEGER),(NULL,0),(2,2)) t(v,k)";
    check(execute(con,integer_min,null_winner).IsNull() && execute(con,integer_min,null_winner,true).IsNull(),
        "NULL value at minimum ordering is retained, unlike native arg_min that skips it");
    const std::string all_null_order="SELECT * FROM (VALUES (1::INTEGER,NULL::INTEGER),(2,NULL)) t(v,k)";
    const std::string empty="SELECT 1::INTEGER v,1::INTEGER k WHERE false";
    for(const auto &input:std::vector<std::string>{all_null_order,empty})
        check(execute(con,integer_min,input).IsNull() && execute(con,integer_min,input,true).IsNull(),
            "empty/all NULL ordering MinBy and exported state finalize to NULL");
    const std::string tied="SELECT * FROM (VALUES (10::INTEGER,1::INTEGER),(20,1),(30,3)) t(v,k)";
    const auto native_tie=query(con,"SELECT arg_min_null(v,k) FROM (VALUES (10::INTEGER,1::INTEGER),(20,1),(30,3)) t(v,k)")->Collection().GetValue(0,0);
    equal(execute(con,integer_min,tied),native_tie,"equal-order result follows native reference for fixed input, without a Spark tie guarantee");
    const std::string partials="SELECT * FROM (VALUES (0::INTEGER,1::INTEGER,5::INTEGER),(0,2,2),(1,3,1),(1,NULL,4)) t(part,v,k)";
    equal(execute(con,integer_min,partials,false,true),d::Value::INTEGER(3),"MinBy native partial state/combine/finalize preserves both argument slots");
    const std::string partial_null="SELECT * FROM (VALUES (0::INTEGER,NULL::INTEGER,0::INTEGER),(0,2,2),(1,3,1)) t(part,v,k)";
    check(execute(con,integer_min,partial_null,false,true).IsNull(),"native MinBy combine retains a NULL winning value");
    const std::string rows="SELECT * FROM (VALUES ({'x': 1}::STRUCT(x INTEGER),10::INTEGER),({'x': NULL},5),({'x': 3},NULL)) t(v,k)";
    const auto expected=query(con,"SELECT {'x': NULL}::STRUCT(x INTEGER)")->Collection().GetValue(0,0);
    equal(execute(con,struct_min,rows),expected,"AsOf full row struct containing NULL remains a non-NULL winning row");
    equal(execute(con,struct_min,rows,true),expected,"generic struct MinBy native state restores and finalizes after producer destruction");
    auto nullable_value=planning_cast<const c::Attribute>(struct_min->children()[0])->with_nullability(true);
    auto nullable_struct_min=planning_cast<const c::NativeAggregateFunction>(struct_min->with_new_children(
        {nullable_value,struct_min->children()[1]}));
    check(nullable_struct_min->resolved(),"outer struct nullability changes do not alter native argument type binding");
    const std::string null_struct="SELECT * FROM (VALUES (NULL::STRUCT(x INTEGER),0::INTEGER),({'x': 1},1)) t(v,k)";
    check(execute(con,nullable_struct_min,null_struct).IsNull() && execute(con,nullable_struct_min,null_struct,true).IsNull(),
        "generic MinBy keeps a NULL struct winner distinct from a struct containing NULL");
    const std::string struct_parts="SELECT * FROM (VALUES (0::INTEGER,{'x': 1}::STRUCT(x INTEGER),10::INTEGER),(0,{'x': NULL},5),(1,{'x': 3},1)) t(part,v,k)";
    const auto struct_expected=query(con,"SELECT {'x': 3}::STRUCT(x INTEGER)")->Collection().GetValue(0,0);
    equal(execute(con,struct_min,struct_parts,false,true),struct_expected,"generic AsOf row state combines through native aggregate machinery");
}
void run() {
    Fn maximum,first,first_nonnull,boolean_max,string_max,string_first,nocase_max,decimal_first,list_first,struct_first,count,count_star,sum,decimal_sum,double_sum;
    auto integer=attr("v",d::LogicalType::INTEGER);
    {
        d::DuckDB producer(nullptr); d::Connection con(producer);
        maximum=lemo::bind_native_max(con,integer);
        first=lemo::bind_native_first(con,integer,false);
        first_nonnull=lemo::bind_native_first(con,integer,true);
        const auto boolean_first=lemo::bind_native_first(con,attr("predicate",d::LogicalType::BOOLEAN),false);
        check(lemo::native_boolean_first(con,*boolean_first) && boolean_first->order_dependent(),
            "predicate First uses the exact native NULL-preserving function without hiding order dependence");
        check(!lemo::native_boolean_first(con,*first) && !lemo::native_boolean_first(con,*first_nonnull),
            "predicate First qualification does not admit arbitrary types or ignore-NULL variants");
        boolean_max=lemo::bind_native_max(con,attr("condition",d::LogicalType::BOOLEAN));
        string_max=lemo::bind_native_max(con,attr("s",d::LogicalType::VARCHAR));
        string_first=lemo::bind_native_first(con,attr("s",d::LogicalType::VARCHAR),true);
        auto nocase=d::LogicalType::VARCHAR_COLLATION("nocase");
        nocase_max=lemo::bind_native_max(con,attr("s",nocase));
        decimal_first=lemo::bind_native_first(con,attr("d",d::LogicalType::DECIMAL(12,2)),true);
        list_first=lemo::bind_native_first(con,attr("l",d::LogicalType::LIST(d::LogicalType::INTEGER)),true);
        struct_first=lemo::bind_native_first(con,attr("s",d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}})),true);
        const auto struct_type=struct_first->data_type();
        auto annotated=c::TypeAnnotations::struct_type(struct_type,{{"x",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("source",std::string("new")).build(),{}}});
        auto new_argument=planning_node<c::AttributeReference>("s",struct_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotated);
        auto changed_annotations=planning_cast<const c::NativeAggregateFunction>(struct_first->with_new_children({new_argument}));
        check(!changed_annotations->resolved(),"rewriting nested annotations invalidates captured argument/result contract");
        auto nonnullable=planning_cast<const c::NativeAggregateFunction>(maximum->with_new_children({integer->with_nullability(false)}));
        check(nonnullable->resolved(),"outer column nullability change does not change native binding types");
        count=lemo::bind_native_count(con,integer);
        count_star=lemo::bind_native_count_star(con);
        const auto multi_count=lemo::bind_native_catalyst_aggregate(con,"count",{integer,attr("other",d::LogicalType::INTEGER)});
        check(multi_count->children().size()==2 && multi_count->default_result() &&
            multi_count->default_result()->value().GetValue<int64_t>()==0,
            "multi-argument Count keeps its DISTINCT tuple and native empty default");
        check(execute(con,multi_count,"SELECT * FROM (VALUES (1,2),(NULL,2),(1,NULL),(NULL,NULL)) t(a,b)").GetValue<int64_t>()==1,
            "Spark Count all-arguments-present semantics must be evaluated by the native mask");
        check(execute(con,multi_count,"SELECT 1::INTEGER a,2::INTEGER b WHERE false").GetValue<int64_t>()==0,
            "empty native multi-argument Count must return zero");
        sum=lemo::bind_native_sum(con,integer);
        decimal_sum=lemo::bind_native_sum(con,attr("d",d::LogicalType::DECIMAL(38,0)));
        double_sum=lemo::bind_native_sum(con,attr("d",d::LogicalType::DOUBLE));
        check(count->data_type()==d::LogicalType::BIGINT && !count->nullable() && count->default_result() &&
            count->default_result()->value().GetValue<int64_t>()==0 && count_star->default_result() && count_star->children().empty(),
            "Count metadata uses native BIGINT and engine-evaluated non-NULL empty default");
        check(sum->data_type()==d::LogicalType::HUGEINT && sum->nullable() && !sum->default_result() &&
            decimal_sum->data_type()==d::LogicalType::DECIMAL(38,0),"SUM type widening is DuckDB's, with no non-NULL default");
        check(!sum->order_dependent() && double_sum->order_dependent(),"integer and floating SUM retain distinct native order facts");
        check(!count->definition()->state_type().EqualsIncludingCollation(count_star->definition()->state_type()),
            "count and count_star native state identity is not collapsed to physical BIGINT layout");
        count_identity(count,count_star,maximum);
        lemo::CatalystExpressionCompiler constants(con,c::AttributeSeq({}));
        auto bad_cast=constants.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
        check(lemo::bind_native_count(con,bad_cast)->default_result()->value().GetValue<int64_t>()==0,
            "default-result binding does not execute the real child expression");
        auto duplicate=lemo::bind_native_max(con,integer);
        check(maximum->semantic_equals(*duplicate) && maximum->semantic_hash()==duplicate->semantic_hash(),"equivalent separately bound builtin definitions deduplicate");
        check(maximum->resolved() && maximum->nullable() && !maximum->foldable() && maximum->throwable() && !maximum->default_result(),"real native Max planning facts and NULL default");
        check(first_nonnull->order_dependent() && first->order_dependent() && !maximum->order_dependent(),"order dependency is preserved independently of deterministic flag");
        check(!first->semantic_equals(*first_nonnull),"ignoreNulls is part of native calculation identity");
        check(maximum->definition()->state_type().IsAggregateState() && maximum->agg_buffer_attributes().size()==1 &&
            maximum->agg_buffer_attributes()[0]->expr_id()!=maximum->input_agg_buffer_attributes()[0]->expr_id(),"one opaque native state column has distinct local/input buffer identities");
        auto clone=planning_cast<const c::NativeAggregateFunction>(maximum->clone());
        check(clone->fast_equals(*maximum) && clone->agg_buffer_attributes()[0]->expr_id()!=maximum->agg_buffer_attributes()[0]->expr_id() &&
            clone->input_agg_buffer_attributes()[0]->expr_id()!=maximum->input_agg_buffer_attributes()[0]->expr_id(),"function copies keep structural identity but refresh buffer identities");
        auto changed=planning_cast<const c::NativeAggregateFunction>(maximum->with_new_children({attr("different",d::LogicalType::VARCHAR)}));
        check(!changed->resolved() && !changed->deterministic() && changed->check_input_data_types().is_failure(),"rewriting argument type invalidates native binding");
        rejects([&]{changed->agg_buffer_attributes();},"require rebinding");
        rejects([&]{lemo::restore_native_aggregate_function(con,*changed);},"require rebinding");
        auto renamed=planning_cast<const c::NativeAggregateFunction>(maximum->with_new_children({integer->with_name("cosmetic")}));
        check(renamed->resolved() && renamed->semantic_equals(*maximum),"cosmetic argument rewrite retains compatible binding and semantic identity");
    }
    d::DuckDB consumer(nullptr);
    auto connection_lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(consumer));
    auto &con=*connection_lease.get(); query(con,"SET threads=1");
    const std::string values="SELECT * FROM (VALUES (NULL::INTEGER),(2),(9),(3)) t(v)";
    equal(execute(con,maximum,values),d::Value::INTEGER(9),"restored Max executes after producer instance destruction");
    check(execute(con,first,values).IsNull(),"native First with ignoreNulls=false records initial NULL");
    equal(execute(con,first_nonnull,values),d::Value::INTEGER(2),"native any_value implements First(ignoreNulls=true)");
    equal(execute(con,maximum,values,true),d::Value::INTEGER(9),"restored exported Max state is finalized by native engine");
    equal(execute(con,first_nonnull,values,true),d::Value::INTEGER(2),"restored any_value exported state keeps skip-NULL semantics");
    check(execute(con,maximum,"SELECT NULL::INTEGER v WHERE false").IsNull() && execute(con,first_nonnull,"SELECT NULL::INTEGER v").IsNull(),"empty/all-NULL native Max/First defaults remain NULL");
    equal(execute(con,boolean_max,"SELECT * FROM (VALUES (NULL::BOOLEAN),(false),(true)) t(v)"),d::Value::BOOLEAN(true),"native boolean Max supports DISTINCT filter existential reduction");
    equal(execute(con,string_max,"SELECT * FROM (VALUES ('alpha'::VARCHAR),('zeta'),(NULL)) t(v)"),d::Value("zeta"),"native variable-width Max");
    auto collated_definition=lemo::restore_native_aggregate_function(con,*nocase_max);
    check(collated_definition->GetChildren().size()==2,"collated Max retains derived comparison key from native binding");
    equal(execute(con,nocase_max,"SELECT v COLLATE nocase FROM (VALUES ('Z'::VARCHAR),('a'),(NULL)) t(v)"),query(con,"SELECT max(v COLLATE nocase) FROM (VALUES ('Z'::VARCHAR),('a'),(NULL)) t(v)")->Collection().GetValue(0,0),"collated frozen definition agrees with native SQL oracle");
    equal(execute(con,nocase_max,"SELECT v COLLATE nocase FROM (VALUES ('Z'::VARCHAR),('a'),(NULL)) t(v)",true),
        query(con,"SELECT max(v COLLATE nocase) FROM (VALUES ('Z'::VARCHAR),('a'),(NULL)) t(v)")->Collection().GetValue(0,0),
        "collated Max exported state retains original value and comparison-key identity");
    equal(execute(con,string_first,"SELECT * FROM (VALUES (NULL::VARCHAR),(repeat('a',128)),('later')) t(v)",true),
        query(con,"SELECT repeat('a',128)")->Collection().GetValue(0,0),"restored any_value state owns non-inlined strings through finalize");
    equal(execute(con,decimal_first,"SELECT * FROM (VALUES (NULL::DECIMAL(12,2)),(12.34),(45.67)) t(v)"),query(con,"SELECT 12.34::DECIMAL(12,2)")->Collection().GetValue(0,0),"native DECIMAL First preserves width/scale");
    equal(execute(con,list_first,"SELECT * FROM (VALUES (NULL::INTEGER[]),([1,NULL]),([3])) t(v)"),query(con,"SELECT [1,NULL]::INTEGER[]")->Collection().GetValue(0,0),"native nested First preserves NULL elements");
    equal(execute(con,struct_first,"SELECT * FROM (VALUES (NULL::STRUCT(x INTEGER)),({'x': NULL}),({'x': 3})) t(v)"),query(con,"SELECT {'x': NULL}::STRUCT(x INTEGER)")->Collection().GetValue(0,0),"NULL struct differs from struct containing NULL");
    equal(execute(con,maximum,"SELECT * FROM (VALUES (0::INTEGER,2::INTEGER),(0,9),(1,3),(1,NULL)) t(part,v)",false,true),d::Value::INTEGER(9),"native partial state + combine_aggr + finalize pipeline");
    equal(execute(con,first_nonnull,"SELECT * FROM (VALUES (0::INTEGER,NULL::INTEGER),(0,2),(1,NULL),(1,2)) t(part,v)",false,true),d::Value::INTEGER(2),"all partials have same first valid value; no global ordering assertion");
    equal(execute(con,count,values),d::Value::BIGINT(3),"native Count ignores NULL values");
    equal(execute(con,count_star,values),d::Value::BIGINT(4),"native CountStar includes rows with NULL");
    count_identity(count,count_star,maximum);
    equal(execute(con,count,"SELECT NULL::INTEGER v FROM range(3)"),d::Value::BIGINT(0),"verified argument Count sees three NULLs as zero");
    equal(execute(con,count_star,"SELECT NULL::INTEGER v FROM range(3)"),d::Value::BIGINT(3),"verified CountStar stays row count and is not source legacy Count(empty)");

    equal(execute(con,count,"SELECT NULL::INTEGER v WHERE false"),d::Value::BIGINT(0),"empty Count matches captured native default");
    equal(execute(con,count_star,"SELECT NULL::INTEGER v WHERE false"),d::Value::BIGINT(0),"empty CountStar is native zero");
    equal(count_star->default_result()->value(),d::Value::BIGINT(0),"CountStar captured empty default is independently fixed zero");
    equal(execute(con,sum,values),query(con,"SELECT sum(v) FROM (VALUES (NULL::INTEGER),(2),(9),(3)) t(v)")->Collection().GetValue(0,0),"restored integer SUM preserves HUGEINT result");
    check(execute(con,sum,"SELECT NULL::INTEGER v").IsNull() && execute(con,sum,"SELECT NULL::INTEGER v WHERE false").IsNull(),"all-NULL and empty SUM stay NULL");
    equal(execute(con,sum,values,true),d::Value::HUGEINT(14),"SUM exported state roundtrip");
    equal(execute(con,count,values,true),d::Value::BIGINT(3),"Count exported state roundtrip");
    const std::string parts="SELECT * FROM (VALUES (0::INTEGER,NULL::INTEGER),(0,2),(1,9),(1,3)) t(part,v)";
    equal(execute(con,sum,parts,false,true),d::Value::HUGEINT(14),"SUM partial/merge/finalize matches direct aggregate");
    equal(execute(con,count,parts,false,true),d::Value::BIGINT(3),"Count partial/merge/finalize preserves non-NULL row counts");
    equal(execute(con,count_star,parts,false,true),d::Value::BIGINT(4),"CountStar nullary template supports partial/merge");
    equal(execute(con,double_sum,"SELECT * FROM (VALUES (NULL::DOUBLE),(0.5),(1.25)) t(v)"),query(con,"SELECT sum(v) FROM (VALUES (NULL::DOUBLE),(0.5),(1.25)) t(v)")->Collection().GetValue(0,0),"floating SUM agrees for the same fixed input order");
    const std::string overflowing="SELECT * FROM (VALUES (60000000000000000000000000000000000000::DECIMAL(38,0)),(60000000000000000000000000000000000000::DECIMAL(38,0))) t(v)";
    rejects([&]{execute(con,decimal_sum,overflowing);},"Overflow in SUM of DECIMAL");
    rejects([&]{execute(con,decimal_sum,overflowing,true);},"Overflow in SUM of DECIMAL");
    d::DuckDB collated_database(nullptr);
    d::Connection collated(collated_database);
    query(collated,"SET default_collation='nocase'");
    rejects([&]{lemo::restore_native_aggregate_function(collated,*string_max);},"binding environment changed");
    const auto text = attr("text", d::LogicalType::VARCHAR);
    const auto nested_text = attr("nested", d::LogicalType::STRUCT({{"field", d::LogicalType::VARCHAR}}));
    for (const auto &value : {text, nested_text}) {
        check(lemo::bind_native_collect_set(con, value)->resolved(), "binary strings support set membership");
        rejects([&] { lemo::bind_native_collect_set(collated, value); }, "binary-stable");
        check(lemo::bind_native_collect_list(collated, value)->resolved(), "list collection has no membership key");
    }
    auto x=attr("x",d::LogicalType::INTEGER),y=attr("y",d::LogicalType::INTEGER),f=attr("f",d::LogicalType::BOOLEAN);
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(c::LogicalPlan::Attributes{x,y,f}));
    c::RewriteDistinctAggregateBindings bindings;
    auto access=lemo::execution::CurrentAccess::get();
    using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::LogicalPlan::Attributes>;
    const Captures captures{c::qualify_native(connection_lease),c::LogicalPlan::Attributes{x,y,f}};
    bindings.max=c::PlanningClosure<c::RewriteDistinctAggregateBindings::Function(const Expr &)>::make(access,captures,
        [](Access &,const Captures &values,const Expr &child)->c::RewriteDistinctAggregateBindings::Function {
            return lemo::bind_native_max(*std::get<0>(values).get().get(),child);
        });
    bindings.first=c::PlanningClosure<c::RewriteDistinctAggregateBindings::Function(const Expr &,bool)>::make(access,captures,
        [](Access &,const Captures &values,const Expr &child,bool ignore)->c::RewriteDistinctAggregateBindings::Function {
            return lemo::bind_native_first(*std::get<0>(values).get().get(),child,ignore);
        });
    bindings.equality=c::PlanningClosure<lemo::execution::PlanningBorrow<const c::EqualTo>(const Expr &,const Expr &)>::make(access,captures,
        [](Access &,const Captures &values,const Expr &left,const Expr &right)->lemo::execution::PlanningBorrow<const c::EqualTo> {
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),c::AttributeSeq(std::get<1>(values)));
            return planning_cast<const c::EqualTo>(compiler.bind_equality(planning_node<c::EqualTo>(left,right)));
        });
    auto dx=lemo::bind_native_max(con,x)->to_aggregate_expression(true,f),dy=lemo::bind_native_max(con,y)->to_aggregate_expression(true);
    auto normal=lemo::bind_native_max(con,x)->to_aggregate_expression();
    auto input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{x,y,f});
    auto plan=planning_node<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{planning_node<c::Alias>(dx,"dx"),planning_node<c::Alias>(dy,"dy"),planning_node<c::Alias>(normal,"regular")},input);
    auto rewritten=planning_cast<const c::Aggregate>(planning_node<c::RewriteDistinctAggregates>(bindings)->apply(plan));
    check(rewritten->resolved() && planning_cast<const c::Expand>(rewritten->child()->children()[0]),"DISTINCT rewrite uses real native Max/First/EqualTo bindings without metadata aggregate fixtures");
    auto distinct_count=lemo::bind_native_count(con,x)->to_aggregate_expression(true,f);
    auto distinct_sum=lemo::bind_native_sum(con,y)->to_aggregate_expression(true);
    auto regular_count=count_star->to_aggregate_expression();
    auto count_plan=planning_node<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{
        planning_node<c::Alias>(distinct_count,"dc"),planning_node<c::Alias>(distinct_sum,"ds"),planning_node<c::Alias>(regular_count,"rows")},input);
    auto count_rewrite=planning_cast<const c::Aggregate>(planning_node<c::RewriteDistinctAggregates>(bindings)->apply(count_plan));
    auto count_default=planning_cast<const c::Coalesce>(planning_cast<const c::Alias>(count_rewrite->aggregate_expressions().back())->child());
    check(count_rewrite->resolved() && count_default && count_default->children()[1]->fast_equals(*count_star->default_result()) &&
        !count_rewrite->aggregate_expressions().back()->nullable(),"DISTINCT rewrite repairs regular CountStar empty-input result using real native default");
    namespace e = lemo::execution;
    namespace a = e::aggregate;
    auto backend=planning_node<AggregateBackend>();
    auto strategy=planning_node<e::Aggregation>(backend);
    auto native_plan=planning_node<c::Aggregate>(c::Expression::Children{x},c::Aggregate::AggregateList{
        x,planning_node<c::Alias>(lemo::bind_native_count(con,y)->to_aggregate_expression(true),"dc"),
        planning_node<c::Alias>(lemo::bind_native_sum(con,y)->to_aggregate_expression(),"s")},input);
    auto native_physical=strategy->apply(native_plan);
    auto requests=backend->requests();
    check(native_physical.size()==1 && requests.size()==4 && requests[3].required_child_distribution_expressions->size()==1,
        "real Count/Sum definitions cross Aggregation strategy and exact four-phase AggUtils path");
    for(const auto &request:requests) for(const auto &aggregate:request.aggregate_expressions)
        check(planning_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()) && aggregate->resolved(),
            "all planned phase functions retain resolved native definitions");
    backend->clear_requests();
    auto rewritten_physical=strategy->apply(count_rewrite);
    requests=backend->requests();
    check(rewritten_physical.size()==1 && requests.size()==2,
        "multi-DISTINCT rewrite outer relation reaches normal two-phase Aggregation path");
    const auto k=attr("k",d::LogicalType::VARCHAR_COLLATION("nocase"));
    const auto k_input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    const auto raw_count=lemo::bind_native_count(con,k)->to_aggregate_expression();
    const auto output_alias=planning_node<c::Alias>(planning_node<c::Coalesce>(c::Expression::Children{k}),"display");
    const auto collated_plan=planning_node<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{
        k,output_alias,planning_node<c::Alias>(raw_count,"n")},k_input);
    check(output_alias->resolved(),"fixture Coalesce has identical native collation types");
    const auto prepared=lemo::prepare_native_aggregate_grouping(con,collated_plan);
    check(prepared!=collated_plan && prepared->resolved() && prepared->output()[0]->expr_id()==k->expr_id() &&
        prepared->output()[1]->expr_id()==output_alias->expr_id(),"collation preparation retains output identities and resolves real definitions");
    const auto prepared_key=planning_cast<const c::ApplyFunctionExpression>(prepared->grouping_expressions()[0]);
    check(prepared_key && prepared_key->deterministic() && !prepared_key->foldable() &&
        lemo::prepare_native_aggregate_grouping(con,prepared)==prepared,"prepared key is a stable native scalar expression; adaptation is idempotent");
    check(planning_cast<const c::Alias>(prepared->aggregate_expressions().back())->child()==raw_count,
        "representative replacement does not descend into existing aggregate arguments");
    {
        const auto nonnull=k->with_nullability(false)->with_qualifier({"q"})->with_metadata(
            c::MetadataBuilder().put("origin",std::string("group-reference")).build());
        const auto nonnull_input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{nonnull});
        const auto nonnull_plan=planning_node<c::Aggregate>(c::Expression::Children{nonnull},c::Aggregate::AggregateList{nonnull},nonnull_input);
        const auto nonnull_prepared=lemo::prepare_native_aggregate_grouping(con,nonnull_plan);
        check(nonnull_prepared->output()[0]->fast_equals(*nonnull),"group-reference restoration preserves identity, qualifier, native type and non-NULL contract");
        check(first->nullable(),"ordinary First retains nullable empty-global result");
    }
    const auto selected=execute_grouped(con,prepared,"SELECT k COLLATE nocase AS k FROM (VALUES ('Z'::VARCHAR),('z')) t(k)");
    check(selected->RowCount()==1 && selected->Collection().GetValue(0,0).GetValue<std::string>()=="Z" &&
        selected->Collection().GetValue(1,0).GetValue<std::string>()=="Z" && selected->Collection().GetValue(2,0).GetValue<int64_t>()==2,
        "native group merges collated values while direct and wrapped outputs retain first original spelling");
    const auto null_selected=execute_grouped(con,prepared,"SELECT NULL::VARCHAR COLLATE nocase AS k FROM range(2)");
    check(null_selected->RowCount()==1 && null_selected->Collection().GetValue(0,0).IsNull() &&
        null_selected->Collection().GetValue(1,0).IsNull() && null_selected->Collection().GetValue(2,0).GetValue<int64_t>()==0,
        "NULL grouping preserves original NULL and wrapped output semantics");
    check(execute_grouped(con,prepared,"SELECT NULL::VARCHAR COLLATE nocase AS k WHERE false")->RowCount()==0,
        "empty grouped input does not create a representative row");
    const auto filtered_count=lemo::bind_native_count(con,k)->to_aggregate_expression(false,c::Literal::false_literal());
    auto filter_plan=planning_node<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{
        k,planning_node<c::Alias>(filtered_count,"filtered")},k_input);
    const auto filter_prepared=lemo::prepare_native_aggregate_grouping(con,filter_plan);
    check(planning_cast<const c::Alias>(filter_prepared->aggregate_expressions().back())->child()==filtered_count,
        "group representative adaptation preserves complete aggregate FILTER subtree");
    auto filtered_result=execute_grouped(con,filter_prepared,"SELECT k COLLATE nocase AS k FROM (VALUES ('Z'::VARCHAR),('z')) t(k)");
    check(filtered_result->RowCount()==1 && filtered_result->Collection().GetValue(0,0).GetValue<std::string>()=="Z" &&
        filtered_result->Collection().GetValue(1,0).GetValue<int64_t>()==0,
        "native filtered aggregate still evaluates its original predicate");
    { d::DuckDB other_database(nullptr); d::Connection other(other_database); query(other,"SET threads=1");
        auto restored=execute_grouped(other,prepared,"SELECT k COLLATE nocase AS k FROM (VALUES ('Z'::VARCHAR),('z')) t(k)");
        check(restored->RowCount()==1 && restored->Collection().GetValue(0,0).GetValue<std::string>()=="Z" &&
            restored->Collection().GetValue(1,0).GetValue<std::string>()=="Z" && restored->Collection().GetValue(2,0).GetValue<int64_t>()==2,
            "new engine instance restores prepared group key and original-value aggregate definitions"); }
    const auto default_key=attr("dk",d::LogicalType::VARCHAR);
    const auto default_input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{default_key});
    auto default_plan=planning_node<c::Aggregate>(c::Expression::Children{default_key},c::Aggregate::AggregateList{default_key},default_input);
    const auto default_prepared=lemo::prepare_native_aggregate_grouping(collated,default_plan);
    lemo::CatalystExpressionCompiler default_compiler(con,c::AttributeSeq(default_input->output()));
    rejects([&]{default_compiler.compile(default_prepared->grouping_expressions()[0]);},"binding environment changed");
    auto literal_function=lemo::bind_native_callable(con,"main","length",c::AnnotatedType(d::LogicalType::VARCHAR));
    auto literal_call=planning_node<c::ApplyFunctionExpression>(literal_function,c::Expression::Children{planning_node<c::Literal>(d::Value("abc"))});
    check(literal_call->foldable() && literal_call->resolved() && compiler.evaluate_constant(literal_call).GetValue<int64_t>()==3,
        "ApplyFunctionExpression follows source foldability and executes only through native compiler");
    auto changed_call=planning_cast<const c::ApplyFunctionExpression>(literal_call->with_new_children({planning_node<c::Literal>(d::Value::INTEGER(1))}));
    check(!changed_call->resolved() && changed_call->function()==literal_call->function(),"copy retains function definition but changed input requires rebinding");
    auto extracted=c::PhysicalAggregation::unapply(rewritten);
    check(!extracted->aggregate_expressions.empty(),"native aggregate descriptions feed permanent physical extractor");
}
}

TEST(CatalystNativeAggregate, DistinctCountUsesThePreparedDialectKeyOnly) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        d::DuckDB db(nullptr);
        d::Connection binary(db), trimmed(db);
        lemo::configure_binding_dialect(binary, lemo::SqlDialect::Spark);
        lemo::configure_binding_dialect(trimmed, lemo::SqlDialect::SparkRtrim);
        const auto k = attr("k", d::LogicalType::VARCHAR);
        const auto input = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k});
        for (auto *session : {&binary, &trimmed}) {
            const auto count = lemo::bind_native_count(*session, k);
            const auto distinct = count->to_aggregate_expression(true);
            const auto ordinary = count->to_aggregate_expression();
            const auto plan = planning_node<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{
                planning_node<c::Alias>(distinct, "d"), planning_node<c::Alias>(ordinary, "n")}, input);
            const auto prepared = lemo::prepare_native_aggregate_grouping(*session, plan);
            if (session == &binary) {
                EXPECT_TRUE(prepared == plan);
                EXPECT_THROW(lemo::prepare_native_aggregate_grouping(trimmed, plan), std::invalid_argument);
                continue;
            }
            ASSERT_TRUE(prepared->resolved());
            EXPECT_TRUE(prepared->output()[0]->fast_equals(*plan->output()[0]));
            const auto outputs = prepared->aggregate_expressions();
            EXPECT_TRUE(planning_cast<const c::Alias>(outputs[1])->child() == ordinary);
            const auto call = planning_cast<const c::AggregateExpression>(planning_cast<const c::Alias>(outputs[0])->child());
            ASSERT_TRUE(call && call->is_distinct() && call->result_id() == distinct->result_id());
            const auto fn = planning_cast<const c::NativeAggregateFunction>(call->aggregate_function());
            ASSERT_TRUE(fn && fn->binding_matches_input());
            EXPECT_EQ(lemo::native_count_role(*fn), lemo::NativeCountRole::Arguments);
            const auto key = planning_cast<const c::CollationKey>(fn->children()[0]);
            ASSERT_TRUE(key && key->child() == k);
            EXPECT_EQ(key->data_type(), d::LogicalType::BLOB);
            EXPECT_EQ(key->nullable(), k->nullable());
            EXPECT_TRUE(lemo::prepare_native_aggregate_grouping(*session, prepared) == prepared);
        }
    });
    host.close();
}

TEST(CatalystNativeAggregate, TextExtremaPreserveValuesAndOrderKeysAcrossMerge) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        d::DuckDB db(nullptr);
        d::Connection binary(db), trimmed(db);
        lemo::configure_binding_dialect(binary, lemo::SqlDialect::Spark);
        lemo::configure_binding_dialect(trimmed, lemo::SqlDialect::SparkRtrim);
        const auto k = attr("k", d::LogicalType::VARCHAR);
        // An explicit collation wins over the profile, even on plain ASCII.
        const auto nocase = attr("k", d::LogicalType::VARCHAR_COLLATION("nocase"));
        const auto explicit_max = lemo::bind_native_max(trimmed, nocase);
        EXPECT_EQ(execute(trimmed, explicit_max,
            "SELECT k COLLATE nocase FROM (VALUES ('a '),('a\t')) t(k)").GetValue<std::string>(), "a ");
        lemo::CatalystExpressionCompiler compiler(trimmed, c::AttributeSeq({}));
        const auto varying = compiler.bind_cast(planning_node<c::Cast>(
            planning_node<c::MonotonicallyIncreasingID>(), d::LogicalType::VARCHAR));
        const auto volatile_max = lemo::bind_native_max(trimmed, varying);
        EXPECT_FALSE(lemo::native_source_combinable_aggregate(trimmed, *volatile_max));
        rejects([&] { (void)lemo::restore_native_aggregate_function(trimmed, *volatile_max); },
            "requires a deterministic input slot");
        // Raw TAB sorts before SPACE. Removing only SPACE makes the shorter
        // prefix sort first. Both candidate values exceed the inline limit.
        const std::string prefix = "long-text-prefix";
        const std::string source = " FROM (VALUES (1,'long-text-prefix '),(2,'long-text-prefix\t'),"
            "(1,NULL),(3,NULL)) t(part,k)";
        for (const auto *name : {"min", "max"}) {
            SCOPED_TRACE(name);
            for (auto *session : {&binary, &trimmed}) {
                const bool keyed = session == &trimmed;
                SCOPED_TRACE(keyed);
                const auto fn = lemo::bind_native_catalyst_aggregate(*session, name, {k});
                ASSERT_EQ(fn->children().size(), 1u);
                EXPECT_EQ(fn->definition()->name(), name);
                EXPECT_EQ(fn->data_type(), d::LogicalType::VARCHAR);
                const auto call = lemo::restore_native_aggregate_function(*session, *fn);
                ASSERT_EQ(call->GetChildren().size(), keyed ? 2u : 1u);
                if (keyed) {
                    EXPECT_EQ(call->GetChildren()[1]->GetReturnType(), d::LogicalType::BLOB);
                    EXPECT_EQ(call->Function().GetName().GetIdentifierName(), std::string("arg_") + name + "_null");
                    EXPECT_TRUE(lemo::native_source_combinable_aggregate(*session, *fn));
                    EXPECT_FALSE(fn->definition()->sort_order_irrelevant());
                }
                auto &other = keyed ? binary : trimmed;
                EXPECT_THROW(lemo::restore_native_aggregate_function(other, *fn, true), std::invalid_argument);
                const bool space = (std::string(name) == "min") == keyed;
                const auto expected = prefix + (space ? " " : "\t");
                EXPECT_EQ(execute(*session, fn, "SELECT k" + source).GetValue<std::string>(), expected);
                EXPECT_EQ(execute(*session, fn, "SELECT k" + source, true).GetValue<std::string>(), expected);
                EXPECT_EQ(execute(*session, fn, "SELECT part,k" + source, false, true).GetValue<std::string>(), expected);
                EXPECT_TRUE(execute(*session, fn, "SELECT part,k" + source + " WHERE k IS NULL", false, true).IsNull());
                EXPECT_TRUE(execute(*session, fn, "SELECT k" + source + " WHERE false").IsNull());
                if (keyed) {
                    const auto peer = execute(*session, fn,
                        "SELECT * FROM (VALUES (1,'p '),(2,'p  ')) t(part,k)", false, true).GetValue<std::string>();
                    EXPECT_TRUE(peer == "p " || peer == "p  ");
                }
            }
        }
    });
    host.close();
}

TEST(CatalystNativeAggregate, MixedNumericCorrelationRestoresAndCombinesOriginalSlots) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        d::DuckDB db(nullptr);
        d::Connection connection(db);
        lemo::configure_binding_dialect(connection, lemo::SqlDialect::Postgres);
        const auto x = attr("x", d::LogicalType::INTEGER);
        const auto y = attr("y", d::LogicalType::DECIMAL(6, 2));
        const auto fn = lemo::bind_native_catalyst_aggregate(connection, "corr", {x, y});
        ASSERT_TRUE(fn->binding_matches_input());
        ASSERT_EQ(fn->children().size(), 2U);
        EXPECT_EQ(fn->children()[0]->data_type(), x->data_type());
        EXPECT_EQ(fn->children()[1]->data_type(), y->data_type());
        ASSERT_TRUE(lemo::native_statistical_combinable(connection, *fn));
        const auto restored = lemo::restore_native_aggregate_function(connection, *fn);
        ASSERT_EQ(restored->GetChildren().size(), 2U);
        for (const auto &arg : restored->GetChildren())
            EXPECT_EQ(arg->GetReturnType(), d::LogicalType::DOUBLE);
        const std::string rows = " FROM (VALUES (0,1,1.25),(0,2,2.5),(1,3,3.75),(1,4,5.0),(1,NULL,0)) t(g,x,y)";
        const std::string inputs = "x::INTEGER, y::DECIMAL(6,2)" + rows;
        const auto complete = execute(connection, fn, "SELECT " + inputs);
        const auto combined = execute(connection, fn, "SELECT g::INTEGER, " + inputs, true, true);
        ASSERT_FALSE(complete.IsNull() || combined.IsNull());
        EXPECT_NEAR(complete.GetValue<double>(), 1.0, 1e-12);
        EXPECT_NEAR(combined.GetValue<double>(), complete.GetValue<double>(), 1e-12);
    });
    host.close();
}

TEST(CatalystNativeAggregate, UndefinedStatisticsKeepTheirPolicyAcrossRestore) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        d::DuckDB db(nullptr);
        d::Connection baseline(db), spark(db), pg(db);
        lemo::configure_binding_dialect(spark, lemo::SqlDialect::Spark, lemo::DivisionPolicy::Error);
        lemo::configure_binding_dialect(pg, lemo::SqlDialect::Postgres);
        auto x = attr("x", d::LogicalType::DOUBLE), y = attr("y", d::LogicalType::DOUBLE);
        for (auto *session : {&baseline, &spark, &pg}) {
            const bool spark_default = session == &spark;
            const auto implicit = lemo::bind_native_catalyst_aggregate(*session, "corr", {x, y});
            const auto policy = spark_default ? c::Literal::false_literal() : c::Literal::true_literal();
            const auto overridden = lemo::bind_native_catalyst_aggregate(*session, "corr", {x, y, policy});
            EXPECT_EQ(implicit->definition()->name(), spark_default ? "corr_null" : "corr");
            EXPECT_EQ(overridden->definition()->name(), spark_default ? "corr" : "corr_null");
            EXPECT_EQ(overridden->children().size(), 2U);
            for (const auto &choice : {implicit, overridden}) {
                const auto selected = lemo::aggregate_detail::statistic_selection(*choice);
                ASSERT_TRUE(selected);
                EXPECT_EQ(selected->logical_name, "CORR");
                EXPECT_EQ(selected->native_name, "main." + choice->definition()->name());
                EXPECT_EQ(selected->kernel, lemo::NativeScalarKernel::Aggregate);
            }
            const auto descriptor = [&](const char *name, const char *logical, c::Expression::Children args) {
                SCOPED_TRACE(name);
                const auto fn = lemo::bind_native_catalyst_aggregate(*session, name, args);
                const auto selected = lemo::aggregate_detail::statistic_selection(*fn);
                ASSERT_TRUE(selected);
                EXPECT_EQ(selected->logical_name, logical);
                EXPECT_EQ(selected->native_name, std::string("main.") + name);
                EXPECT_EQ(fn->definition()->name(), name);
                EXPECT_FALSE(fn->definition()->default_result());
                args.push_back(c::Literal::true_literal());
                EXPECT_THROW(lemo::bind_native_catalyst_aggregate(*session, name, args), std::invalid_argument);
            };
            descriptor("skewness_pop", "SKEWNESS", {x});
            descriptor("skewness_pop_nan", "SKEWNESS", {x});
            descriptor("kurtosis_pop", "KURTOSIS", {x});
            descriptor("kurtosis_pop_nan", "KURTOSIS", {x});
            descriptor("stddev_samp_nan", "STDDEV_SAMP", {x});
            descriptor("var_samp_nan", "VAR_SAMP", {x});
            descriptor("covar_samp_nan", "COVAR_SAMP", {x, y});
            descriptor("corr_null", "CORR", {x, y});
            const auto singleton = "SELECT 0 AS part, 1::DOUBLE AS x, 2::DOUBLE AS y";
            const auto result = execute(*session, implicit, singleton, false, true);
            EXPECT_EQ(result.IsNull(), spark_default);
            if (!result.IsNull()) EXPECT_TRUE(std::isnan(result.GetValue<double>()));
            const auto compare_merge = [&](const std::string &source, bool expect_null) {
                const auto columns = "x::DOUBLE, y::DOUBLE FROM " + source;
                const auto merged = execute(*session, implicit, "SELECT part, " + columns, false, true);
                const auto direct = execute(*session, implicit, "SELECT " + columns);
                EXPECT_EQ(direct.IsNull(), expect_null);
                if (!direct.IsNull()) EXPECT_NEAR(direct.GetValue<double>(), 1.0, 1e-12);
                equal(merged, direct, "partial and complete CORR disagree");
            };
            compare_merge("(VALUES (0, 1, 1)) pairs(part, x, y) WHERE false", true);
            compare_merge("(VALUES (0, NULL, NULL), (1, NULL, NULL)) pairs(part, x, y)", true);
            compare_merge("(VALUES (0, 1, 1), (1, 2, 2)) pairs(part, x, y)", false);
            const auto verify = [&](Fn nullable, Fn native, const char *null_name, const char *nan_name) {
                SCOPED_TRACE(nan_name);
                EXPECT_EQ(nullable->definition()->name(), null_name);
                EXPECT_EQ(native->definition()->name(), nan_name);
                EXPECT_FALSE(nullable->fast_equals(*native));
                const auto input = "SELECT 1::DOUBLE AS x, 2::DOUBLE AS y";
                EXPECT_TRUE(execute(*session, nullable, input).IsNull());
                auto value = execute(*session, native, input);
                ASSERT_FALSE(value.IsNull());
                EXPECT_TRUE(std::isnan(value.GetValue<double>()));
                EXPECT_THROW(lemo::restore_native_aggregate_function(session == &spark ? baseline : spark, *native),
                    std::invalid_argument);
            };
            verify(lemo::bind_native_corr(*session, x, y, true), lemo::bind_native_corr(*session, x, y, false),
                "corr_null", "corr");
            verify(lemo::bind_native_covar_samp(*session, x, y, true), lemo::bind_native_covar_samp(*session, x, y, false),
                "covar_samp", "covar_samp_nan");
            verify(lemo::bind_native_var_samp(*session, x, true), lemo::bind_native_var_samp(*session, x, false),
                "var_samp", "var_samp_nan");
            verify(lemo::bind_native_stddev_samp(*session, x, true), lemo::bind_native_stddev_samp(*session, x, false),
                "stddev_samp", "stddev_samp_nan");
            verify(lemo::bind_native_skewness(*session, x, true), lemo::bind_native_skewness(*session, x, false),
                "skewness_pop", "skewness_pop_nan");
            verify(lemo::bind_native_kurtosis(*session, x, true), lemo::bind_native_kurtosis(*session, x, false),
                "kurtosis_pop", "kurtosis_pop_nan");
        }
    });
    host.close();
}

TEST(CatalystNativeAggregate, Run) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        run();
    });
    host.close();
}

TEST(CatalystNativeAggregate, MinByContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        min_by_contracts();
    });
    host.close();
}

TEST(CatalystNativeAggregate, CountCatalogIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        count_catalog_identity();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
