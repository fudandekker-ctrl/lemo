#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr; using Names = c::Aggregate::AggregateList;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
auto attr(const char *name, d::LogicalType type = d::LogicalType::INTEGER) { return planning_node<c::AttributeReference>(name,type); }
auto alias(Expr expr, const char *name) { return planning_node<c::Alias>(expr,name); }
auto number(int v) { return planning_node<c::Literal>(d::Value::INTEGER(v)); }
// Bound function metadata only. No Max, First or COUNT computation is implemented.
class Function final : public c::AggregateFunction {
    using StoredChildren=c::FieldCodec<Children>::Stored;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren,std::string,cppgc::Member<const c::Literal>,bool> fields;};
    friend struct c::NodeFactory<Function>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Children children,std::string name,e::PlanningBorrow<const c::Literal> default_result={},bool ignore_nulls=false){return {capture_origin(),{c::FieldCodec<Children>::store(access,std::move(children)),std::move(name),access.member(default_result),ignore_nulls}};}
public:
    Function(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    c::PlanningChildrenView<const c::Expression> children()const override{return member_view(fields_.get<0>());}
    d::LogicalType data_type()const override{return children().empty()?d::LogicalType::INTEGER:children()[0]->data_type();}
    c::TypeAnnotationsPtr type_annotations()const override{return children().empty()?c::TypeAnnotationsPtr{}:children()[0]->type_annotations();}
    bool nullable()const override{return true;}
    d::LogicalType agg_buffer_schema()const override{return d::LogicalType::STRUCT({{"state",data_type()}});}
    BufferAttributes agg_buffer_attributes()const override{return {};}
    BufferAttributes input_agg_buffer_attributes()const override{return {};}
    e::PlanningBorrow<const c::Literal> default_result()const override{return c::CurrentAccess::get().local(fields_.get<2>());}
    const std::string &kind()const{return fields_.get<1>();}bool ignore_nulls()const{return fields_.get<3>();}
    std::string node_name()const override{return "DistinctRewriteFunctionFixture";}
    std::string arg_string(int32_t)const override{return kind();}
    std::string code_arguments()const override{return kind();}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{AggregateFunction::Trace(visitor);fields_.Trace(visitor);}
protected:
    bool same_parameters(const c::Expression &other)const override{const auto &value=static_cast<const Function&>(other);const auto ours=default_result(),theirs=value.default_result();return kind()==value.kind()&&ignore_nulls()==value.ignore_nulls()&&bool(ours)==bool(theirs)&&(!ours||ours->fast_equals(*theirs));}
    size_t parameter_hash()const override{const auto result=default_result();return std::hash<std::string>{}(kind())^size_t(ignore_nulls())^(result?result->hash_code():0);}
    Expr copy_with_children(Children children)const override{return planning_node<Function>(children,kind(),default_result(),ignore_nulls());}
private:c::PlanningFields<StoredChildren,std::string,cppgc::Member<const c::Literal>,bool> fields_;
};
auto aggregate(Expr expr) { return planning_cast<const c::AggregateExpression>(expr); }
auto function(const e::PlanningBorrow<const c::AggregateExpression> &expr) { return planning_cast<const Function>(expr->aggregate_function()); }
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
    using Stored=c::FieldCodec<c::RewriteDistinctAggregateBindings>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::RewriteDistinctAggregateBindings bindings){return {{c::FieldCodec<c::RewriteDistinctAggregateBindings>::store(access,std::move(bindings))}};}
public:
    Executor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "RewriteDistinctAggregateBatch";}
    std::vector<Batch> batches()const override{auto access=c::CurrentAccess::get();return {{"Rewrite DISTINCT",fixed_point(10),{planning_node<c::RewriteDistinctAggregates>(c::FieldRead<Stored>::read(access,fields_.get<0>()))}}};}
private:c::PlanningFields<Stored> fields_;
};
// Observe the actual PP nodes produced from each original request. No native
// container retains Borrow objects or invents an additional request authority.
class Backend final : public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<std::vector<cppgc::Member<const e::aggregate::SortAggregateExec>>> fields;};
    friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {{std::vector<cppgc::Member<const e::aggregate::SortAggregateExec>>{}}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest request)const override{
        auto value=planning_node<e::aggregate::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child);
        fields_.get<0>().push_back(c::CurrentAccess::get().member(value));return value;
    }
    auto phases()const{return member_view(fields_.get<0>());}
    Expr normalize_key(const Expr &)const override{throw std::logic_error("no normalization in aggregate metadata fixture");}
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &)const override{throw std::logic_error("no default provider in aggregate metadata fixture");}
    bool hash_key_supported(const Expr &)const override{throw std::logic_error("no hash provider in aggregate metadata fixture");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("no ordering provider in aggregate metadata fixture");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{throw std::logic_error("no hints in aggregate metadata fixture");}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<std::vector<cppgc::Member<const e::aggregate::SortAggregateExec>>> fields_;
};
void run() {
    d::DuckDB db(nullptr);auto connection=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));d::Connection &con=*connection.get();
    auto g = attr("g"), x = attr("x"), y = attr("y"), f = attr("f",d::LogicalType::BOOLEAN);
    c::LogicalPlan::Attributes inputs{g,x,y,f}; auto relation = planning_node<c::LocalRelation>(inputs);
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(inputs));
    c::RewriteDistinctAggregateBindings bindings;
    auto access=c::CurrentAccess::get();using Capture=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::LogicalPlan::Attributes>;
    bindings.equality=decltype(bindings.equality)::make(access,Capture{c::qualify_native(connection),inputs},[](e::PlanningOwnerAccess &,const Capture &capture,const Expr &l,const Expr &r)->e::PlanningBorrow<const c::EqualTo>{lemo::CatalystExpressionCompiler compiler(*std::get<0>(capture).get().get(),c::AttributeSeq(std::get<1>(capture)));return planning_cast<const c::EqualTo>(compiler.bind_equality(planning_node<c::EqualTo>(l,r)));});
    bindings.max=decltype(bindings.max)::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const Expr &child)->c::RewriteDistinctAggregateBindings::Function{return planning_node<Function>(c::Expression::Children{child},"Max");});
    bindings.first=decltype(bindings.first)::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const Expr &child,bool ignore_nulls)->c::RewriteDistinctAggregateBindings::Function{check(ignore_nulls,"First must ignore NULLs");return planning_node<Function>(c::Expression::Children{child},"First",nullptr,ignore_nulls);});
    auto rule=planning_node<c::RewriteDistinctAggregates>(bindings);auto executor=planning_node<Executor>(bindings);
    auto da = planning_node<Function>(c::Expression::Children{x},"DA")->to_aggregate_expression(true);
    auto dbb = planning_node<Function>(c::Expression::Children{y},"DB")->to_aggregate_expression(true);
    auto regular = planning_node<Function>(c::Expression::Children{x},"Regular",number(0))->to_aggregate_expression(false,f);
    auto make = [&](c::Expression::Children groups,Names result) { return planning_node<c::Aggregate>(groups,result,relation); };
    auto single = make({g},{g,alias(da,"a"),alias(regular,"r")});
    check(rule->apply(single) == single && planning_node<c::RewriteDistinctAggregates>()->apply(single) == single,"one DISTINCT set and ordinary aggregate do not need backend bindings or expansion");
    auto cosmetic = x->with_name("COSMETIC");
    auto dc = planning_node<Function>(c::Expression::Children{cosmetic},"DC")->to_aggregate_expression(true);
    auto same = make({g},{alias(da,"a"),alias(dc,"c")});
    check(rule->apply(same) == same,"SPARK-40382 cosmetic expressions share semantic ExpressionSet and do not expand");
    auto filtered = planning_node<Function>(c::Expression::Children{x},"DA")->to_aggregate_expression(true,f);
    auto source = make({g},{g,alias(filtered,"a"),alias(dbb,"b"),alias(regular,"r")});
    auto rewritten = planning_cast<const c::Aggregate>(executor->execute(source));
    auto inner = planning_cast<const c::Aggregate>(rewritten->child());
    auto expand = planning_cast<const c::Expand>(inner->child());
    check(rewritten && inner && expand && expand->child() == relation && expand->projections().size() == 3 && expand->output().size() == 7,
        "two distinct groups plus regular branch -> two aggregates and three Expand projections");
    check(rewritten->resolved() && inner->resolved() && expand->resolved(),"rewritten permanent logical tree is resolved");
    check(expand->output()[0]->expr_id() == g->expr_id() && !expand->output()[3]->nullable() && expand->output()[3]->name() == "gid" &&
        expand->output()[1]->expr_id() != x->expr_id() && expand->output()[5]->expr_id() != x->expr_id() &&
        expand->output()[1]->expr_id() != expand->output()[5]->expr_id(),"fresh distinct/regular input identities avoid nulled-branch binding collisions");
    check(inner->grouping_expressions().size() == 4 && inner->aggregate_expressions().size() == 6 && rewritten->grouping_expressions().size() == 1,
        "inner groups G+D+gid and emits max conditions plus regular operators; outer groups only G");
    auto max_alias = planning_cast<const c::Alias>(inner->aggregate_expressions()[4]);
    auto max_expr = aggregate(max_alias->child());
    check(function(max_expr)->kind() == "Max" && max_expr->aggregate_function()->children()[0] == expand->output()[4],"filtered DISTINCT uses Max of fresh filter input");
    auto final_distinct = aggregate(planning_cast<const c::Alias>(rewritten->aggregate_expressions()[1])->child());
    auto condition = planning_cast<const c::And>(*final_distinct->filter());
    check(!final_distinct->is_distinct() && final_distinct->result_id() == filtered->result_id() && condition &&
        condition->right()->semantic_equals(*max_alias->to_attribute()),"DISTINCT copy preserves id/mode and filters by gid plus existential Max condition");
    auto default_result = planning_cast<const c::Coalesce>(planning_cast<const c::Alias>(rewritten->aggregate_expressions()[3])->child());
    auto first_expr = aggregate(default_result->children()[0]);
    check(default_result && default_result->children()[1]->fast_equals(*number(0)) && function(first_expr)->kind() == "First" && function(first_expr)->ignore_nulls(),
        "regular default comes from patched function; First explicitly ignores NULLs");
    auto regular_op = planning_cast<const c::Alias>(inner->aggregate_expressions()[5]);
    auto inner_regular = aggregate(regular_op->child());
    check(inner_regular->result_id() == regular->result_id() && inner_regular->aggregate_function()->children()[0] == expand->output()[5] &&
        (*inner_regular->filter())->semantic_equals(*expand->output()[6]),"regular aggregate function and FILTER attributes refer to fresh regular slots");
    check(rule->apply(rewritten)->fast_equals(*rewritten) && executor->execute(rewritten)->fast_equals(*rewritten),"rewrite reaches a stable fixed point");
    // The permanent projections are compiled by the production scalar adapter;
    // DuckDB evaluates NULL/gid/filter/input vectors. Aggregate fixtures are not executed.
    d::DataChunk batch; batch.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::BOOLEAN});
    batch.SetChildCardinality(2);
    batch.data[0].SetValue(0,d::Value::INTEGER(10)); batch.data[0].SetValue(1,d::Value::INTEGER(10));
    batch.data[1].SetValue(0,d::Value::INTEGER(2)); batch.data[1].SetValue(1,d::Value(d::LogicalType::INTEGER));
    batch.data[2].SetValue(0,d::Value::INTEGER(3)); batch.data[2].SetValue(1,d::Value::INTEGER(4));
    batch.data[3].SetValue(0,d::Value::BOOLEAN(true)); batch.data[3].SetValue(1,d::Value(d::LogicalType::BOOLEAN));
    for (const auto &projection : expand->projections()) {
        const int gid = planning_cast<const c::Literal>(projection[3])->value().GetValue<int>();
        for (size_t col = 0; col < projection.size(); ++col) {
            auto native = compiler.compile(projection[col]); d::Vector output(native->GetReturnType());
            con.context->RunFunctionInTransaction([&] { d::ExpressionExecutor eval(*con.context,*native); eval.ExecuteExpression(batch,output); });
            if (col == 0) check(output.GetValue(0).GetValue<int>() == 10,"group value survives every native projection");
            if (col == 3) check(output.GetValue(0).GetValue<int>() == gid,"gid evaluated by native engine");
            if ((gid == 0 && (col == 1 || col == 2 || col == 4)) || (gid != 0 && col >= 5))
                check(output.GetValue(0).IsNull() && output.GetValue(1).IsNull(),"inactive branch inputs are native typed NULLs");
            if (gid == 0 && col == 5) check(output.GetValue(0).GetValue<int>() == 2 && output.GetValue(1).IsNull(),"regular input remains available despite distinct branch nullification");
        }
    }
    struct MarkerHint final : c::AggregateHint {
        struct GCArgs{};
        static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
        MarkerHint(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:AggregateHint(access){}
    };
    auto hinted_source = planning_node<c::Aggregate>(source->grouping_expressions(),source->aggregate_expressions(),relation,planning_node<MarkerHint>());
    auto no_hints = planning_cast<const c::Aggregate>(rule->apply(hinted_source));
    check(!no_hints->hint() && !planning_cast<const c::Aggregate>(no_hints->child())->hint(),"source rebuilds both aggregate hints with default None");
    auto struct_type = d::LogicalType::STRUCT({{"field",d::LogicalType::INTEGER}});
    auto annotations = c::TypeAnnotations::struct_type(struct_type, {{"field",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("owner",std::string("schema")).build(),{}}});
    auto structured = planning_node<c::AttributeReference>("structured",struct_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    auto structured_fn = planning_node<Function>(c::Expression::Children{structured},"StructDistinct")->to_aggregate_expression(true);
    auto struct_relation = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{g,x,structured});
    auto struct_source = planning_node<c::Aggregate>(c::Expression::Children{g},Names{alias(da,"a"),alias(structured_fn,"s")},struct_relation);
    auto struct_outer = planning_cast<const c::Aggregate>(rule->apply(struct_source));
    auto struct_expand = planning_cast<const c::Expand>(struct_outer->child()->children()[0]);
    bool saw_struct = false;
    for (const auto &projection : struct_expand->projections()) for (size_t col = 0; col < projection.size(); ++col)
        if (projection[col] == structured) {
            saw_struct = true;
            check(c::same_type_annotations(struct_expand->output()[col]->type_annotations(),annotations),"fresh DISTINCT struct column retains field annotations");
            for (const auto &other_projection : struct_expand->projections())
                check(c::same_type_annotations(other_projection[col]->type_annotations(),annotations),"typed nullification retains nested field metadata and nullability");
        }
    check(saw_struct,"structured DISTINCT key participates in native-type Expand layout");
    auto constant_regular = planning_node<Function>(c::Expression::Children{number(1)},"ConstantRegular",number(0))->to_aggregate_expression();
    auto zero_regular = planning_node<Function>(c::Expression::Children{},"ZeroArgument",number(0))->to_aggregate_expression();
    auto constants = planning_cast<const c::Aggregate>(rule->apply(make({g},{alias(da,"a"),alias(dbb,"b"),alias(constant_regular,"r"),alias(zero_regular,"z")})));
    auto constants_inner = planning_cast<const c::Aggregate>(constants->child());
    auto constants_expand = planning_cast<const c::Expand>(constants_inner->child());
    check(constants_expand->projections().size() == 3 && constants_inner->aggregate_expressions().size() == 6,
        "regular predicate examines wrapper.children: constant/zero-argument functions still get regular branch");
    auto constant_distinct = planning_node<Function>(c::Expression::Children{number(1)},"AllFoldable")->to_aggregate_expression(true);
    auto global = planning_cast<const c::Aggregate>(rule->apply(make({}, {alias(constant_distinct,"c")})));
    auto global_inner = planning_cast<const c::Aggregate>(global->child());
    auto global_expand = planning_cast<const c::Expand>(global_inner->child());
    auto global_result = aggregate(planning_cast<const c::Alias>(global->aggregate_expressions()[0])->child());
    check(global_inner && global_expand->projections().size() == 1 && global_expand->output().size() == 2 &&
        global_result->aggregate_function() == constant_distinct->aggregate_function(),"global constant DISTINCT expands at least first constant but leaves all-foldable function unchanged");
    auto only_filter = planning_cast<const c::Aggregate>(rule->apply(make({g},{alias(filtered,"f1"),alias(filtered,"f2")})));
    auto filter_inner = planning_cast<const c::Aggregate>(only_filter->child());
    auto filter_expand = planning_cast<const c::Expand>(filter_inner->child());
    check(filter_expand->output().size() == 5 && filter_inner->aggregate_expressions().size() == 5,
        "duplicate distinct filters produce independent fresh attrs and Max aliases, not premature dedup");
    auto duplicated_result = aggregate(planning_cast<const c::Alias>(only_filter->aggregate_expressions()[0])->child());
    auto last_max = planning_cast<const c::Alias>(filter_inner->aggregate_expressions().back());
    check(planning_cast<const c::And>(*duplicated_result->filter())->right()->semantic_equals(*last_max->to_attribute()),
        "duplicate structural filter map uses last Max output");
    auto six = number(6);
    auto foldable_group = planning_cast<const c::Aggregate>(rule->apply(make({g,six},{g,alias(da,"a"),alias(dbb,"b"),alias(planning_node<c::Coalesce>(c::Expression::Children{constant_regular,six}),"r")})));
    check(foldable_group->resolved() && foldable_group->aggregate_expressions().back()->exists([&](const Expr &e){return e == six;}),
        "SPARK-49261 grouped literal is not substituted into a function's foldable parameter");
    // Real extractor + AggUtils accept the rewritten filtered DISTINCT as ordinary aggregates.
    auto extracted = c::PhysicalAggregation::unapply(rewritten);
    auto backend=planning_node<Backend>();e::aggregate::AggUtils physical(backend);
    physical.plan_aggregate_without_distinct(extracted->grouping_expressions,extracted->aggregate_expressions,extracted->result_expressions,planning_node<e::PlanLater>(extracted->child));
    const auto phases=backend->phases();
    check(phases.size() == 2 && [&]{const auto expressions=phases[0]->aggregate_expressions();return std::all_of(expressions.begin(),expressions.end(),[](const auto &ae){return !ae->is_distinct();});}(),
        "rewrite feeds permanent extractor and ordinary partial/final planning without losing FILTER");
    rejects([&]{planning_node<c::RewriteDistinctAggregates>()->apply(make({g},{alias(filtered,"f")}));},"native Max");
    auto no_first = bindings; no_first.first = {};
    rejects([&]{planning_node<c::RewriteDistinctAggregates>(no_first)->apply(make({g},{alias(da,"a"),alias(dbb,"b"),alias(regular,"r")}));},"First(ignoreNulls=true)");
    auto no_equality = bindings; no_equality.equality = {};
    rejects([&]{planning_node<c::RewriteDistinctAggregates>(no_equality)->apply(make({g},{alias(da,"a"),alias(dbb,"b")}));},"native equality");
    auto bad_max = bindings;
    bad_max.max=decltype(bad_max.max)::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const Expr &)->c::RewriteDistinctAggregateBindings::Function{return planning_node<Function>(c::Expression::Children{number(0)},"WrongInput");});
    rejects([&]{planning_node<c::RewriteDistinctAggregates>(bad_max)->apply(make({g},{alias(filtered,"f")}));},"incompatible native aggregate");
    auto bad_equality = bindings;
    bad_equality.equality=decltype(bad_equality.equality)::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const Expr &l,const Expr &r)->e::PlanningBorrow<const c::EqualTo>{return planning_node<c::EqualTo>(l,r);});
    rejects([&]{planning_node<c::RewriteDistinctAggregates>(bad_equality)->apply(make({g},{alias(da,"a"),alias(dbb,"b")}));},"incompatible native equality");
    check(source->child() == relation && filtered->is_distinct() && regular->filter(),"source plans and aggregate identities are immutable");
}
}
int main() {lemo::test::initialize_planner_conf(); try {lemo::test::physical::owner_run([]{run();}); std::cout << "RewriteDistinctAggregates contracts passed\n";return 0;}
catch(const std::exception &e){std::cerr << e.what() << '\n';return 1;} }
