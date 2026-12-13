#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/infer_filters_from_generate.hpp"
#include "lemo/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d = duckdb;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool condition,const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T,class U> auto as(const PlanningBorrow<const U> &node) {
    auto result = planning_cast<const T>(node); check(bool(result),"unexpected generate inference shape"); return result;
}
template<class F> void rejects(F action,const char *part) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(part) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: "+std::string(part));
}
struct Fixture {
    d::DuckDB db{nullptr}; lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));std::shared_ptr<d::Connection>connection=lease.get();
    d::LogicalType element = d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER},{"y",d::LogicalType::INTEGER}});
    AttributePtr input = make<AttributeReference>("a",d::LogicalType::LIST(element));
    LP leaf = make<LocalRelation>(LogicalPlan::Attributes{input});
    lemo::CatalystExpressionCompiler compiler{*connection,AttributeSeq({input})};
    InferFiltersFromGenerateOptions options() {
        InferFiltersFromGenerateOptions result;
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr>;
        Captures captures{qualify_native(lease),input};
        result.bind_comparison=closure<InferFiltersFromGenerateOptions::ComparisonBinder>(captures,[](PlanningOwnerAccess &,const Captures &captures,PlanningBorrow<const BinaryComparison> node){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures)})).bind_comparison(node);});
        result.constraints.null_safe_equality=closure<ConstraintOptions::EqualityFactory>(captures,[](PlanningOwnerAccess &,const Captures &captures,const Expr &a,const Expr &b){return as<EqualNullSafe>(lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures)})).bind_comparison(make<EqualNullSafe>(a,b)));});
        result.projection.candidate_limit = 7; result.projection.empty_to_null_ordering_compatible = true;
        return result;
    }
    Expr positive(const AttributePtr &a,bool legacy=false) {
        return compiler.bind_comparison(make<GreaterThan>(make<Size>(a,legacy),make<Literal>(d::Value::INTEGER(0))));
    }
    auto generate(int kind=0,bool outer=false,Expr value={},LP child={}) {
        if (!value) value=input; if (!child) child=leaf;
        PlanningBorrow<const Generator> generator;
        if (kind==0) generator=make<Explode>(value);
        else if (kind==1) generator=make<PosExplode>(value);
        else generator=make<Inline>(value);
        const auto schema=generator->element_schema_annotations();
        LogicalPlan::Attributes output;
        for (const auto &field:schema->fields()) output.push_back(make<AttributeReference>(field.name,field.data_type,field.nullable));
        return make<Generate>(generator,std::vector<int32_t>{0},outer,"q",output,child);
    }
};
class Host final : public Optimizer {
public:
    private:
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Host>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:
    Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
    using Optimizer::infer_filters_batch;
    std::vector<Batch> default_batches() const override { return {infer_filters_batch()}; }
};
class Unassembled final:public Optimizer{
 struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Unassembled>;
 static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{})};}
public:Unassembled(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
};
void structure() {
    Fixture f; auto options=f.options(); auto rule=make<InferFiltersFromGenerate>(options);
    for (int kind:{0,1,2}) {
        auto before=f.generate(kind); TreeNodeTag<std::string> tag{"generate-inference"}; before->set_tag_value(tag,std::string("kept"));
        auto after=as<Generate>(rule->apply(before)); auto filter=as<Filter>(after->child());
        const ExpressionSet actual(PredicateHelper::split_conjunctive_predicates(filter->condition()));
        check(actual.size()==2 && actual.contains(make<IsNotNull>(f.input)) && actual.contains(f.positive(f.input)),"source infer NULL and empty predicates for all generator kinds");
        check(after->generator()==before->generator() && after->generator_output()==before->generator_output() && after->unrequired_child_index()==before->unrequired_child_index() &&
            after->qualifier()==before->qualifier() && after->get_tag_value(tag)==before->get_tag_value(tag),"Generate copy preserves identity/options/tags");
        check(filter->child()==f.leaf && filter->projection_options().candidate_limit==7 && !filter->projection_options().empty_to_null_ordering_compatible,"query filter snapshot retained without stale ordering proof");
        check(rule->apply(after)==after && before->child()==f.leaf,"no duplicate inferred filters and immutable original");
        auto outer=f.generate(kind,true); check(rule->apply(outer)==outer,"outer generator has no empty-input filter");
        auto literal=make<Literal>(d::Value::LIST(f.element,{}));
        auto foldable=f.generate(kind,false,literal); check(rule->apply(foldable)==foldable,"foldable nonattribute input excluded");
        auto computed=f.generate(kind,false,make<Alias>(f.input,"computed"));
        check(rule->apply(computed)==computed,"nonattribute expression excluded before native factory calls");
        auto full=make<Filter>(make<And>(make<IsNotNull>(f.input),f.positive(f.input)),f.leaf);
        auto existing=f.generate(kind,false,{},full); check(rule->apply(existing)==existing,"preexisting exact child constraints suppress both candidates");
        auto partial=make<Filter>(make<IsNotNull>(f.input),f.leaf);
        auto partial_result=as<Filter>(as<Generate>(rule->apply(f.generate(kind,false,{},partial)))->child());
        check(partial_result->condition()->fast_equals(*f.positive(f.input)),"only missing size predicate inferred");
    }
    auto constructed=make<CreateArray>(Expression::Children{f.input});
    auto array_generate=f.generate(0,false,constructed); check(rule->apply(array_generate)==array_generate,"CreateArray input must not be evaluated repeatedly");
    auto stack=f.compiler.bind_stack(make<Stack>(Expression::Children{
        make<Literal>(d::Value::INTEGER(1)),make<Literal>(d::Value::INTEGER(2))}));
    auto other=make<Generate>(stack,std::vector<int32_t>{},false,std::nullopt,
        LogicalPlan::Attributes{make<AttributeReference>("v",d::LogicalType::INTEGER)},f.leaf);
    check(rule->apply(other)==other,"real Stack is outside source generator eligibility");
    auto missing=f.generate(); rejects([&] { make<InferFiltersFromGenerate>()->apply(missing); },"native comparison binding unavailable");
    auto corrupt=options; corrupt.bind_comparison=closure<InferFiltersFromGenerateOptions::ComparisonBinder>(std::tuple{qualify_native(f.lease),f.input},[](PlanningOwnerAccess &,const std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr> &captures,PlanningBorrow<const BinaryComparison> node){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures)})).bind_comparison(make<LessThan>(node->left(),node->right()));});
    rejects([&] { make<InferFiltersFromGenerate>(corrupt)->apply(f.generate()); },"changed predicate contract");
    auto throwing=options; throwing.bind_comparison=closure<InferFiltersFromGenerateOptions::ComparisonBinder>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,PlanningBorrow<const BinaryComparison>)->PlanningBorrow<const BinaryComparison>{throw std::runtime_error("native binding error");});
    rejects([&] { make<InferFiltersFromGenerate>(throwing)->apply(f.generate()); },"native binding error");
    rejects([&] { rule->apply(nullptr); },"null plan");
    OptimizerServices::Arguments service_args;service_args.generate_comparison=options.bind_comparison;
    service_args.infer_filters={options.constraints,options.conjunction,options.projection};auto services=make<OptimizerServices>(service_args);
    OptimizerSettings settings; settings.services=services; auto host=make<Host>(settings);auto batch=host->infer_filters_batch();
    check(batch.name=="Infer Filters" && batch.strategy.kind==Host::Strategy::Kind::Once && batch.rules.size()==2 &&
        batch.rules[0]->rule_name()=="org.apache.spark.sql.catalyst.optimizer.InferFiltersFromGenerate" && batch.rules[1]->rule_name()=="org.apache.spark.sql.catalyst.optimizer.InferFiltersFromConstraints","original two-rule Once batch");
    check(as<Generate>(host->execute(f.generate()))->child()->exists([](const LP &p) { return dynamic_cast<const Filter *>(&*p); }),"actual default batch component consumes Generate");
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.InferFiltersFromGenerate");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            auto fresh=f.generate();
            check(make<Host>(settings)->execute(fresh)==fresh,"ordinary rule exclusion preserves valid original shape");
        });
    }
    auto disabled_args=service_args;disabled_args.infer_filters.constraints.constraint_propagation_enabled=false;auto disabled=make<OptimizerServices>(std::move(disabled_args));
    settings.services=disabled; settings.rule_executor.testing=true;
    check(as<Generate>(make<Host>(settings)->execute(f.generate(0,false,{},make<LocalRelation>(LogicalPlan::Attributes{f.input}))))->child()->exists([](const LP &p) { return dynamic_cast<const Filter *>(&*p); }),
        "constraint propagation off does not disable source Generate inference; original Once exemption retained");
    rejects([&] { make<Unassembled>()->execute(f.generate()); },"default batches require query-owned OptimizerServices");
}
d::unique_ptr<d::Expression> rebase(d::unique_ptr<d::Expression> expression,const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node) {
        check(ref.Index()<bindings.size(),"native slot bounds"); node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings[ref.Index()]);
    }); return expression;
}
uint64_t unnest_rows(Fixture &f,const std::string &sql,const Expr &condition) {
    d::unique_ptr<d::LogicalOperator> input; auto statements=f.connection->ExtractStatements(sql);
    f.connection->context->RunFunctionInTransaction([&] { d::Planner planner(*f.connection->context); planner.CreatePlan(std::move(statements[0])); input=std::move(planner.plan); });
    input->ResolveOperatorTypes(); const auto bindings=input->GetColumnBindings();
    if (condition) {
        auto filter=d::make_uniq<d::LogicalFilter>(rebase(f.compiler.compile(condition),bindings));
        filter->children.push_back(std::move(input)); input=std::move(filter);
    }
    auto unnest=d::make_uniq<d::LogicalUnnest>(d::TableIndex(100));
    auto value=d::make_uniq<d::BoundUnnestExpression>(f.element);
    value->ChildMutable()=d::make_uniq<d::BoundColumnRefExpression>(f.input->data_type(),bindings[0]);
    unnest->expressions.push_back(std::move(value)); unnest->children.push_back(std::move(input));
    d::vector<d::unique_ptr<d::Expression>> outputs; outputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));
    auto root=d::make_uniq<d::LogicalProjection>(d::TableIndex(101),std::move(outputs)); root->children.push_back(std::move(unnest)); root->ResolveOperatorTypes();
    auto result=f.connection->Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete(); if(result->HasError())result->ThrowError();
    for(d::idx_t i=0;i<result->RowCount();++i)check(result->Collection().GetValue(0,i)==d::Value::INTEGER(1),"native complete unnest row bag");
    return result->RowCount();
}
void native_data() {
    Fixture f;
    const std::string sql="SELECT l a FROM (VALUES (NULL::STRUCT(x INTEGER,y INTEGER)[]),([]::STRUCT(x INTEGER,y INTEGER)[]),([NULL::STRUCT(x INTEGER,y INTEGER)]),([{'x':1,'y':2},{'x':1,'y':2}])) t(l)";
    auto rows=f.connection->Query(sql); if(rows->HasError())rows->ThrowError(); auto chunk=rows->Fetch();
    auto data=std::make_shared<lemo::NativeLocalRelationData>(f.lease,rows->GetTypes(),std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
    auto leaf=make<LocalRelation>(LogicalPlan::Attributes{f.input},lemo::catalyst_local_relation_data(data));
    for(bool legacy:{false,true}) {
        auto options=f.options();options.legacy_size_of_null=legacy;
        auto inferred=as<Filter>(as<Generate>(make<InferFiltersFromGenerate>(options)->apply(f.generate(0,false,{},leaf)))->child())->condition();
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{f.input->data_type()});input.SetChildCardinality(chunk->size());input.data[0].Reference(chunk->data[0]);
        auto native=f.compiler.compile(inferred);
        f.connection->context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*f.connection->context,*native);d::Vector values(d::LogicalType::BOOLEAN);executor.ExecuteExpression(input,values);
            for(size_t i=0;i<4;++i)check(d::Value::NotDistinctFrom(values.GetValue(i),d::Value::BOOLEAN(i>=2)),"NULL/empty removed while NULL element/duplicates retained for both Size modes");
        });
        check(unnest_rows(f,sql,{})==3 && unnest_rows(f,sql,inferred)==3,"complete native filter/unnest pipelines preserve expected three-row bag");
    }
    // The fixed cardinality binder already supports ARRAY and MAP. These
    // validate inference predicates, not a complete MAP/position Task backend.
    for(const auto &type:{d::LogicalType::ARRAY(d::LogicalType::INTEGER,2),d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER)}) {
        auto a=make<AttributeReference>("v",type);
        auto expression=f.compiler.bind_comparison(make<GreaterThan>(make<Size>(a),make<Literal>(d::Value::INTEGER(0))));
        lemo::CatalystExpressionCompiler constants(*f.connection,AttributeSeq(std::vector<AttributePtr>{}));
        auto value=type.id()==d::LogicalTypeId::ARRAY ? d::Value::ARRAY(d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(2)})
            : d::Value::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER,{d::Value::INTEGER(1)},{d::Value::INTEGER(2)});
        auto literal=make<Literal>(value);
        auto bound=expression->transform([&](const Expr &e)->std::optional<Expr> { if(e==a)return literal;return {}; });
        check(constants.evaluate_constant(bound)==d::Value::BOOLEAN(true),"existing native ARRAY/MAP cardinality binding");
    }
}
}

TEST(InferFiltersFromGenerate, Structure) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { structure(); });
}

TEST(InferFiltersFromGenerate, NativeData) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { native_data(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
