#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/unpivot_coercion.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
template<class E, class F> void rejects(F f) { try { f(); } catch (const E &) { return; } throw std::runtime_error("expected coercion rejection"); }
template<class F> void rejects_contract(F f, const char *message) {
    try { f(); }
    catch (const std::logic_error &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected coercion contract diagnostic");
        return;
    }
    throw std::runtime_error("expected coercion contract rejection");
}
class Resolution final : public RuleExecutor<LogicalPlan> {
    struct GCArgs { std::tuple<cppgc::Member<const UnpivotCoercion>,cppgc::Member<const ResolveUnpivot>> fields; };
    friend struct lemo::catalyst::NodeFactory<Resolution>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const UnpivotCoercion> rule) { auto resolve=planning_node<ResolveUnpivot>();return {{access.member(rule),access.member(resolve)}}; }
public:
    Resolution(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
    std::string name() const override { return "NativeUnpivotResolutionFixture"; }
protected:
    std::vector<Batch> batches() const override { auto access=CurrentAccess::get();return {{"ResolutionSubsetFixture",fixed_point(10,true),{access.local(fields_.get<1>()),access.local(fields_.get<0>())}}}; }
private:
    PlanningFields<cppgc::Member<const UnpivotCoercion>,cppgc::Member<const ResolveUnpivot>> fields_;
};
void run() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    auto leaf = planning_node<LocalRelation>(LogicalPlan::Attributes{});
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto finder=UnpivotCoercion::FindWiderType::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,const std::vector<AnnotatedType> &types)->std::optional<AnnotatedType>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.find_unpivot_type(types);});
    auto caster=CastSupport::CastFactory::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(std::move(value),std::move(type)));});
    auto rule = planning_node<UnpivotCoercion>(finder, caster);
    auto small = planning_node<Alias>(planning_node<Literal>(d::Value::SMALLINT(3)), "small");
    auto big = planning_node<Alias>(planning_node<Literal>(d::Value::BIGINT(4)), "big");
    const auto make = [&](Unpivot::Values values, std::vector<std::string> names = {"value"}) {
        return planning_node<Unpivot>(Unpivot::NamedList{}, std::move(values), std::nullopt, "variable", std::move(names), leaf);
    };
    auto raw = make({{small},{big}});
    auto coerced = planning_cast<const Unpivot>(rule->apply(raw));
    auto alias = planning_cast<const Alias>(coerced->values()->at(0)[0]);
    auto converted = alias ? planning_cast<const Cast>(alias->child()) : nullptr;
    check(converted && alias->name() == small->name() && alias->expr_id() != small->expr_id() && converted->resolved(), "changed type adds fresh name-preserving Alias around native-bound Cast");
    check(coerced->values()->at(1)[0] == big && coerced->values_type_coercioned(), "already matching values remain unchanged");
    check(compiler.evaluate_constant(converted).GetValue<int64_t>() == 3, "cast evaluation belongs to native engine");
    check(rule->apply(coerced) == coerced, "sameType readiness is a fixed point");
    auto unconfigured=planning_node<UnpivotCoercion>();
    check(unconfigured->apply(coerced) == coerced, "already-coerced plans do not require backend callbacks");
    rejects_contract([&]{unconfigured->apply(raw);}, "native Unpivot common type binding is not configured");
    auto invalid_factory=planning_node<UnpivotCoercion>(finder,CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{return planning_node<Cast>(value,type);}));
    rejects_contract([&]{invalid_factory->apply(raw);}, "native Cast factory returned an incompatible descriptor");
    auto bad = compiler.bind_cast(planning_node<Cast>(planning_node<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto bad_value = planning_node<Alias>(bad,"bad");
    auto bad_coerced = planning_cast<const Unpivot>(rule->apply(make({{bad_value},{big}})));
    check(bad_coerced->values_type_coercioned(), "type-only coercion does not evaluate a throwing input expression");
    rejects<std::exception>([&]{compiler.evaluate_constant(bad_coerced->values()->at(0)[0]);});
    auto resolution=planning_node<Resolution>(rule);
    auto expanded = planning_cast<const Expand>(resolution->execute(raw));
    check(expanded && expanded->output()[1]->data_type() == d::LogicalType::BIGINT && expanded->projections().size() == 2, "actual RuleExecutor converges through native coercion then Expand lowering");
    auto text = planning_node<Alias>(planning_node<Literal>(d::Value("text")), "text");
    auto partial = planning_cast<const Unpivot>(rule->apply(make({{small,small},{big,text}}, {"number","mixed"})));
    check(partial->values()->at(0)[0]->data_type() == d::LogicalType::BIGINT && partial->values()->at(0)[1] == small && partial->values()->at(1)[1] == text, "no target retains that position while other positions coerce");
    check(!partial->values_type_coercioned() && !planning_cast<const Expand>(resolution->execute(partial)), "incompatible type does not become a fake successful lowering");
    auto failed=planning_node<UnpivotCoercion>(UnpivotCoercion::FindWiderType::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::vector<AnnotatedType> &)->std::optional<AnnotatedType>{throw std::runtime_error("native failure");}),caster);
    rejects<std::runtime_error>([&] { failed->apply(raw); });
    rejects<std::out_of_range>([&] { rule->apply(make({{small,big},{big}}, {"x","y"})); });

    const auto int_tuple = d::LogicalType::TUPLE(d::vector<d::LogicalType>{d::LogicalType::INTEGER});
    const auto big_tuple = d::LogicalType::TUPLE(d::vector<d::LogicalType>{d::LogicalType::BIGINT});
    auto left_facts = TypeAnnotations::struct_type(int_tuple, {{"",d::LogicalType::INTEGER,false,MetadataBuilder().put("left",true).build(),{}}});
    auto right_facts = TypeAnnotations::struct_type(big_tuple, {{"",d::LogicalType::BIGINT,false,MetadataBuilder().put("right",true).build(),{}}});
    auto common = finder({{int_tuple,left_facts},{big_tuple,right_facts}});
    check(common && common->annotations->fields()[0].name.empty() && common->annotations->fields()[0].metadata.empty() && common->annotations->fields()[0].nullable, "new common struct retains logical name, rebuilds metadata, and does not invent cast NOT NULL proof");
    auto same = finder({{int_tuple,left_facts},{int_tuple,left_facts}});
    check(same && same->annotations == left_facts, "identical complete schemas retain metadata identity");
    auto null_common = finder({{d::LogicalType::SQLNULL,{}},{int_tuple,left_facts}});
    check(null_common && null_common->annotations == left_facts, "NULL type does not erase the other input schema");
    auto unknown = finder({{int_tuple,{}},{big_tuple,right_facts}});
    check(unknown && !unknown->annotations, "unknown tuple names remain unknown");
    for (bool array : {false,true}) {
        const auto left_type = array ? d::LogicalType::ARRAY(int_tuple,2) : d::LogicalType::LIST(int_tuple);
        const auto right_type = array ? d::LogicalType::ARRAY(big_tuple,2) : d::LogicalType::LIST(big_tuple);
        auto nested = finder({{left_type,TypeAnnotations::collection(left_type,false,left_facts)}, {right_type,TypeAnnotations::collection(right_type,false,right_facts)}});
        check(nested && nested->annotations && *nested->annotations->contains_null() && nested->annotations->children()[0]->fields()[0].name.empty(), "collection common annotation recurses while conversion NULL proof stays conservative");
    }
    const auto left_map = d::LogicalType::MAP(d::LogicalType::INTEGER,int_tuple), right_map = d::LogicalType::MAP(d::LogicalType::INTEGER,big_tuple);
    auto mapped = finder({{left_map,TypeAnnotations::map(left_map,false,{},left_facts)}, {right_map,TypeAnnotations::map(right_map,false,{},right_facts)}});
    check(mapped && mapped->annotations->children()[1]->fields()[0].name.empty() && *mapped->annotations->contains_null(), "map value common annotation recurses");

    auto left = planning_node<AttributeReference>("left",int_tuple,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},left_facts);
    auto right = planning_node<AttributeReference>("right",big_tuple,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},right_facts);
    lemo::CatalystExpressionCompiler rows_compiler(connection,AttributeSeq({left,right}));
    using RowsCapture=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,LogicalPlan::Attributes>;
    auto rows_cast=CastSupport::CastFactory::make(access,RowsCapture{qualify_native(owner),{left,right}},[](PlanningOwnerAccess &,const RowsCapture &captured,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{lemo::CatalystExpressionCompiler compiler(*std::get<0>(captured).get().get(),AttributeSeq(std::get<1>(captured)));return compiler.bind_cast(planning_node<Cast>(value,type));});
    auto rows_finder=UnpivotCoercion::FindWiderType::make(access,RowsCapture{qualify_native(owner),{left,right}},[](PlanningOwnerAccess &,const RowsCapture &captured,const std::vector<AnnotatedType> &inputs)->std::optional<AnnotatedType>{lemo::CatalystExpressionCompiler compiler(*std::get<0>(captured).get().get(),AttributeSeq(std::get<1>(captured)));return compiler.find_unpivot_type(inputs);});
    auto rows_rule=planning_node<UnpivotCoercion>(rows_finder,rows_cast);
    auto rows_coerced = planning_cast<const Unpivot>(rows_rule->apply(make({{left},{right}})));
    auto output_expr = rows_coerced->values()->at(0)[0];
    auto field = planning_node<GetStructField>(output_expr,0);
    check(field->extract_field_name().empty() && field->metadata().empty(), "Cast target annotations reach field extraction through Alias");
    auto result = connection.Query("SELECT row(7::INTEGER),row(8::BIGINT)"); check(!result->HasError(),"native input fixture"); auto chunk = result->Fetch();
    check(chunk && chunk->size() == 1 && chunk->ColumnCount() == 2, "native input has exactly one two-column row");
    auto native = rows_compiler.compile(field); d::Vector output(d::LogicalType::BIGINT);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);executor.ExecuteExpression(*chunk,output);});
    check(output.GetValue(0).GetValue<int64_t>() == 7, "native tuple widening evaluates actual input batch");
    auto trailing = result->Fetch();
    check(!trailing || trailing->size() == 0, "native input has no trailing rows");
    auto analyzed = make({{small},{big}}); analyzed->set_analyzed(); check(rule->apply(analyzed)==analyzed,"analyzed scope skipped");
}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();});std::cout<<"Native Unpivot coercion contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
