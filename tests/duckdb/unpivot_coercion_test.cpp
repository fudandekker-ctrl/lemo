#include "cspark/catalyst/analysis/unpivot_coercion.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected coercion rejection"); }
class Resolution final : public RuleExecutor<LogicalPlan> {
public:
    explicit Resolution(std::shared_ptr<const UnpivotCoercion> rule) : rule_(std::move(rule)) {}
    std::string name() const override { return "NativeUnpivotResolutionFixture"; }
protected:
    std::vector<Batch> batches() const override { return {{"ResolutionSubsetFixture", fixed_point(10,true), {std::make_shared<ResolveUnpivot>(),rule_}}}; }
private:
    const std::shared_ptr<const UnpivotCoercion> rule_;
};
void run() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{});
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto finder = [&](const std::vector<AnnotatedType> &types) { return compiler.find_unpivot_type(types); };
    auto caster = [&](Expression::Ptr value, d::LogicalType type) { return compiler.bind_cast(std::make_shared<Cast>(std::move(value), std::move(type))); };
    auto rule = std::make_shared<UnpivotCoercion>(finder, caster);
    auto small = std::make_shared<Alias>(std::make_shared<Literal>(d::Value::SMALLINT(3)), "small");
    auto big = std::make_shared<Alias>(std::make_shared<Literal>(d::Value::BIGINT(4)), "big");
    const auto make = [&](Unpivot::Values values, std::vector<std::string> names = {"value"}) {
        return std::make_shared<Unpivot>(Unpivot::NamedList{}, std::move(values), std::nullopt, "variable", std::move(names), leaf);
    };
    auto raw = make({{small},{big}});
    auto coerced = std::dynamic_pointer_cast<const Unpivot>(rule->apply(raw));
    auto alias = std::dynamic_pointer_cast<const Alias>(coerced->values()->at(0)[0]);
    auto converted = alias ? std::dynamic_pointer_cast<const Cast>(alias->child()) : nullptr;
    check(converted && alias->name() == small->name() && alias->expr_id() != small->expr_id() && converted->resolved(), "changed type adds fresh name-preserving Alias around native-bound Cast");
    check(coerced->values()->at(1)[0] == big && coerced->values_type_coercioned(), "already matching values remain unchanged");
    check(compiler.evaluate_constant(converted).GetValue<int64_t>() == 3, "cast evaluation belongs to native engine");
    check(rule->apply(coerced) == coerced, "sameType readiness is a fixed point");
    UnpivotCoercion unconfigured;
    check(unconfigured.apply(coerced) == coerced, "already-coerced plans do not require backend callbacks");
    rejects([&]{unconfigured.apply(raw);});
    UnpivotCoercion invalid_factory(finder, [](Expression::Ptr value,d::LogicalType type){return std::make_shared<Cast>(value,type);});
    rejects([&]{invalid_factory.apply(raw);});
    auto bad = compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto bad_value = std::make_shared<Alias>(bad,"bad");
    auto bad_coerced = std::dynamic_pointer_cast<const Unpivot>(rule->apply(make({{bad_value},{big}})));
    check(bad_coerced->values_type_coercioned(), "type-only coercion does not evaluate a throwing input expression");
    rejects([&]{compiler.evaluate_constant(bad_coerced->values()->at(0)[0]);});
    Resolution resolution(rule);
    auto expanded = std::dynamic_pointer_cast<const Expand>(resolution.execute(raw));
    check(expanded && expanded->output()[1]->data_type() == d::LogicalType::BIGINT && expanded->projections().size() == 2, "actual RuleExecutor converges through native coercion then Expand lowering");
    auto text = std::make_shared<Alias>(std::make_shared<Literal>(d::Value("text")), "text");
    auto partial = std::dynamic_pointer_cast<const Unpivot>(rule->apply(make({{small,small},{big,text}}, {"number","mixed"})));
    check(partial->values()->at(0)[0]->data_type() == d::LogicalType::BIGINT && partial->values()->at(0)[1] == small && partial->values()->at(1)[1] == text, "no target retains that position while other positions coerce");
    check(!partial->values_type_coercioned() && !dynamic_cast<const Expand *>(resolution.execute(partial).get()), "incompatible type does not become a fake successful lowering");
    UnpivotCoercion missing;
    check(missing.apply(coerced) == coerced, "unneeded service is not queried");
    rejects([&] { missing.apply(raw); });
    UnpivotCoercion failed([](const std::vector<AnnotatedType> &) -> std::optional<AnnotatedType> { throw std::runtime_error("native failure"); },caster);
    rejects([&] { failed.apply(raw); });
    rejects([&] { rule->apply(make({{small,big},{big}}, {"x","y"})); });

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

    auto left = std::make_shared<AttributeReference>("left",int_tuple,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},left_facts);
    auto right = std::make_shared<AttributeReference>("right",big_tuple,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},right_facts);
    cspark::CatalystExpressionCompiler rows_compiler(connection,AttributeSeq({left,right}));
    UnpivotCoercion rows_rule([&](const auto &inputs){return rows_compiler.find_unpivot_type(inputs);},[&](Expression::Ptr value,d::LogicalType type){return rows_compiler.bind_cast(std::make_shared<Cast>(value,type));});
    auto rows_coerced = std::dynamic_pointer_cast<const Unpivot>(rows_rule.apply(make({{left},{right}})));
    auto output_expr = rows_coerced->values()->at(0)[0];
    auto field = std::make_shared<GetStructField>(output_expr,0);
    check(field->extract_field_name().empty() && field->metadata().empty(), "Cast target annotations reach field extraction through Alias");
    auto result = connection.Query("SELECT row(7::INTEGER),row(8::BIGINT)"); check(!result->HasError(),"native input fixture"); auto chunk = result->Fetch();
    auto native = rows_compiler.compile(field); d::Vector output(d::LogicalType::BIGINT);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);executor.ExecuteExpression(*chunk,output);});
    check(output.GetValue(0).GetValue<int64_t>() == 7, "native tuple widening evaluates actual input batch");
    auto analyzed = make({{small},{big}}); analyzed->set_analyzed(); check(rule->apply(analyzed)==analyzed,"analyzed scope skipped");
}
}
int main(){try{run();std::cout<<"Native Unpivot coercion contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
