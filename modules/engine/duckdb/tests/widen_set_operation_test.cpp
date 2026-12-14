#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/widen_set_operation_types.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Finder=WidenSetOperationTypes::FindWiderType;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Error, class Function> void rejects(Function function, const char *message) {
    try { function(); } catch (const Error &error) { check(std::string(error.what()).find(message) != std::string::npos, "unexpected set-operation rejection diagnostic"); return; }
    throw std::runtime_error("expected set-operation coercion rejection");
}
PlanningBorrow<const LocalRelation> relation(std::vector<d::LogicalType> types) {
    LogicalPlan::Attributes output;
    for (size_t i = 0; i < types.size(); ++i)
        output.push_back(planning_node<AttributeReference>("c" + std::to_string(i), types[i]));
    return planning_node<LocalRelation>(std::move(output));
}
// Matches upstream's unresolved ReferenceAllColumns regression fixture.
class AllColumnsFixture final : public ReferenceAllColumns<UnaryNode> {
    struct GCArgs{PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;};
    friend struct lemo::catalyst::NodeFactory<AllColumnsFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child){auto origin=capture_origin();return {std::move(origin),UnaryLike<LogicalPlan>::prepare_children(access,Children{std::move(child)})};}
public:
    AllColumnsFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ReferenceAllColumns(access,std::move(args.origin),std::move(args.children)){}
    bool resolved() const override { return false; }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "AllColumnsFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("all-columns expression arity");
        return planning_node<AllColumnsFixture>(child());
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("all-columns child arity");
        return planning_node<AllColumnsFixture>(children[0]);
    }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Resolution final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const WidenSetOperationTypes>> fields;};
    friend struct lemo::catalyst::NodeFactory<Resolution>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const WidenSetOperationTypes> rule){return {{access.member(rule)}};}
public:
    Resolution(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
    std::string name()const override{return "NativeSetOperationResolutionFixture";}
protected:
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"WideningFixture",fixed_point(10,true),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const WidenSetOperationTypes>> fields_;
};
class Counts final:public lemo::execution::PlanningHeapObject{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Counts>;
    static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Counts(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}mutable size_t queries=0,casts=0;
};
void run() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto finder=Finder::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,const std::vector<AnnotatedType> &inputs)->std::optional<AnnotatedType>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.find_set_operation_type(inputs);});
    auto caster=CastSupport::CastFactory::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &captured,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{lemo::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(std::move(value),std::move(type)));});
    auto rule=planning_node<WidenSetOperationTypes>(finder,caster);
    auto small = relation({d::LogicalType::SMALLINT});
    auto big = relation({d::LogicalType::BIGINT});
    auto raw = planning_node<Union>(small, big);
    auto parent = planning_node<Project>(Project::ProjectList{small->output()[0]}, raw);
    auto result = planning_cast<const Project>(rule->apply(parent));
    auto widened = planning_cast<const Union>(result->child());
    auto projected = planning_cast<const Project>(widened->children()[0]);
    auto alias = planning_cast<const Alias>(projected->project_list()[0]);
    auto cast = planning_cast<const Cast>(alias->child());
    check(widened->resolved() && widened->children().size() == 2 && widened->children()[1] == big && projected->child() == small,
        "only mismatching child receives Project, preserving multi-input structure");
    check(cast && cast->resolved() && alias->name() == small->output()[0]->name() && alias->expr_id() != small->output()[0]->expr_id(),
        "native-bound widening creates fresh Alias with original name");
    check(result->output()[0]->expr_id() == alias->expr_id() && result->missing_input().empty() && result->output()[0]->data_type() == d::LogicalType::BIGINT,
        "new output mapping updates parent references");
    check(rule->apply(result) == result, "already resolved input is a fixed point");
    lemo::CatalystExpressionCompiler local(connection, AttributeSeq(small->output()));
    auto native = local.compile(cast);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::SMALLINT}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::SMALLINT(-5)); input.data[0].SetValue(1, d::Value(d::LogicalType::SMALLINT)); input.data[0].SetValue(2, d::Value::SMALLINT(8));
    d::Vector output(d::LogicalType::BIGINT);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    check(output.GetValue(0).GetValue<int64_t>() == -5 && output.GetValue(1).IsNull() && output.GetValue(2).GetValue<int64_t>() == 8,
        "DuckDB executes complete batch Cast with NULL; no C++ value conversion");
    for (bool all : {false, true}) {
        for (bool difference : {false, true}) {
            LogicalPlan::Ptr operation = difference ? PlanningBorrow<const LogicalPlan>(planning_node<Except>(small, big, all)) :
                PlanningBorrow<const LogicalPlan>(planning_node<Intersect>(small, big, all));
            auto top = planning_node<Project>(Project::ProjectList{small->output()[0]}, operation);
            auto changed = planning_cast<const Project>(rule->apply(top));
            check(changed->child()->resolved() && changed->missing_input().empty(), "Except/Intersect map widened left output to parent");
            check(difference ? planning_cast<const Except>(changed->child())->is_all() == all :
                planning_cast<const Intersect>(changed->child())->is_all() == all, "ALL flag preserved");
        }
    }
    auto huge = relation({d::LogicalType::HUGEINT});
    auto nary = planning_cast<const Union>(rule->apply(planning_node<Union>(LogicalPlan::Children{small, big, huge})));
    check(nary->children().size() == 3 && nary->children()[2] == huge && nary->output()[0]->data_type() == d::LogicalType::HUGEINT, "n-ary union remains n-ary after common type alignment");
    auto wrapper = planning_node<AllColumnsFixture>(raw);
    auto wrapped_parent = planning_node<Project>(Project::ProjectList{small->output()[0]}, wrapper);
    auto wrapped = planning_cast<const Project>(rule->apply(wrapped_parent));
    check(wrapped->output()[0]->expr_id() != small->output()[0]->expr_id() && wrapped->output()[0]->data_type() == d::LogicalType::BIGINT,
        "mapping passes through unresolved ReferenceAllColumns without reading its references");
    auto resolution=planning_node<Resolution>(planning_node<WidenSetOperationTypes>(finder,caster));
    check(resolution->execute(parent)->resolved(), "actual RuleExecutor converges with native type queries and bound Casts");
    const auto left_type = d::LogicalType::STRUCT({{"n", d::LogicalType::SMALLINT}});
    const auto right_type = d::LogicalType::STRUCT({{"n", d::LogicalType::BIGINT}});
    auto left_facts = TypeAnnotations::struct_type(left_type, {{"n", d::LogicalType::SMALLINT, false, MetadataBuilder().put("old", true).build(), {}}});
    auto right_facts = TypeAnnotations::struct_type(right_type, {{"n", d::LogicalType::BIGINT, false, {}, {}}});
    auto left_value = planning_node<AttributeReference>("payload", left_type, false, MetadataBuilder().put("root", true).build(),
        ExprId::new_expr_id(), std::vector<std::string>{}, left_facts);
    auto right_value = planning_node<AttributeReference>("payload", right_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, right_facts);
    auto struct_left = planning_node<LocalRelation>(LogicalPlan::Attributes{left_value});
    auto struct_right = planning_node<LocalRelation>(LogicalPlan::Attributes{right_value});
    auto struct_union = planning_cast<const Union>(rule->apply(planning_node<Union>(struct_left, struct_right)));
    auto generated = struct_union->children()[0]->output()[0];
    check(generated->metadata().empty() && generated->type_annotations() && generated->type_annotations()->fields()[0].metadata.empty() &&
        generated->type_annotations()->fields()[0].data_type == d::LogicalType::BIGINT,
        "widened native complex result preserves target schema facts and source Alias root-metadata behavior");
    const auto mixed = finder({{d::LogicalType::INTEGER}, {d::LogicalType::VARCHAR}});
    check(mixed && mixed->native_type == d::LogicalType::VARCHAR && !compiler.find_unpivot_type({{d::LogicalType::INTEGER}, {d::LogicalType::VARCHAR}}),
        "native setop ForceMax behavior is distinct from Unpivot type query");
    for (const auto &query : {std::string("SELECT 1::SMALLINT UNION ALL SELECT 2::BIGINT"), std::string("SELECT 1::INTEGER UNION ALL SELECT '2'::VARCHAR")}) {
        auto oracle = connection.Query(query); check(!oracle->HasError(), "native set-operation oracle query");
        const auto expected = query.find("SMALLINT") != std::string::npos ? finder({{d::LogicalType::SMALLINT}, {d::LogicalType::BIGINT}}) : mixed;
        check(oracle->GetTypes()[0].EqualsIncludingCollation(expected->native_type), "type-only service agrees with native SQL binder");
    }
    check(lemo::find_native_set_operation_type(connection, {d::LogicalType::SQLNULL, d::LogicalType::SQLNULL}) == d::LogicalType::INTEGER,
        "top-level NULL type becomes native INTEGER");
    check(lemo::find_native_set_operation_type(connection, {d::LogicalType::SQLNULL}, true) == d::LogicalType::SQLNULL,
        "query scope may explicitly retain SQLNULL");
    check(lemo::find_native_set_operation_type(connection, {d::LogicalType::LIST(d::LogicalType::SQLNULL)}) == d::LogicalType::LIST(d::LogicalType::INTEGER),
        "native NULL type exchange recurses through collections");
    rejects<std::invalid_argument>([&] { lemo::find_native_set_operation_type(connection, {}); }, "types are empty");
    rejects<std::invalid_argument>([&] { lemo::find_native_set_operation_type(connection, {d::LogicalType(d::LogicalTypeId::ANY)}); }, "type is incomplete");
    auto missing=planning_node<WidenSetOperationTypes>();
    check(missing->apply(result) == result, "already resolved plans need no backend callbacks");
    rejects<std::logic_error>([&] { missing->apply(raw); }, "native set-operation common type binding is not configured");
    auto by_name = planning_node<Union>(LogicalPlan::Children{small, big}, true, true);
    check(missing->apply(by_name) == by_name, "by-name union delegated to ResolveUnion without premature type queries");
    auto mismatch = planning_node<Union>(LogicalPlan::Children{small, relation({d::LogicalType::BIGINT, d::LogicalType::INTEGER})});
    check(missing->apply(mismatch) == mismatch, "width mismatch remains for analysis validation");
    auto unready = planning_node<Pivot>(std::nullopt, planning_node<Literal>(d::Value(1)), LogicalPlan::Expressions{}, LogicalPlan::Expressions{}, small);
    auto blocked = planning_node<Union>(unready, big);
    check(missing->apply(blocked) == blocked, "unresolved child blocks type queries and output access");
    auto analyzed = planning_node<Union>(small, big); analyzed->set_analyzed();
    check(missing->apply(analyzed) == analyzed, "analyzed subtree skipped");
    auto none=Finder::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::vector<AnnotatedType> &)->std::optional<AnnotatedType>{return {};});
    check(planning_node<WidenSetOperationTypes>(none)->apply(raw) == raw, "no target returns original node without requiring Cast provider");
    auto left = relation({d::LogicalType::SMALLINT, d::LogicalType::INTEGER});
    auto right = relation({d::LogicalType::BIGINT, d::LogicalType::VARCHAR});
    auto partial_finder=Finder::make(access,finder,[](PlanningOwnerAccess &,const Finder &captured,const std::vector<AnnotatedType> &inputs)->std::optional<AnnotatedType>{return inputs[0].native_type==d::LogicalType::SMALLINT?captured(inputs):std::nullopt;});
    auto partial = planning_cast<const Union>(planning_node<WidenSetOperationTypes>(partial_finder,caster)->apply(planning_node<Union>(left, right)));
    check(!partial->resolved() && partial->children()[0]->output()[1] == left->output()[1], "missing target retains that position without fake successful resolution");
    auto observations=planning_node<Counts>();auto &queries=observations->queries;auto &casts=observations->casts;
    using FindCapture=std::tuple<Finder,PlanningBorrow<const Counts>>;auto ordered_finder=Finder::make(access,FindCapture{finder,observations},[](PlanningOwnerAccess &,const FindCapture &captured,const std::vector<AnnotatedType> &inputs)->std::optional<AnnotatedType>{++std::get<1>(captured)->queries;return std::get<0>(captured)(inputs);});
    using CastCapture=std::tuple<CastSupport::CastFactory,PlanningBorrow<const Counts>>;auto ordered_caster=CastSupport::CastFactory::make(access,CastCapture{caster,observations},[](PlanningOwnerAccess &,const CastCapture &captured,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{check(std::get<1>(captured)->queries==2,"all targets selected before any Cast");++std::get<1>(captured)->casts;return std::get<0>(captured)(value,type);});
    planning_node<WidenSetOperationTypes>(ordered_finder,ordered_caster)->apply(planning_node<Union>(left, right));
    check(queries == 2 && casts > 0, "one common type query per position");
    queries = 0; casts = 0;
    auto failure=Finder::make(access,FindCapture{finder,observations},[](PlanningOwnerAccess &,const FindCapture &captured,const std::vector<AnnotatedType> &inputs)->std::optional<AnnotatedType>{if(++std::get<1>(captured)->queries==2)throw std::runtime_error("native binding failed");return std::get<0>(captured)(inputs);});
    rejects<std::runtime_error>([&] { planning_node<WidenSetOperationTypes>(failure,ordered_caster)->apply(planning_node<Union>(left, right)); }, "native binding failed");
    check(casts == 0, "native type failure propagates before building any Cast");
    rejects<std::logic_error>([&] { planning_node<WidenSetOperationTypes>(finder,CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,Expression::Ptr value,d::LogicalType type)->PlanningBorrow<const Cast>{return planning_node<Cast>(value,type);}))->apply(raw); }, "native Cast factory returned an incompatible descriptor");
}
}
int main() {
    try { lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();}); std::cout << "Set-operation widening contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
