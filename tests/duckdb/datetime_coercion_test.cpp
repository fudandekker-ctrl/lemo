#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/analysis/datetime_operations.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using cspark::test::planning_node;using cspark::test::planning_cast;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit rejection");
}
E literal(d::Value v) { return planning_node<Literal>(std::move(v)); }
E days() { return literal(d::Value::INTEGER(3)); }
P project(E e) { return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e), "v")}, planning_node<OneRowRelation>()); }
E value(const P &p) { return planning_cast<const Alias>(planning_cast<const Project>(p)->project_list()[0])->child(); }
d::Value query_value(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    check(!result->HasError(), "independent native SQL failed");
    auto chunk = result->Fetch();
    check(chunk && chunk->size() == 1, "oracle row count");
    return chunk->GetValue(0, 0);
}
bool same(const d::Value &a, const d::Value &b) {
    return a.type() == b.type() && a.IsNull() == b.IsNull() && (a.IsNull() || a == b);
}
CastSupport::CastFactory native_factory(const cspark::NativePlanningConnection &owner,LogicalPlan::Attributes attributes={}) {
    auto access=CurrentAccess::get();using Capture=std::tuple<QualifiedNative<cspark::NativePlanningConnection>,LogicalPlan::Attributes>;
    return CastSupport::CastFactory::make(access,Capture{qualify_native(owner),std::move(attributes)},[](PlanningOwnerAccess &,const Capture &captured,E e,d::LogicalType type)->PlanningBorrow<const Cast>{cspark::CatalystExpressionCompiler compiler(*std::get<0>(captured).get().get(),AttributeSeq(std::get<1>(captured)));return compiler.bind_cast(planning_node<Cast>(std::move(e),std::move(type)));});
}
class SourceCoercionBatch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const TypeCoercionRule>> fields;};friend struct cspark::catalyst::NodeFactory<SourceCoercionBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const TypeCoercionRule> rule){return {{access.member(rule)}};}
public:SourceCoercionBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:std::string name()const override{return "SourceDatetimeCoercionBatch";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const TypeCoercionRule>> fields_;
};
class CastCount final:public cspark::execution::PlanningHeapObject{
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<CastCount>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:CastCount(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}mutable size_t value=0;
};
void native_types_and_source_rules() {
    d::DuckDB database(nullptr);
    auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    const auto factory = native_factory(owner);
    for (bool ansi : {false, true}) {
        PlanningBorrow<const TypeCoercionRule> rule;
        if (ansi) rule = planning_node<AnsiDateTimeOperations>(factory, true);
        else rule = planning_node<DateTimeOperations>(factory, true);
        auto batch=planning_node<SourceCoercionBatch>(rule);
        for (const auto &sql_type : {"TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"}) {
            auto start = literal(query_value(connection, std::string("SELECT '2021-01-01 16:37:22'::") + sql_type));
            for (bool subtract : {false, true}) {
                E node = subtract ? E(planning_node<DateSub>(start, days())) : E(planning_node<DateAdd>(start, days()));
                auto original = project(node);
                auto alias = planning_cast<const Alias>(planning_cast<const Project>(original)->project_list()[0]);
                const TreeNodeTag<int> tag{"datetime_cast"}; original->set_tag_value(tag, 7);
                auto result = batch->execute(original);
                auto cast = planning_cast<const Cast>(value(result)->children()[0]);
                check(cast && cast->child() == start && cast->resolved() && cast->data_type() == d::LogicalType::DATE && cast->mode() == CastMode::Native,
                      "source timestamp start cast with real native binding");
                check(value(result)->resolved() && value(result)->children()[1] == node->children()[1], "only startDate changes");
                check(result->output()[0]->expr_id() == alias->expr_id() && result->get_tag_value(tag) == 7 && value(original) == node,
                      "output identity, tags and original tree retained");
                auto sql = std::string("SELECT CAST('2021-01-01 16:37:22'::") + sql_type + " AS DATE) " + (subtract ? "-" : "+") + " 3";
                check(same(compiler.evaluate_constant(value(result)), query_value(connection, sql)), "native result matches independent SQL");
                check(batch->execute(result)->fast_equals(*result), "source fixed-point is idempotent");
            }
        }
        auto pending = project(planning_node<DateAdd>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"start"}), days()));
        check(rule->apply(pending)->fast_equals(*pending), "child readiness guard before helper type read");
        auto analyzed = project(planning_node<DateAdd>(literal(d::Value("2021-01-01")), days())); analyzed->set_analyzed();
        check(rule->apply(analyzed) == analyzed, "analyzed subtrees stay skipped");
    }
    auto start = literal(d::Value("2021-01-01"));
    for (bool subtract : {false, true}) {
        E node = subtract ? E(planning_node<DateSub>(start, days())) : E(planning_node<DateAdd>(start, days()));
        auto ordinary = planning_node<DateTimeOperations>(factory, true)->apply(project(node));
        check(value(ordinary)->resolved() && planning_cast<const Cast>(value(ordinary)->children()[0]), "ordinary source string start branch");
        auto ansi = planning_node<AnsiDateTimeOperations>(factory, true)->apply(project(node));
        check(value(ansi) == node && !value(ansi)->resolved(), "ANSI helper has no direct String-start branch");
    }
    auto null_start = literal(d::Value(d::LogicalType::VARCHAR));
    auto null_result = planning_node<DateTimeOperations>(factory, true)->apply(project(planning_node<DateAdd>(null_start, days())));
    check(compiler.evaluate_constant(value(null_result)).IsNull(), "typed native string NULL cast propagation");
    auto bad = planning_node<DateTimeOperations>(factory, true)->apply(project(planning_node<DateAdd>(literal(d::Value("bad")), days())));
    check(value(bad)->resolved() && value(bad)->throwable(), "type-only binding does not evaluate invalid date text");
    rejects([&] { compiler.evaluate_constant(value(bad)); }, "bad");
    auto wrong_days = planning_node<DateTimeOperations>(factory, true)->apply(project(planning_node<DateAdd>(start, literal(d::Value::BIGINT(3)))));
    check(!value(wrong_days)->resolved(), "start-date coercion does not widen unsupported day count");
}
void provider_contract_and_composition() {
    d::DuckDB database(nullptr); auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto factory = native_factory(owner);
    auto node = planning_node<DateAdd>(literal(d::Value("2021-01-01")), days());
    rejects([&] { planning_node<DateTimeOperations>(CastSupport::CastFactory{}, true)->apply(project(node)); }, "not configured");
    auto untouched = literal(d::Value::INTEGER(1));
    auto untouched_plan = project(untouched);
    check(planning_node<DateTimeOperations>(CastSupport::CastFactory{}, true)->apply(untouched_plan) == untouched_plan, "provider unnecessary outside matching source domain");
    rejects([&] { planning_node<DateTimeOperations>(CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,E e,d::LogicalType t)->PlanningBorrow<const Cast>{return planning_node<Cast>(std::move(e),std::move(t));}),true)->apply(project(node)); }, "incompatible");
    rejects([&] { planning_node<DateTimeOperations>(CastSupport::CastFactory::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<cspark::NativePlanningConnection> &captured,E e,d::LogicalType t)->PlanningBorrow<const Cast>{cspark::CatalystExpressionCompiler compiler(*captured.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(std::move(e),std::move(t),CastMode::Try));}),true)->apply(project(node)); }, "incompatible");
    rejects([&] { planning_node<DateTimeOperations>(CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,E,d::LogicalType)->PlanningBorrow<const Cast>{throw std::runtime_error("provider failure");}),true)->apply(project(node)); }, "provider failure");
    rejects([&] { (void)RuleIdCollection().get_rule_id(planning_node<DateTimeOperations>()->rule_name()); }, "not registered");
    rejects([&] { (void)RuleIdCollection().get_rule_id(planning_node<AnsiDateTimeOperations>()->rule_name()); }, "not registered");
    auto transform = planning_node<DateTimeOperations>(factory)->transform();
    check((*transform(node))->resolved(), "captured helper survives temporary Rule owner");
    auto observations=planning_node<CastCount>();auto &casts=observations->value;
    using Capture=std::tuple<CastSupport::CastFactory,PlanningBorrow<const CastCount>>;auto counted=CastSupport::CastFactory::make(access,Capture{factory,observations},[](PlanningOwnerAccess &,const Capture &captured,E e,d::LogicalType t)->PlanningBorrow<const Cast>{++std::get<1>(captured)->value;return std::get<0>(captured)(std::move(e),std::move(t));});
    auto combined = planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{
        planning_node<DateTimeOperations>(counted), planning_node<AnsiDateTimeOperations>(counted)});
    auto result = planning_node<SourceCoercionBatch>(combined)->execute(project(node));
    check(value(result)->resolved() && casts == 1, "real combined transforms consume previous result in one traversal");
    check(RuleIdCollection(true).get_rule_id(planning_node<DateTimeOperations>()->rule_name()).value() !=
          RuleIdCollection(true).get_rule_id(planning_node<AnsiDateTimeOperations>()->rule_name()).value(), "source distinct rule identities");
}
void column_rows_and_new_binding() {
    d::DuckDB database(nullptr); auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    auto start = planning_node<AttributeReference>("start", d::LogicalType::VARCHAR);
    auto count = planning_node<AttributeReference>("days", d::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({start, count}));
    auto result = planning_node<DateTimeOperations>(native_factory(owner,{start,count}), true)->apply(project(planning_node<DateSub>(start, count)));
    auto native = compiler.compile(value(result));
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR, d::LogicalType::INTEGER}); input.SetChildCardinality(4);
    for (size_t i = 0; i < 4; ++i) {
        input.data[0].SetValue(i, i == 1 ? d::Value(d::LogicalType::VARCHAR) : d::Value("2021-01-01"));
        input.data[1].SetValue(i, i == 2 ? d::Value(d::LogicalType::INTEGER) : d::Value::INTEGER(3));
    }
    d::Vector output(d::LogicalType::DATE);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    auto expected = query_value(connection, "SELECT DATE '2020-12-29'");
    check(same(output.GetValue(0), expected) && output.GetValue(1).IsNull() && output.GetValue(2).IsNull() && same(output.GetValue(3), expected), "real string column cast, date subtraction, NULL and duplicate rows");

}
void producer_lifetime(){
    cspark::execution::PlanningHeapHost host;cspark::execution::PlanningRoot<const Expression> description;std::weak_ptr<d::Connection> producer;
    {d::DuckDB old(nullptr);host.invoke([&](PlanningOwnerAccess &access){auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(old));producer=owner.get();description=access.export_root(value(planning_node<DateTimeOperations>(native_factory(owner),true)->apply(project(planning_node<DateAdd>(literal(d::Value("2021-01-01")),days())))));});host.collect();check(producer.expired(),"Datetime native description releases producer Connection after owner-frame collection");}
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB database(nullptr);d::Connection connection(database);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));check(same(compiler.evaluate_constant(access.borrow(description)),query_value(connection,"SELECT DATE '2021-01-04'")),"native cast/date descriptor restores after producer destruction");});description.reset();host.collect();host.close();
}

}
int main() {
    try { cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{native_types_and_source_rules(); provider_contract_and_composition(); column_rows_and_new_binding();});producer_lifetime(); std::cout << "datetime coercion source contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
