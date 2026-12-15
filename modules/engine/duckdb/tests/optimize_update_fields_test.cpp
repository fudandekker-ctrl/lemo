#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/update_fields.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*lease.get();
    lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
    using Stored = typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs { GCBase base; c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs output) {
        auto base = prepare_base(access);
        auto stored = c::FieldCodec<Attrs>::store(access, output);
        return {std::move(base), c::PlanningFields<Stored>(std::make_tuple(std::move(stored)))};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy{
public:
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Bindings &bindings){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};
    }
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};
        return {};
    }
private:const c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Strategies &strategies){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};
    }
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
    std::vector<StrategyPtr> strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
private:const c::PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}



bool same_values(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected) {
    if(actual.size()!=expected.size())return false;
    std::vector<bool> matched(expected.size(),false);
    for(const auto &value:actual) {
        size_t i=0;
        for(;i<expected.size();++i)if(!matched[i]&&value.type().EqualsIncludingCollation(expected[i].type())&&d::Value::NotDistinctFrom(value,expected[i]))break;
        if(i==expected.size())return false;
        matched[i]=true;
    }
    return true;
}

using Ops = c::UpdateFields::Operations;
auto with(const std::string &name, Expr expression, bool sensitive = false) {
    return planning_node<c::WithField>(name, std::move(expression), sensitive);
}
auto update(Fixture &f, Expr input, Ops ops) {
    return f.compiler.bind_update_fields(planning_node<c::UpdateFields>(std::move(input), std::move(ops)));
}
auto rule(Fixture &f) {
    auto access=e::CurrentAccess::get();
    using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>>;
    auto binder=c::OptimizeUpdateFields::Binder::make(access,Captures{c::qualify_native(f.lease)},
        [](e::PlanningOwnerAccess &,const Captures &captures,const e::PlanningBorrow<const c::UpdateFields> &expression)
            -> e::PlanningBorrow<const c::UpdateFields> {
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(captures).get().get(),c::AttributeSeq({}));
            return compiler.bind_update_fields(expression);
        });
    return planning_node<c::OptimizeUpdateFields>(binder);
}
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
    using Fields=c::PlanningFields<StoredBatches>;
    struct GCArgs{Fields fields;};
    friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Fixture &f) {
        Batch batch{"OptimizeUpdateFields",fixed_point(10),{rule(f),planning_node<c::SimplifyExtractValueOps>()}};
        StoredBatches batches;batches.push_back(batch.store(access));
        return {Fields(std::make_tuple(std::move(batches)))};
    }
public:
    Executor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override { return "OptimizeWithFieldsSuite"; }
    std::vector<Batch> batches() const override {
        auto access=e::CurrentAccess::get();std::vector<Batch> result;
        for(const auto &stored:fields_.get<0>())result.push_back(Batch::load(access,stored));return result;
    }
private:const Fields fields_;
};
class Volatile final : public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;c::UnaryLike<c::Expression>::PreparedChildren children;};
    friend struct c::NodeFactory<Volatile>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr child){
        auto origin=capture_origin();auto children=prepare_children(access,Children{std::move(child)});
        return {std::move(origin),std::move(children)};
    }
public:
    Volatile(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "MetadataVolatileFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return planning_node<Volatile>(children.at(0)); }
};
void source_shapes(Fixture &f) {
    const auto type = d::LogicalType::STRUCT({{"a1", d::LogicalType::INTEGER}});
    auto s = attr("s", true, type);
    Plan leaf = planning_node<c::LocalRelation>(Attrs{s});
    auto first = update(f, s, {with("b1", number(4))});
    auto second = update(f, first, {with("c1", number(5))});
    auto third = update(f, second, {with("d1", number(6))});
    for (const auto &expression : std::vector<Expr>{second, third}) {
        auto optimized = planning_node<Executor>(f)->execute(project(expression, leaf));
        auto result = planning_cast<const c::UpdateFields>(value(optimized));
        check(result && result->struct_expr() == s && result->field_ops().size() == (expression == second ? 2 : 3),
            "source two/three adjacent updates combine in order");
    }
    for (bool sensitive : {false, true}) {
        auto raw = planning_node<c::UpdateFields>(s, Ops{with("b1", number(4), sensitive), with("B1", number(5), sensitive)});
        auto changed = rule(f)->optimize_update_fields(raw);
        check(changed.has_value() == !sensitive, "source case sensitive mode preserves distinct names");
        if (changed) {
            const auto &ops = planning_cast<const c::UpdateFields>(*changed)->field_ops();
            auto field = planning_cast<const c::WithField>(ops.at(0));
            check(ops.size() == 1 && field->name() == "B1" && field->val_expr()->semantic_equals(*number(5)), "last spelling/value wins");
        }
        auto exact = planning_node<c::UpdateFields>(s, Ops{with("b1", number(4), sensitive), with("b1", number(5), sensitive)});
        check(rule(f)->optimize_update_fields(exact).has_value(), "source exact duplicate always combines");
    }
    auto ordered = update(f, s, {with("a1", number(3)), with("b1", number(4)), with("a1", number(5))});
    auto result = planning_cast<const c::UpdateFields>(value(planning_node<Executor>(f)->execute(project(ordered, leaf))));
    check(result->field_ops().size() == 2 && planning_cast<const c::WithField>(result->field_ops()[0])->name() == "a1" &&
        result->new_exprs()[0]->semantic_equals(*number(5)), "SPARK-35213 first position and last value");
    auto nonnull = attr("nonnull", false, type);
    auto extracted = planning_node<c::GetStructField>(update(f, nonnull, {with("b1", number(4))}), 1);
    check(value(planning_node<Executor>(f)->execute(project(extracted, planning_node<c::LocalRelation>(Attrs{nonnull}))))->semantic_equals(*number(4)),
        "SPARK-32941 original two-rule batch simplifies updated field extraction");
    auto mixed = planning_node<c::UpdateFields>(s, Ops{with("x", number(1), true), with("X", number(2), false)});
    check(!rule(f)->optimize_update_fields(mixed), "mixed frozen name-resolution modes remain unchanged");
    auto unicode = planning_node<c::UpdateFields>(s, Ops{with("Ä", number(1)), with("ä", number(2))});
    check(!rule(f)->optimize_update_fields(unicode), "native ASCII identifier folding does not merge Unicode distinct names");
    auto dropping = update(f, s, {with("x", number(1)), planning_node<c::DropField>("x"), with("x", number(2))});
    check(!rule(f)->optimize_update_fields(dropping), "WithField dedup does not cross DropField");
    rejects([&] { planning_node<c::OptimizeUpdateFields>()->apply(project(ordered, leaf)); }, "native binding service");
    rejects([&] { planning_node<c::OptimizeUpdateFields>()->apply({}); }, "null OptimizeUpdateFields");
    rejects([&] { planning_node<c::ReplaceUpdateFieldsExpression>()->apply({}); }, "null ReplaceUpdateFieldsExpression");
    auto access=e::CurrentAccess::get();
    using InvalidCaptures=std::tuple<e::PlanningBorrow<const c::UpdateFields>>;
    auto invalid_binder=c::OptimizeUpdateFields::Binder::make(access,InvalidCaptures{ordered},
        [](e::PlanningOwnerAccess &,const InvalidCaptures &captures,const e::PlanningBorrow<const c::UpdateFields> &)
            -> e::PlanningBorrow<const c::UpdateFields> { return std::get<0>(captures); });
    auto invalid=planning_node<c::OptimizeUpdateFields>(invalid_binder);
    rejects([&] { invalid->apply(project(ordered, leaf)); }, "changed the output contract");
    auto volatile_inner = update(f, s, {with("x", planning_node<Volatile>(number(1)))});
    auto volatile_outer = update(f, volatile_inner, {with("x", number(0))});
    check(!rule(f)->optimize_update_fields(volatile_outer), "nested non-deterministic evaluation is retained");
    auto analyzed = project(ordered, leaf); analyzed->set_analyzed();
    check(rule(f)->apply(analyzed) == analyzed, "source resolveExpressions skips analyzed plan");
}
void task_matrix(Fixture &f) {
    for (bool nullable : {false, true}) {
        const auto type = d::LogicalType::STRUCT({{"a1", d::LogicalType::INTEGER}});
        auto s = attr("s", nullable, type), v = attr("v");
        Plan leaf = planning_node<c::LocalRelation>(Attrs{s,v});
        auto row = d::Value::STRUCT({{"a1", d::Value::INTEGER(7)}});
        Rows rows{{row,d::Value::INTEGER(9)},{row,d::Value(d::LogicalType::INTEGER)},{row,d::Value::INTEGER(9)}};
        if (nullable) rows.push_back({d::Value(type),d::Value::INTEGER(9)});
        std::vector<Expr> expressions{
            update(f, update(f, s, {with("b1", v)}), {with("c1", number(5))}),
            update(f, update(f, update(f, s, {with("b1", v)}), {with("c1", number(5))}), {with("d1", number(6))}),
            update(f, s, {with("b1", number(1)), with("B1", v)}),
            update(f, s, {with("a1", number(3)), with("b1", v), with("a1", number(5))}),
            update(f, update(f, s, {with("b1", v)}), {planning_node<c::DropField>("a1"), with("b1", number(5))})};
        const auto i7=d::Value::INTEGER(7),i5=d::Value::INTEGER(5),i6=d::Value::INTEGER(6),i9=d::Value::INTEGER(9);
        const auto ni=d::Value(d::LogicalType::INTEGER);
        const std::vector<std::vector<d::Value>> fixed{
            {d::Value::STRUCT({{"a1",i7},{"b1",i9},{"c1",i5}}),d::Value::STRUCT({{"a1",i7},{"b1",ni},{"c1",i5}})},
            {d::Value::STRUCT({{"a1",i7},{"b1",i9},{"c1",i5},{"d1",i6}}),d::Value::STRUCT({{"a1",i7},{"b1",ni},{"c1",i5},{"d1",i6}})},
            {d::Value::STRUCT({{"a1",i7},{"B1",i9}}),d::Value::STRUCT({{"a1",i7},{"B1",ni}})},
            {d::Value::STRUCT({{"a1",i5},{"b1",i9}}),d::Value::STRUCT({{"a1",i5},{"b1",ni}})},
            {d::Value::STRUCT({{"b1",i5}}),d::Value::STRUCT({{"b1",i5}})}};
        for (size_t index=0;index<expressions.size();++index) {
            const auto &expression=expressions[index];
            auto original = project(expression, leaf);
            auto optimized = planning_node<Executor>(f)->execute(original);
            check(!value(original)->fast_equals(*value(optimized)), "native Task matrix actually rewrites updates");
            auto replaced = planning_node<c::ReplaceUpdateFieldsExpression>()->apply(optimized);
            check(!value(replaced)->tree_pattern_bits().contains_pattern(c::TreePattern::UPDATE_FIELDS), "replacement removes complete UpdateFields chain");
            for (bool empty : {false,true}) {
                const auto data = empty ? Rows{} : rows;
                std::vector<d::Value> expected;
                if(!empty) {
                    expected={fixed[index][0],fixed[index][1],fixed[index][0]};
                    if(nullable)expected.push_back(d::Value(fixed[index][0].type()));
                }
                for(const auto &plan:std::vector<Plan>{original,optimized,replaced})
                    check(same_values(execute_branch(f,plan,leaf,data),expected),
                        "each native update Task matches fixed typed struct fields/NULL/duplicates/empty input");
            }
        }
    }
}
void failure_boundary(Fixture &f) {
    const auto type = d::LogicalType::STRUCT({{"a1", d::LogicalType::INTEGER}});
    auto s = attr("s", true, type), text = attr("text", true, d::LogicalType::VARCHAR);
    Plan leaf = planning_node<c::LocalRelation>(Attrs{s,text});
    auto bad = f.compiler.bind_cast(planning_node<c::Cast>(text, d::LogicalType::INTEGER));
    auto inner = update(f, s, {with("x", bad)});
    auto outer = update(f, inner, {with("x", number(0))});
    auto original = project(outer, leaf);
    auto optimized = planning_node<Executor>(f)->execute(original);
    check(value(optimized) == outer, "nested native errors block chain flattening");
    Rows rows{{d::Value::STRUCT({{"a1", d::Value::INTEGER(7)}}),d::Value("invalid")}};
    rejects([&] { execute_branch(f, original, leaf, rows); }, "Could not convert");
    rejects([&] { execute_branch(f, optimized, leaf, rows); }, "Could not convert");
    // In one update the earlier replacement never reaches native evalExpr.
    auto one = update(f, s, {with("x", bad),with("x", number(0))});
    auto simplified = planning_node<Executor>(f)->execute(project(one, leaf));
    check(planning_cast<const c::UpdateFields>(value(simplified))->field_ops().size() == 1 &&
        same_values(execute_branch(f, project(one, leaf), leaf, rows),{d::Value::STRUCT({{"a1",d::Value::INTEGER(7)},{"x",d::Value::INTEGER(0)}})}) &&
        same_values(execute_branch(f, simplified, leaf, rows),{d::Value::STRUCT({{"a1",d::Value::INTEGER(7)},{"x",d::Value::INTEGER(0)}})}),
        "already overwritten error is not evaluated and yields fixed struct before/after dedup");
}
void typed_null_struct(Fixture &f) {
    const auto nested = d::LogicalType::STRUCT({{"n", d::LogicalType::INTEGER}});
    const auto type = d::LogicalType::STRUCT({{"a1", d::LogicalType::INTEGER},
        {"text", d::LogicalType::VARCHAR}, {"nested", nested}});
    auto base = literal(d::Value(type));
    for (int ordinal = 0; ordinal < 3; ++ordinal) {
        auto field = planning_node<c::GetStructField>(base, ordinal);
        auto native = f.compiler.compile(field);
        const auto expected = d::StructType::GetChildType(type, ordinal);
        auto observed = f.compiler.evaluate_constant(field);
        check(native->GetReturnType().EqualsIncludingCollation(expected) &&
            observed.type().EqualsIncludingCollation(expected) && observed.IsNull(),
            "typed NULL struct extraction preserves exact scalar or nested field type");
    }
    auto present = literal(d::Value::STRUCT({{"a1", d::Value::INTEGER(7)}}));
    check(f.compiler.evaluate_constant(planning_node<c::GetStructField>(present, 0)) == d::Value::INTEGER(7),
        "nonnull positional extraction preserves native value");
    for (int ordinal : {-1, 3}) {
        rejects([&] { f.compiler.compile(planning_node<c::GetStructField>(base, ordinal)); },
            "GetStructField ordinal outside child schema");
    }
    for (bool sensitive : {false, true}) {
        auto original = update(f, base, {with("x", number(4), sensitive), with("x", number(5), sensitive)});
        auto leaf = planning_node<c::LocalRelation>(Attrs{});
        auto optimized = planning_cast<const c::UpdateFields>(value(rule(f)->apply(project(original, leaf))));
        check(optimized && optimized->field_ops().size() == 1 &&
            optimized->data_type() == original->data_type() &&
            same_type_annotations(optimized->type_annotations(), original->type_annotations()),
            "NULL literal update dedup preserves complete bound type and annotations");
        for (const auto &candidate : {original, optimized}) {
            auto evaluated = candidate->eval_expr();
            check(planning_cast<const c::If>(evaluated) && evaluated->data_type() == candidate->data_type(),
                "nullable literal update retains its typed NULL guard");
            auto observed = f.compiler.evaluate_constant(evaluated);
            check(observed.IsNull() && observed.type() == candidate->data_type(),
                "original and optimized literal update both return a typed NULL struct");
        }
    }
}
} // namespace

TEST(CatalystOptimizeUpdateFields, SourceShapes) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        source_shapes(f);
    });
    host.close();
}

TEST(CatalystOptimizeUpdateFields, TaskMatrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        task_matrix(f);
    });
    host.close();
}

TEST(CatalystOptimizeUpdateFields, FailureBoundary) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        failure_boundary(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}

TEST(CatalystOptimizeUpdateFields, TypedNullStruct) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        typed_null_struct(f);
    });
    host.close();
}
