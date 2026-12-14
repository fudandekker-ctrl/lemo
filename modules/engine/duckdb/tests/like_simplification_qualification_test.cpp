// Qualification evidence for fixed Spark 4.0.1 commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e, expressions.scala:751-837
// and the complete LikeSimplificationSuite. Explicit source replacements are
// compared with actual native Like/MultiLike; this file installs no rule.
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include "lemo/native_planning/catalyst_like.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Access=e::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected qualified error");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
    using Stored=typename c::FieldCodec<Attrs>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{GCBase base;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Input>;
    static GCArgs prepare(Access &access,Attrs output){
        auto base=prepare_base(access);
        auto fields=c::FieldCodec<Attrs>::store(access,output);
        return {std::move(base),Fields(std::make_tuple(std::move(fields)))};
    }
public:
    Input(Access &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:Fields fields_;
};
class Inputs final:public e::SparkStrategy{
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Inputs>;
    static GCArgs prepare(Access &access,Bindings bindings){return {Fields(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};}
public:
    Inputs(Access &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:fields_.get<0>())if(access.same_identity(access.local(binding.first),logical))return {access.local(binding.second)};
        return {};
    }
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:Fields fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Planner>;
    static GCArgs prepare(Access &access,Strategies strategies){return {Fields(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};}
public:
    Planner(Access &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    Strategies strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:Fields fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}

using Patterns = c::MultiLikeBase::Patterns;
struct SourcePredicateHelper : c::PredicateHelper {
    using c::PredicateHelper::build_balanced_predicate;
};
Expr text(const std::string &value) { return literal(d::Value(value)); }
Expr boolean_null() { return literal(d::Value(d::LogicalType::BOOLEAN)); }
Expr like(Fixture &f, Expr input, Expr pattern) {
    return lemo::bind_native_like(f.connection, planning_node<c::Like>(input, pattern));
}
Expr predicate(Fixture &f, c::StringPredicateKind kind, Expr input, const std::string &pattern) {
    e::PlanningBorrow<const c::StringPredicate> result;
    switch (kind) {
    case c::StringPredicateKind::StartsWith: result = planning_node<c::StartsWith>(input, text(pattern)); break;
    case c::StringPredicateKind::EndsWith: result = planning_node<c::EndsWith>(input, text(pattern)); break;
    case c::StringPredicateKind::Contains: result = planning_node<c::Contains>(input, text(pattern)); break;
    }
    return lemo::bind_native_string_predicate(f.connection, result);
}
Expr prefix_suffix(Fixture &f, Expr input, const std::string &prefix, const std::string &suffix,
                   int64_t source_utf16_length) {
    auto length = lemo::bind_native_string_unary(f.connection, planning_node<c::Length>(input));
    // Source creates an Int literal. Native Length is BIGINT, so explicitly
    // widen that same numeric threshold; do not replace UTF16 length with UTF8 bytes.
    check(length->data_type() == d::LogicalType::BIGINT, "native Length has its actual BIGINT result");
    auto enough = f.compiler.bind_comparison(planning_node<c::GreaterThanOrEqual>(length,
        literal(d::Value::BIGINT(source_utf16_length))));
    return planning_node<c::And>(enough, planning_node<c::And>(
        predicate(f, c::StringPredicateKind::StartsWith, input, prefix),
        predicate(f, c::StringPredicateKind::EndsWith, input, suffix)));
}
Expr equal(Fixture &f, Expr input, const std::string &value) {
    return f.compiler.bind_equality(planning_node<c::EqualTo>(input, text(value)));
}
e::PlanningBorrow<const c::MultiLikeBase> multi(int kind, Expr input, Patterns patterns) {
    switch (kind) {
    case 0: return planning_node<c::LikeAll>(input, patterns);
    case 1: return planning_node<c::NotLikeAll>(input, patterns);
    case 2: return planning_node<c::LikeAny>(input, patterns);
    case 3: return planning_node<c::NotLikeAny>(input, patterns);
    }
    throw std::logic_error("invalid MultiLike kind");
}
Expr native_multi(Fixture &f, int kind, Expr input, Patterns patterns) {
    return lemo::bind_native_multi_like(f.connection, multi(kind, input, std::move(patterns)));
}
Expr source_multi_replacement(Fixture &f, int kind, Expr input,
                              c::Expression::Children replacements, Patterns remaining) {
    check(!replacements.empty(), "source multi reconstruction has at least one replacement");
    if (kind % 2) for (auto &item : replacements) item = planning_node<c::Not>(item);
    const auto join = [kind](const Expr &left, const Expr &right) -> Expr {
        if (kind < 2) return planning_node<c::And>(left, right);
        return planning_node<c::Or>(left, right);
    };
    auto result = SourcePredicateHelper::build_balanced_predicate(std::move(replacements), join);
    if (!remaining.empty()) result = join(result, native_multi(f, kind, input, std::move(remaining)));
    return result;
}
std::string quoted(const std::string &text) {
    std::string result = "'";
    for (char ch : text) { result += ch; if (ch == '\'') result += '\''; }
    return result + '\'';
}
std::vector<std::string> sql_values(Fixture &f, const std::string &expression, const Rows &rows) {
    std::string sql = "SELECT " + expression + " FROM (VALUES ";
    for (size_t i = 0; i < rows.size(); ++i) {
        if (i) sql += ',';
        sql += '(' + (rows[i][0].IsNull() ? std::string("NULL::VARCHAR") : quoted(rows[i][0].GetValue<std::string>())) + ')';
    }
    sql += ") t(v)";
    auto result = f.connection.Query(sql);
    if (result->HasError()) result->ThrowError();
    std::vector<std::string> values;
    for (size_t i = 0; i < result->RowCount(); ++i) values.push_back(result->Collection().GetValue(0, i).ToString());
    return values;
}
std::vector<std::string> sql_multi_values(Fixture &f,int kind,const Patterns &patterns,const Rows &rows) {
    std::string body=kind<2?"true":"false";
    for(const auto &pattern:patterns){
        std::string term=pattern?"like_escape(v,"+quoted(*pattern)+",chr(92))":"NULL::BOOLEAN";
        if(kind%2)term="NOT ("+term+")";
        body="("+body+(kind<2?" AND ":" OR ")+term+")";
    }
    return sql_values(f,"CASE WHEN v IS NULL THEN NULL ELSE "+body+" END",rows);
}
struct Example { std::string pattern; Expr replacement; };
void normal_source_branches_and_multi(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    Plan leaf = planning_node<c::LocalRelation>(Attrs{input});
    const Rows rows{{"abc"}, {"abcxyz"}, {"xyz"}, {"abcZZdef"}, {"abcdef"}, {"mn"}, {"amnb"},
        {""}, {"a"}, {"aa"}, {"aba"}, {"中文"}, {"中a文"}, {"😀x"}, {d::Value(d::LogicalType::VARCHAR)}};
    // The five source pattern branches, plus the suite's empty equality and
    // minimum-length overlap condition. All thresholds here are explicit BMP lengths.
    const std::vector<Example> examples{
        {"abc%", predicate(f, c::StringPredicateKind::StartsWith, input, "abc")},
        {"%xyz", predicate(f, c::StringPredicateKind::EndsWith, input, "xyz")},
        {"abc%def", prefix_suffix(f, input, "abc", "def", 6)},
        {"%mn%", predicate(f, c::StringPredicateKind::Contains, input, "mn")},
        {"abc", equal(f, input, "abc")}, {"", equal(f, input, "")},
        {"a%a", prefix_suffix(f, input, "a", "a", 2)},
        {"中%文", prefix_suffix(f, input, "中", "文", 2)}};
    for (const auto &example : examples) {
        const auto expected = sql_values(f, "like_escape(v," + quoted(example.pattern) + ",chr(92))", rows);
        check(execute_branch(f, project(like(f, input, text(example.pattern)), leaf), leaf, rows) == expected,
            "original native Like agrees with independent SQL oracle");
        check(execute_branch(f, project(example.replacement, leaf), leaf, rows) == expected,
            "explicit fixed-source replacement agrees in the normal domain");
        for (int kind = 0; kind != 4; ++kind) {
            // Source retains unsimplified NULL and escaped patterns in a
            // residual MultiLike rather than removing them or negating the group.
            const Patterns remainder{std::nullopt, std::string("a\\%"), std::string("%a_b%")};
            Patterns all{example.pattern}; all.insert(all.end(), remainder.begin(), remainder.end());
            auto original = native_multi(f, kind, input, all);
            auto rewritten = source_multi_replacement(f, kind, input, {example.replacement}, remainder);
            check(c::CollapseProject::is_cheap(input), "source MultiLike child qualification is an actual attribute");
            const auto expected_multi=sql_multi_values(f,kind,all,rows);
            check(execute_branch(f, project(original, leaf), leaf, rows) == expected_multi &&
                  execute_branch(f, project(rewritten, leaf), leaf, rows) == expected_multi,
                  "four source MultiLike quantifiers preserve residual NULL/escape patterns");
            auto no_remainder = source_multi_replacement(f, kind, input, {example.replacement}, {});
            const auto expected_singleton=sql_multi_values(f,kind,{example.pattern},rows);
            check(execute_branch(f, project(native_multi(f, kind, input, {example.pattern}), leaf), leaf, rows) == expected_singleton &&
                  execute_branch(f, project(no_remainder, leaf), leaf, rows) == expected_singleton,
                  "SPARK-39251 no-residual source branch preserves NULL and per-pattern NOT");
        }
    }
    for (int kind = 0; kind != 4; ++kind) {
        c::Expression::Children replacements;
        Patterns all;
        for (size_t i = 0; i != 6; ++i) { replacements.push_back(examples[i].replacement); all.push_back(examples[i].pattern); }
        all.push_back(std::nullopt);
        auto original = native_multi(f, kind, input, all);
        auto rewritten = source_multi_replacement(f, kind, input, replacements, {std::nullopt});
        const auto expected=sql_multi_values(f,kind,all,rows);
        check(execute_branch(f, project(original, leaf), leaf, rows) == expected &&
              execute_branch(f, project(rewritten, leaf), leaf, rows) == expected,
              "source balanced multi-predicate reconstruction composes all normal branches");
    }
}
void supplementary_plane_length_counterexample(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    Plan leaf = planning_node<c::LocalRelation>(Attrs{input});
    const Rows rows{{"😀x"}};
    // U+1F600 is one Unicode scalar but two Java UTF16 code units. The fixed
    // source uses prefix.length + suffix.length = 2 + 1, not UTF8String.numChars.
    auto original = like(f, input, text("😀%x"));
    auto source_replacement = prefix_suffix(f, input, "😀", "x", 3);
    check(sql_values(f, "like_escape(v,'😀%x',chr(92))", rows) == std::vector<std::string>{"true"},
        "independent native SQL confirms this string satisfies the original pattern");
    check(sql_values(f, "length(v)", rows) == std::vector<std::string>{"2"},
        "independent native SQL confirms two Unicode characters");
    check(execute_branch(f, project(original, leaf), leaf, rows) == std::vector<std::string>{"true"},
        "original native Task returns TRUE");
    check(execute_branch(f, project(source_replacement, leaf), leaf, rows) == std::vector<std::string>{"false"},
        "fixed-source UTF16 threshold turns TRUE into FALSE on native Task");
}
void null_pattern_error_boundary(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    auto integer = f.compiler.bind_cast(planning_node<c::Cast>(input, d::LogicalType::BIGINT));
    auto throwing_text = f.compiler.bind_cast(planning_node<c::Cast>(integer, d::LogicalType::VARCHAR));
    auto original = like(f, throwing_text, literal(d::Value(d::LogicalType::VARCHAR)));
    auto replacement = boolean_null();
    check(throwing_text->deterministic() && throwing_text->throwable(), "native deterministic child can still throw");
    d::DataChunk chunk;
    chunk.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR});
    chunk.SetChildCardinality(1); chunk.data[0].SetValue(0, d::Value("like_invalid_integer"));
    lemo::CatalystExpressionCompiler compiler(f.connection, c::AttributeSeq({input}));
    auto execute = [&](const Expr &expression) {
        auto native = compiler.compile(expression);
        f.connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*f.connection.context, *native);
            d::Vector output(d::LogicalType::BOOLEAN);
            executor.ExecuteExpression(chunk, output);
            check(output.GetValue(0).IsNull(), "successful NULL-pattern evaluation returns typed NULL");
        });
    };
    rejects([&] { execute(original); }, "Could not convert string");
    execute(replacement);
    // This direct executor result is not a claim that the complete DuckDB
    // optimizer preserves the same failure. Observe the actual Task separately.
    Plan leaf = planning_node<c::LocalRelation>(Attrs{input});
    const Rows rows{{"like_invalid_integer"}};
    bool task_conversion_error = false;
    try {
        check(execute_branch(f, project(original, leaf), leaf, rows) == std::vector<std::string>{"NULL"},
            "successful original NULL-pattern Task returns NULL");
    } catch (const std::exception &error) {
        if (std::string(error.what()).find("Could not convert string") == std::string::npos) throw;
        task_conversion_error = true;
    }
    check(execute_branch(f, project(replacement, leaf), leaf, rows) == std::vector<std::string>{"NULL"},
        "NULL literal Task has no failing child");
    std::cout << "null-pattern Task original=" << (task_conversion_error ? "conversion-error" : "NULL")
              << "; replacement=NULL; direct-native-original=conversion-error\n";
}
void volatile_child_counterexample(Fixture &f) {
    int64_t calls = 0;
    d::ScalarFunction function("like_qualification_probe", d::vector<d::LogicalType>{}, d::LogicalType::VARCHAR,
        [&](d::DataChunk &input, d::ExpressionState &, d::Vector &output) {
            for (d::idx_t i = 0; i < input.size(); ++i) { ++calls; output.SetValue(i, d::Value(calls == 1 ? "ab" : "zz")); }
        });
    function.SetVolatile();
    f.connection.context->RunFunctionInTransaction([&] {
        // Match the fixed engine's ExtensionLoader registration path. The
        // type-only callable binder resolves system.main, not user catalogs.
        d::CreateScalarFunctionInfo info(std::move(function)); info.SetSchema(d::Identifier("main")); info.internal = true;
        auto &database = d::DatabaseInstance::GetDatabase(*f.connection.context);
        auto &catalog = d::Catalog::GetSystemCatalog(database);
        auto transaction = d::CatalogTransaction::GetSystemTransaction(database);
        catalog.CreateFunction(transaction, info);
    });
    auto definition = lemo::bind_native_scalar_function(f.connection, "main", "like_qualification_probe", {});
    auto input = planning_node<c::ApplyFunctionExpression>(definition, c::Expression::Children{});
    check(!input->deterministic() && !c::CollapseProject::is_cheap(input),
        "real native volatile child is not source-MultiLike cheap, but single-Like has no such guard");
    auto original = like(f, input, text("a%b"));
    auto rewritten = prefix_suffix(f, input, "a", "b", 2);
    auto row = attr("unused", false, d::LogicalType::VARCHAR);
    Plan leaf = planning_node<c::LocalRelation>(Attrs{row});
    const Rows rows{{"x"},{"x"},{"x"},{"x"},{"x"},{"x"},{"x"}};
    calls = 0;
    const auto first = execute_branch(f, project(original, leaf), leaf, rows);
    const auto original_calls = calls;
    calls = 0;
    const auto second = execute_branch(f, project(rewritten, leaf), leaf, rows);
    const auto replacement_calls = calls;
    // The native probe returns ab once, then zz. Only ab matches a%b.
    // Original evaluates once for each row; duplicated source operands cannot
    // all observe that one ab result, whichever conjunction child executes first.
    const std::vector<std::string> original_expected{"true", "false", "false", "false", "false", "false", "false"};
    check(first == original_expected && second == std::vector<std::string>(7, "false"),
        "duplicating a real volatile native child changes Task predicate values");
    check(original_calls == 7 && replacement_calls == 21,
        "source prefix-suffix reconstruction evaluates a real volatile native child three times per Task row");
    std::cout << "volatile-child Task original-calls=" << original_calls
              << "; replacement-calls=" << replacement_calls << '\n';
}
} // namespace
int main() {
    try {
        e::PlanningHeapHost host;host.invoke([](Access &) {
        Fixture fixture;
        normal_source_branches_and_multi(fixture);
        supplementary_plane_length_counterexample(fixture);
        null_pattern_error_boundary(fixture);
        volatile_child_counterexample(fixture);
        });host.close();
        std::cout << "LikeSimplification qualification witnesses passed; no production rule installed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
