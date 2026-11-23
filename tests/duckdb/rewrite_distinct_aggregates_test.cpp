#include "cspark/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/execution/aggregate/agg_utils.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace e = cspark::execution; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr; using Names = c::Aggregate::AggregateList;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
auto attr(const char *name, d::LogicalType type = d::LogicalType::INTEGER) { return std::make_shared<c::AttributeReference>(name,type); }
auto alias(Expr expr, const char *name) { return std::make_shared<c::Alias>(expr,name); }
auto number(int v) { return std::make_shared<c::Literal>(d::Value::INTEGER(v)); }
// Bound function metadata only. No Max, First or COUNT computation is implemented.
class Function final : public c::AggregateFunction {
public:
    Function(Children children, std::string name, std::shared_ptr<const c::Literal> default_result = {}, bool ignore_nulls = false)
        : children_(std::move(children)), name_(std::move(name)), default_(std::move(default_result)), ignore_nulls_(ignore_nulls) {}
    const Children &children() const override { return children_; }
    d::LogicalType data_type() const override { return children_.empty() ? d::LogicalType::INTEGER : children_[0]->data_type(); }
    c::TypeAnnotationsPtr type_annotations() const override { return children_.empty() ? c::TypeAnnotationsPtr{} : children_[0]->type_annotations(); }
    bool nullable() const override { return true; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state",data_type()}}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::shared_ptr<const c::Literal> default_result() const override { return default_; }
    const std::string &kind() const { return name_; }
    bool ignore_nulls() const { return ignore_nulls_; }
    std::string node_name() const override { return "DistinctRewriteFunctionFixture"; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override { return name_; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &e) const override {
        const auto &o = static_cast<const Function &>(e);
        return name_ == o.name_ && ignore_nulls_ == o.ignore_nulls_ && bool(default_) == bool(o.default_) && (!default_ || default_->fast_equals(*o.default_));
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(name_) ^ size_t(ignore_nulls_) ^ (default_ ? default_->hash_code() : 0); }
    Expr copy_with_children(Children children) const override { return std::make_shared<Function>(children,name_,default_,ignore_nulls_); }
private:
    Children children_; std::string name_; std::shared_ptr<const c::Literal> default_; bool ignore_nulls_;
};
auto aggregate(Expr expr) { return std::dynamic_pointer_cast<const c::AggregateExpression>(expr); }
auto function(const std::shared_ptr<const c::AggregateExpression> &expr) { return std::dynamic_pointer_cast<const Function>(expr->aggregate_function()); }
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:
    explicit Executor(c::RewriteDistinctAggregateBindings bindings) : bindings_(std::move(bindings)) {}
protected:
    std::string name() const override { return "RewriteDistinctAggregateBatch"; }
    std::vector<Batch> batches() const override { return {{"Rewrite DISTINCT",fixed_point(10),{std::make_shared<c::RewriteDistinctAggregates>(bindings_)}}}; }
private: c::RewriteDistinctAggregateBindings bindings_;
};
void run() {
    d::DuckDB db(nullptr); d::Connection con(db);
    auto g = attr("g"), x = attr("x"), y = attr("y"), f = attr("f",d::LogicalType::BOOLEAN);
    c::LogicalPlan::Attributes inputs{g,x,y,f}; auto relation = std::make_shared<c::LocalRelation>(inputs);
    cspark::CatalystExpressionCompiler compiler(con,c::AttributeSeq(inputs));
    c::RewriteDistinctAggregateBindings bindings;
    bindings.equality = [&](const Expr &l,const Expr &r) { return std::dynamic_pointer_cast<const c::EqualTo>(compiler.bind_equality(std::make_shared<c::EqualTo>(l,r))); };
    bindings.max = [](const Expr &child) { return std::make_shared<Function>(c::Expression::Children{child},"Max"); };
    bindings.first = [](const Expr &child,bool ignore_nulls) { check(ignore_nulls,"First must ignore NULLs"); return std::make_shared<Function>(c::Expression::Children{child},"First",nullptr,ignore_nulls); };
    c::RewriteDistinctAggregates rule(bindings); Executor executor(bindings);
    auto da = std::make_shared<Function>(c::Expression::Children{x},"DA")->to_aggregate_expression(true);
    auto dbb = std::make_shared<Function>(c::Expression::Children{y},"DB")->to_aggregate_expression(true);
    auto regular = std::make_shared<Function>(c::Expression::Children{x},"Regular",number(0))->to_aggregate_expression(false,f);
    auto make = [&](c::Expression::Children groups,Names result) { return std::make_shared<c::Aggregate>(groups,result,relation); };
    auto single = make({g},{g,alias(da,"a"),alias(regular,"r")});
    check(rule.apply(single) == single && c::RewriteDistinctAggregates().apply(single) == single,"one DISTINCT set and ordinary aggregate do not need backend bindings or expansion");
    auto cosmetic = x->with_name("COSMETIC");
    auto dc = std::make_shared<Function>(c::Expression::Children{cosmetic},"DC")->to_aggregate_expression(true);
    auto same = make({g},{alias(da,"a"),alias(dc,"c")});
    check(rule.apply(same) == same,"SPARK-40382 cosmetic expressions share semantic ExpressionSet and do not expand");
    auto filtered = std::make_shared<Function>(c::Expression::Children{x},"DA")->to_aggregate_expression(true,f);
    auto source = make({g},{g,alias(filtered,"a"),alias(dbb,"b"),alias(regular,"r")});
    auto rewritten = std::dynamic_pointer_cast<const c::Aggregate>(executor.execute(source));
    auto inner = std::dynamic_pointer_cast<const c::Aggregate>(rewritten->child());
    auto expand = std::dynamic_pointer_cast<const c::Expand>(inner->child());
    check(rewritten && inner && expand && expand->child() == relation && expand->projections().size() == 3 && expand->output().size() == 7,
        "two distinct groups plus regular branch -> two aggregates and three Expand projections");
    check(rewritten->resolved() && inner->resolved() && expand->resolved(),"rewritten permanent logical tree is resolved");
    check(expand->output()[0]->expr_id() == g->expr_id() && !expand->output()[3]->nullable() && expand->output()[3]->name() == "gid" &&
        expand->output()[1]->expr_id() != x->expr_id() && expand->output()[5]->expr_id() != x->expr_id() &&
        expand->output()[1]->expr_id() != expand->output()[5]->expr_id(),"fresh distinct/regular input identities avoid nulled-branch binding collisions");
    check(inner->grouping_expressions().size() == 4 && inner->aggregate_expressions().size() == 6 && rewritten->grouping_expressions().size() == 1,
        "inner groups G+D+gid and emits max conditions plus regular operators; outer groups only G");
    auto max_alias = std::dynamic_pointer_cast<const c::Alias>(inner->aggregate_expressions()[4]);
    auto max_expr = aggregate(max_alias->child());
    check(function(max_expr)->kind() == "Max" && max_expr->aggregate_function()->children()[0] == expand->output()[4],"filtered DISTINCT uses Max of fresh filter input");
    auto final_distinct = aggregate(std::dynamic_pointer_cast<const c::Alias>(rewritten->aggregate_expressions()[1])->child());
    auto condition = std::dynamic_pointer_cast<const c::And>(*final_distinct->filter());
    check(!final_distinct->is_distinct() && final_distinct->result_id() == filtered->result_id() && condition &&
        condition->right()->semantic_equals(*max_alias->to_attribute()),"DISTINCT copy preserves id/mode and filters by gid plus existential Max condition");
    auto default_result = std::dynamic_pointer_cast<const c::Coalesce>(std::dynamic_pointer_cast<const c::Alias>(rewritten->aggregate_expressions()[3])->child());
    auto first_expr = aggregate(default_result->children()[0]);
    check(default_result && default_result->children()[1]->fast_equals(*number(0)) && function(first_expr)->kind() == "First" && function(first_expr)->ignore_nulls(),
        "regular default comes from patched function; First explicitly ignores NULLs");
    auto regular_op = std::dynamic_pointer_cast<const c::Alias>(inner->aggregate_expressions()[5]);
    auto inner_regular = aggregate(regular_op->child());
    check(inner_regular->result_id() == regular->result_id() && inner_regular->aggregate_function()->children()[0] == expand->output()[5] &&
        (*inner_regular->filter())->semantic_equals(*expand->output()[6]),"regular aggregate function and FILTER attributes refer to fresh regular slots");
    check(rule.apply(rewritten)->fast_equals(*rewritten) && executor.execute(rewritten)->fast_equals(*rewritten),"rewrite reaches a stable fixed point");
    // The permanent projections are compiled by the production scalar adapter;
    // DuckDB evaluates NULL/gid/filter/input vectors. Aggregate fixtures are not executed.
    d::DataChunk batch; batch.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::INTEGER,d::LogicalType::BOOLEAN});
    batch.SetChildCardinality(2);
    batch.data[0].SetValue(0,d::Value::INTEGER(10)); batch.data[0].SetValue(1,d::Value::INTEGER(10));
    batch.data[1].SetValue(0,d::Value::INTEGER(2)); batch.data[1].SetValue(1,d::Value(d::LogicalType::INTEGER));
    batch.data[2].SetValue(0,d::Value::INTEGER(3)); batch.data[2].SetValue(1,d::Value::INTEGER(4));
    batch.data[3].SetValue(0,d::Value::BOOLEAN(true)); batch.data[3].SetValue(1,d::Value(d::LogicalType::BOOLEAN));
    for (const auto &projection : expand->projections()) {
        const int gid = std::dynamic_pointer_cast<const c::Literal>(projection[3])->value().GetValue<int>();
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
    struct MarkerHint final : c::AggregateHint {};
    auto hinted_source = std::make_shared<c::Aggregate>(source->grouping_expressions(),source->aggregate_expressions(),relation,std::make_shared<MarkerHint>());
    auto no_hints = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(hinted_source));
    check(!no_hints->hint() && !std::dynamic_pointer_cast<const c::Aggregate>(no_hints->child())->hint(),"source rebuilds both aggregate hints with default None");
    auto struct_type = d::LogicalType::STRUCT({{"field",d::LogicalType::INTEGER}});
    auto annotations = c::TypeAnnotations::struct_type(struct_type, {{"field",d::LogicalType::INTEGER,false,c::MetadataBuilder().put("owner",std::string("schema")).build(),{}}});
    auto structured = std::make_shared<c::AttributeReference>("structured",struct_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    auto structured_fn = std::make_shared<Function>(c::Expression::Children{structured},"StructDistinct")->to_aggregate_expression(true);
    auto struct_relation = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{g,x,structured});
    auto struct_source = std::make_shared<c::Aggregate>(c::Expression::Children{g},Names{alias(da,"a"),alias(structured_fn,"s")},struct_relation);
    auto struct_outer = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(struct_source));
    auto struct_expand = std::dynamic_pointer_cast<const c::Expand>(struct_outer->child()->children()[0]);
    bool saw_struct = false;
    for (const auto &projection : struct_expand->projections()) for (size_t col = 0; col < projection.size(); ++col)
        if (projection[col] == structured) {
            saw_struct = true;
            check(c::same_type_annotations(struct_expand->output()[col]->type_annotations(),annotations),"fresh DISTINCT struct column retains field annotations");
            for (const auto &other_projection : struct_expand->projections())
                check(c::same_type_annotations(other_projection[col]->type_annotations(),annotations),"typed nullification retains nested field metadata and nullability");
        }
    check(saw_struct,"structured DISTINCT key participates in native-type Expand layout");
    auto constant_regular = std::make_shared<Function>(c::Expression::Children{number(1)},"ConstantRegular",number(0))->to_aggregate_expression();
    auto zero_regular = std::make_shared<Function>(c::Expression::Children{},"ZeroArgument",number(0))->to_aggregate_expression();
    auto constants = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(make({g},{alias(da,"a"),alias(dbb,"b"),alias(constant_regular,"r"),alias(zero_regular,"z")})));
    auto constants_inner = std::dynamic_pointer_cast<const c::Aggregate>(constants->child());
    auto constants_expand = std::dynamic_pointer_cast<const c::Expand>(constants_inner->child());
    check(constants_expand->projections().size() == 3 && constants_inner->aggregate_expressions().size() == 6,
        "regular predicate examines wrapper.children: constant/zero-argument functions still get regular branch");
    auto constant_distinct = std::make_shared<Function>(c::Expression::Children{number(1)},"AllFoldable")->to_aggregate_expression(true);
    auto global = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(make({}, {alias(constant_distinct,"c")})));
    auto global_inner = std::dynamic_pointer_cast<const c::Aggregate>(global->child());
    auto global_expand = std::dynamic_pointer_cast<const c::Expand>(global_inner->child());
    auto global_result = aggregate(std::dynamic_pointer_cast<const c::Alias>(global->aggregate_expressions()[0])->child());
    check(global_inner && global_expand->projections().size() == 1 && global_expand->output().size() == 2 &&
        global_result->aggregate_function() == constant_distinct->aggregate_function(),"global constant DISTINCT expands at least first constant but leaves all-foldable function unchanged");
    auto only_filter = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(make({g},{alias(filtered,"f1"),alias(filtered,"f2")})));
    auto filter_inner = std::dynamic_pointer_cast<const c::Aggregate>(only_filter->child());
    auto filter_expand = std::dynamic_pointer_cast<const c::Expand>(filter_inner->child());
    check(filter_expand->output().size() == 5 && filter_inner->aggregate_expressions().size() == 5,
        "duplicate distinct filters produce independent fresh attrs and Max aliases, not premature dedup");
    auto duplicated_result = aggregate(std::dynamic_pointer_cast<const c::Alias>(only_filter->aggregate_expressions()[0])->child());
    auto last_max = std::dynamic_pointer_cast<const c::Alias>(filter_inner->aggregate_expressions().back());
    check(std::dynamic_pointer_cast<const c::And>(*duplicated_result->filter())->right()->semantic_equals(*last_max->to_attribute()),
        "duplicate structural filter map uses last Max output");
    auto six = number(6);
    auto foldable_group = std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(make({g,six},{g,alias(da,"a"),alias(dbb,"b"),alias(std::make_shared<c::Coalesce>(c::Expression::Children{constant_regular,six}),"r")})));
    check(foldable_group->resolved() && foldable_group->aggregate_expressions().back()->exists([&](const Expr &e){return e == six;}),
        "SPARK-49261 grouped literal is not substituted into a function's foldable parameter");
    // Real extractor + AggUtils accept the rewritten filtered DISTINCT as ordinary aggregates.
    auto extracted = c::PhysicalAggregation::unapply(rewritten);
    std::vector<e::aggregate::AggregateExecRequest> phases;
    e::aggregate::AggUtils physical([&](e::aggregate::AggregateExecRequest request) -> e::SparkPlan::Ptr {
        phases.push_back(request);
        return std::make_shared<e::aggregate::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,
            request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child);
    });
    physical.plan_aggregate_without_distinct(extracted->grouping_expressions,extracted->aggregate_expressions,extracted->result_expressions,std::make_shared<e::PlanLater>(extracted->child));
    check(phases.size() == 2 && std::all_of(phases[0].aggregate_expressions.begin(),phases[0].aggregate_expressions.end(),[](const auto &ae){return !ae->is_distinct();}),
        "rewrite feeds permanent extractor and ordinary partial/final planning without losing FILTER");
    rejects([&]{c::RewriteDistinctAggregates().apply(make({g},{alias(filtered,"f")}));},"native Max");
    auto no_first = bindings; no_first.first = {};
    rejects([&]{c::RewriteDistinctAggregates(no_first).apply(make({g},{alias(da,"a"),alias(dbb,"b"),alias(regular,"r")}));},"First(ignoreNulls=true)");
    auto no_equality = bindings; no_equality.equality = {};
    rejects([&]{c::RewriteDistinctAggregates(no_equality).apply(make({g},{alias(da,"a"),alias(dbb,"b")}));},"native equality");
    auto bad_max = bindings;
    bad_max.max = [](const Expr &) { return std::make_shared<Function>(c::Expression::Children{number(0)},"WrongInput"); };
    rejects([&]{c::RewriteDistinctAggregates(bad_max).apply(make({g},{alias(filtered,"f")}));},"incompatible native aggregate");
    auto bad_equality = bindings;
    bad_equality.equality = [](const Expr &l,const Expr &r) { return std::make_shared<c::EqualTo>(l,r); };
    rejects([&]{c::RewriteDistinctAggregates(bad_equality).apply(make({g},{alias(da,"a"),alias(dbb,"b")}));},"incompatible native equality");
    check(source->child() == relation && filtered->is_distinct() && regular->filter(),"source plans and aggregate identities are immutable");
}
}
int main() { try {run(); std::cout << "RewriteDistinctAggregates contracts passed\n";return 0;}
catch(const std::exception &e){std::cerr << e.what() << '\n';return 1;} }
