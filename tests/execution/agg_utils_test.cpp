#include "cspark/execution/aggregate/agg_utils.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace e = cspark::execution; namespace a = e::aggregate; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Names = a::AggUtils::NamedList; using Aggregates = a::AggUtils::AggregateList;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected failure");
}
auto attr(const std::string &name) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto alias(Expr e, const char *name) { return std::make_shared<c::Alias>(e, name); }
// Metadata-only function with two state fields: exercises field ordering and
// offsets without implementing any aggregate values or state transitions.
class Function final : public c::AggregateFunction {
public:
    Function(Children children, std::string tag) : children_(std::move(children)), tag_(std::move(tag)),
        buffers_{attr(tag_ + "_b0"), attr(tag_ + "_b1")}, inputs_{attr(tag_ + "_i0"), attr(tag_ + "_i1")} {}
    Function(Children children, std::string tag, BufferAttributes buffers, BufferAttributes inputs)
        : children_(std::move(children)), tag_(std::move(tag)), buffers_(std::move(buffers)), inputs_(std::move(inputs)) {}
    const Children &children() const override { return children_; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"b0",d::LogicalType::INTEGER},{"b1",d::LogicalType::INTEGER}}); }
    BufferAttributes agg_buffer_attributes() const override { return buffers_; }
    BufferAttributes input_agg_buffer_attributes() const override { return inputs_; }
    std::string node_name() const override { return "AggUtilsFunctionFixture"; }
    std::string arg_string(size_t) const override { return tag_; }
    std::string code_arguments() const override { return tag_; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &e) const override { return tag_ == static_cast<const Function &>(e).tag_; }
    size_t parameter_hash() const override { return std::hash<std::string>{}(tag_); }
    Expr copy_with_children(Children children) const override { return std::make_shared<Function>(children, tag_, buffers_, inputs_); }
private:
    Children children_; std::string tag_; BufferAttributes buffers_, inputs_;
};
void run() {
    auto key = attr("k"), value = attr("v"), other = attr("other");
    auto input = std::make_shared<e::PlanLater>(std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{key, value, other}));
    auto normal_fn = std::make_shared<Function>(c::Expression::Children{value}, "normal");
    auto filter = c::Literal::true_literal();
    auto normal = normal_fn->to_aggregate_expression(false, filter);
    std::vector<a::AggregateExecRequest> calls;
    // Select an explicit real SortAggregate description for structure testing.
    // This is not the production implementation-selection or compute backend.
    a::AggUtils planner([&](a::AggregateExecRequest request) -> e::SparkPlan::Ptr {
        calls.push_back(request);
        check(!request.is_streaming && !request.num_shuffle_partitions, "batch source defaults");
        return std::make_shared<a::SortAggregateExec>(request.required_child_distribution_expressions, request.is_streaming,
            request.num_shuffle_partitions, request.grouping_expressions, request.aggregate_expressions,
            request.aggregate_attributes, request.initial_input_buffer_offset, request.result_expressions, request.child);
    });
    Names results{key, alias(normal, "n")};
    auto plans = planner.plan_aggregate_without_distinct({key}, {normal}, results, input);
    check(plans.size() == 1 && calls.size() == 2 && calls[0].child == input && calls[1].child == plans[0]->children()[0],
        "source ordinary aggregation returns one root and creates Partial then Final");
    check(!calls[0].required_child_distribution_expressions && calls[1].required_child_distribution_expressions->size() == 1 &&
        calls[0].initial_input_buffer_offset == 0 && calls[1].initial_input_buffer_offset == 1, "ordinary distribution and offsets");
    check(calls[0].aggregate_expressions[0]->mode() == c::AggregateMode::Partial && calls[0].aggregate_expressions[0]->filter() &&
        calls[1].aggregate_expressions[0]->mode() == c::AggregateMode::Final && !calls[1].aggregate_expressions[0]->filter(),
        "FILTER retained in Partial and removed in Final");
    check(calls[0].aggregate_attributes.size() == 2 && calls[0].aggregate_attributes[0] == normal_fn->agg_buffer_attributes()[0] &&
        calls[0].result_expressions.size() == 3 && calls[0].result_expressions[1] == normal_fn->input_agg_buffer_attributes()[0] &&
        calls[1].aggregate_attributes[0]->expr_id() == normal->result_id() && calls[1].result_expressions == results,
        "ordinary partial uses buffer attrs and input-buffer output, final uses aggregate result attrs");
    check(calls[0].aggregate_expressions[0]->result_id() == normal->result_id() && calls[1].aggregate_expressions[0]->result_id() == normal->result_id(),
        "ordinary mode copies preserve result identity");
    calls.clear();
    auto global = planner.plan_aggregate_without_distinct({}, {normal}, {alias(normal,"g")}, input);
    check(calls.size() == 2 && !calls[0].required_child_distribution_expressions && calls[1].required_child_distribution_expressions &&
        calls[1].required_child_distribution_expressions->empty() && calls[1].initial_input_buffer_offset == 0 &&
        dynamic_cast<const c::AllTuples *>(global[0]->required_child_distribution()[0].get()), "only global final requires single partition, partial still distributable");
    calls.clear();
    auto complex = std::make_shared<c::Coalesce>(c::Expression::Children{value, other});
    auto literal = std::make_shared<c::Literal>(d::Value::INTEGER(7));
    auto distinct_fn = std::make_shared<Function>(c::Expression::Children{complex, literal}, "distinct");
    auto distinct = distinct_fn->to_aggregate_expression(true);
    auto named_distinct = alias(complex, "distinct_key");
    Names mixed_results{key, alias(normal,"n"), alias(distinct,"d")};
    auto mixed = planner.plan_aggregate_with_one_distinct({key}, {distinct}, {normal}, {complex}, {named_distinct}, mixed_results, input);
    check(mixed.size() == 1 && calls.size() == 4 && calls[0].child == input && mixed[0]->children()[0]->children()[0]->children()[0]->children()[0] == input,
        "source single-distinct path creates exactly four permanent physical nodes");
    check(calls[0].grouping_expressions.size() == 2 && calls[1].grouping_expressions.size() == 2 && calls[2].grouping_expressions.size() == 1 &&
        !calls[0].required_child_distribution_expressions && calls[1].required_child_distribution_expressions->size() == 2 &&
        !calls[2].required_child_distribution_expressions && calls[3].required_child_distribution_expressions->size() == 1,
        "distinct routing uses expanded keys only at dedup merge, then original groups at final");
    check(calls[0].initial_input_buffer_offset == 0 && calls[1].initial_input_buffer_offset == 2 &&
        calls[2].initial_input_buffer_offset == 2 && calls[3].initial_input_buffer_offset == 1, "distinct buffer offsets preserve source expanded-width distinction");
    check(calls[0].aggregate_attributes.size() == 1 && calls[0].aggregate_attributes[0]->expr_id() == normal->result_id(),
        "single-distinct first partial uses result attributes, unlike ordinary partial's buffer attrs");
    check(calls[0].result_expressions.size() == 4 && calls[1].result_expressions.size() == 4 && calls[2].result_expressions.size() == 5 &&
        calls[2].result_expressions[1] == normal_fn->input_agg_buffer_attributes()[0] &&
        calls[2].result_expressions[3] == distinct_fn->input_agg_buffer_attributes()[0], "exact grouping + normal buffers + distinct buffers output layout");
    check(calls[0].aggregate_expressions[0]->filter() && !calls[1].aggregate_expressions[0]->filter() &&
        !calls[2].aggregate_expressions[0]->filter() && !calls[3].aggregate_expressions[0]->filter(), "normal FILTER is evaluated only at its partial stage");
    auto third_distinct = calls[2].aggregate_expressions[1]; auto last_distinct = calls[3].aggregate_expressions[1];
    check(third_distinct->mode() == c::AggregateMode::Partial && last_distinct->mode() == c::AggregateMode::Final &&
        third_distinct->is_distinct() && last_distinct->is_distinct() && !third_distinct->filter() && !last_distinct->filter(), "distinct marker retained as source display identity on rewritten inputs");
    check(third_distinct->result_id() != distinct->result_id() && last_distinct->result_id() != distinct->result_id() &&
        third_distinct->result_id() != last_distinct->result_id() && calls[2].aggregate_attributes[1]->expr_id() == distinct->result_id() &&
        calls[3].aggregate_attributes[1]->expr_id() == distinct->result_id(), "fresh wrappers deliberately bind original distinct output identity");
    check(third_distinct->aggregate_function()->children()[0]->semantic_equals(*named_distinct->to_attribute()) &&
        third_distinct->aggregate_function()->children()[1] == literal && calls[3].result_expressions == mixed_results,
        "canonical distinct expression rewritten to computed attribute; constant argument and final output remain");
    check(distinct_fn->children()[0] == complex && normal->filter(), "original aggregate descriptions remain unchanged");
    calls.clear();
    auto cosmetic = value->with_name("COSMETIC"); auto named_value = alias(value,"dv");
    auto distinct_cosmetic = std::make_shared<Function>(c::Expression::Children{cosmetic}, "cosmetic")->to_aggregate_expression(true);
    planner.plan_aggregate_with_one_distinct({key}, {distinct_cosmetic}, {}, {value}, {named_value}, {alias(distinct_cosmetic,"c")}, input);
    check(calls[2].aggregate_expressions[0]->aggregate_function()->children()[0]->semantic_equals(*named_value->to_attribute()),
        "canonical map matches cosmetic differences instead of raw structural or ExprId-only lookup");
    calls.clear();
    auto duplicate_alias = alias(value,"last_duplicate");
    planner.plan_aggregate_with_one_distinct({key}, {distinct_cosmetic}, {}, {value,value}, {named_value,duplicate_alias}, {}, input);
    check(calls[2].aggregate_expressions[0]->aggregate_function()->children()[0]->semantic_equals(*duplicate_alias->to_attribute()),
        "canonical toMap duplicate key is last-wins");
    calls.clear();
    planner.plan_aggregate_with_one_distinct({}, {distinct_cosmetic}, {}, {value}, {named_value}, {alias(distinct_cosmetic,"x")}, input);
    check(calls.size() == 4 && calls[1].required_child_distribution_expressions->size() == 1 && calls[3].required_child_distribution_expressions->empty(),
        "global distinct dedup remains distributed by distinct key before necessary single final");
    calls.clear();
    auto da = std::make_shared<Function>(c::Expression::Children{value,other}, "da")->to_aggregate_expression(true);
    auto db = std::make_shared<Function>(c::Expression::Children{other,value}, "db")->to_aggregate_expression(true);
    auto named_other = alias(other,"d_other");
    planner.plan_aggregate_with_one_distinct({key},{da,db},{},{value,other},{named_value,named_other},{alias(da,"da"),alias(db,"db")},input);
    check(calls.size() == 4 && calls[2].aggregate_expressions.size() == 2 &&
        calls[2].aggregate_expressions[0]->aggregate_function()->children()[0]->semantic_equals(*named_value->to_attribute()) &&
        calls[2].aggregate_expressions[1]->aggregate_function()->children()[0]->semantic_equals(*named_other->to_attribute()),
        "same DISTINCT set with argument reordering keeps function argument order and shares four-layer path");
    auto session_key = key->with_metadata(c::MetadataBuilder().put("spark.sessionWindow",false).build());
    calls.clear();
    rejects([&] { planner.plan_aggregate_without_distinct({session_key},{normal},results,input); }, "session-window");
    check(calls.empty(), "session marker is checked by presence, even false, before creating incomplete plans");
    rejects([&] { planner.plan_aggregate_with_one_distinct({session_key},{distinct},{normal},{complex},{named_distinct},mixed_results,input); }, "session-window");
    auto filtered_distinct = distinct_fn->to_aggregate_expression(true, filter);
    rejects([&] { planner.plan_aggregate_with_one_distinct({key},{filtered_distinct},{normal},{complex},{named_distinct},mixed_results,input); }, "RewriteDistinctAggregates");
    auto constant_distinct = std::make_shared<Function>(c::Expression::Children{literal},"constant")->to_aggregate_expression(true);
    rejects([&] { planner.plan_aggregate_with_one_distinct({}, {constant_distinct}, {}, {}, {}, {}, input); }, "RewriteDistinctAggregates");
    rejects([&] { planner.plan_aggregate_with_one_distinct({key},{distinct},{},{complex},{},{},input); }, "equal lengths");
    rejects([&] { planner.plan_aggregate_with_one_distinct({key},{normal},{},{value},{named_value},{},input); }, "Non-distinct aggregate");
    rejects([&] { a::AggUtils missing(a::AggUtils::NodeFactory{}); }, "explicit native");
    // Real Aggregation strategy -> PhysicalAggregation -> AggUtils -> physical
    // nodes. Integer fixture keys need no floating-point value normalization.
    std::vector<Expr> normalized_keys;
    e::Aggregation strategy([&](a::AggregateExecRequest request) -> e::SparkPlan::Ptr {
        calls.push_back(request);
        return std::make_shared<a::SortAggregateExec>(request.required_child_distribution_expressions, request.is_streaming,
            request.num_shuffle_partitions, request.grouping_expressions, request.aggregate_expressions,
            request.aggregate_attributes, request.initial_input_buffer_offset, request.result_expressions, request.child);
    }, [&](const Expr &key) -> Expr { normalized_keys.push_back(key); return key; });
    const auto logical_input = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{key,value,other});
    const auto make_plan = [&](Names output, c::Expression::Children groups = {}) {
        return std::make_shared<c::Aggregate>(std::move(groups), std::move(output), logical_input);
    };
    calls.clear();
    auto strategy_plans = strategy.apply(make_plan({key,alias(normal,"n")},{key}));
    check(strategy_plans.size()==1 && calls.size()==2 && normalized_keys.size()==1 &&
        calls[1].required_child_distribution_expressions->size()==1,
        "batch Aggregation delegates grouped normal functions to exact two-phase path");
    auto deferred = std::dynamic_pointer_cast<const e::PlanLater>(calls[0].child);
    check(deferred && deferred->plan()==logical_input,"strategy defers only extracted child through PlanLater");
    calls.clear(); normalized_keys.clear();
    auto same_distinct=normal_fn->to_aggregate_expression(true);
    auto second_same=std::make_shared<Function>(c::Expression::Children{value},"another")->to_aggregate_expression(true);
    strategy.apply(make_plan({alias(same_distinct,"d"),alias(second_same,"d2"),alias(normal,"n")}));
    check(calls.size()==4 && normalized_keys.size()==1 && calls[3].required_child_distribution_expressions->empty(),
        "same semantic DISTINCT set shares four-phase path; global final has AllTuples requirement");
    calls.clear();
    auto another_set=std::make_shared<Function>(c::Expression::Children{other},"other")->to_aggregate_expression(true);
    rejects([&]{strategy.apply(make_plan({alias(same_distinct,"d"),alias(another_set,"other")}));},"RewriteDistinctAggregates");
    check(calls.empty(),"multiple DISTINCT sets fail before constructing any physical node");
    check(strategy.apply(logical_input).empty(),"non-aggregate plans are not consumed");
    e::Aggregation alias_strategy([&](a::AggregateExecRequest request) -> e::SparkPlan::Ptr {
        calls.push_back(request);
        return std::make_shared<a::SortAggregateExec>(request.required_child_distribution_expressions, request.is_streaming,
            request.num_shuffle_partitions, request.grouping_expressions, request.aggregate_expressions,
            request.aggregate_attributes, request.initial_input_buffer_offset, request.result_expressions, request.child);
    }, [](const Expr &input) -> Expr { return std::make_shared<c::Coalesce>(c::Expression::Children{input}); });
    calls.clear();
    alias_strategy.apply(make_plan({key,alias(normal,"n")},{key}));
    check(calls[0].grouping_expressions[0]->expr_id()==key->expr_id() && calls[0].grouping_expressions[0]->name()==key->name() &&
        std::dynamic_pointer_cast<const c::Alias>(calls[0].grouping_expressions[0]),
        "non-named normalized grouping key preserves original source name and ExprId");
    e::Aggregation absent({}, {});
    check(absent.apply(logical_input).empty() && absent.apply(std::make_shared<c::Project>(Names{key}, logical_input)).empty(),
        "absent aggregate collaborators do not consume unrelated leaf/project plans");
    rejects([&] { absent.apply(make_plan({key}, {key})); }, "explicit native");
    e::Aggregation missing_normalize([](a::AggregateExecRequest request) -> e::SparkPlan::Ptr {
        return std::make_shared<a::SortAggregateExec>(request.required_child_distribution_expressions, request.is_streaming,
            request.num_shuffle_partitions, request.grouping_expressions, request.aggregate_expressions,
            request.aggregate_attributes, request.initial_input_buffer_offset, request.result_expressions, request.child);
    }, {});
    check(missing_normalize.apply(logical_input).empty(), "normalization is not required for a non-Aggregate");
    rejects([&] { missing_normalize.apply(make_plan({key}, {key})); }, "explicit backend");
    std::vector<int> factory_sequence;
    e::Aggregation stateful([index = 0, &factory_sequence](a::AggregateExecRequest request) mutable -> e::SparkPlan::Ptr {
        factory_sequence.push_back(++index);
        return std::make_shared<a::SortAggregateExec>(request.required_child_distribution_expressions, request.is_streaming,
            request.num_shuffle_partitions, request.grouping_expressions, request.aggregate_expressions,
            request.aggregate_attributes, request.initial_input_buffer_offset, request.result_expressions, request.child);
    }, [](const Expr &key) { return key; });
    check(stateful.apply(logical_input).empty() && factory_sequence.empty(), "non-Aggregate never invokes the native factory");
    stateful.apply(make_plan({key}, {key}));
    stateful.apply(make_plan({key}, {key}));
    check(factory_sequence == std::vector<int>({1,2,3,4}), "delaying construction preserves provider state across repeated apply");
    a::AggUtils null_factory([](a::AggregateExecRequest) -> e::SparkPlan::Ptr { return {}; });
    rejects([&] { null_factory.plan_aggregate_without_distinct({key},{normal},results,input); }, "no physical plan");
}
}
int main() { try { run(); std::cout << "AggUtils batch planning contracts passed\n"; return 0; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
