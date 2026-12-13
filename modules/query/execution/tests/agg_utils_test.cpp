#include "gtest_runner.hpp"
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include "managed_physical_fixture.hpp"
namespace {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace a = e::aggregate; namespace d = duckdb;
using lemo::test::physical::make;using lemo::test::physical::cast;
using Expr = c::Expression::Ptr; using Names = a::AggUtils::NamedList; using Aggregates = a::AggUtils::AggregateList;
void check(bool b, const char *m) { if (!b) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected failure");
}
auto attr(const std::string &name) { return make<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto alias(Expr e, const char *name) { return make<c::Alias>(e, name); }
// Metadata-only function with two state fields: exercises field ordering and
// offsets without implementing any aggregate values or state transitions.
class Function final : public c::AggregateFunction {
    using StoredChildren=c::FieldCodec<Children>::Stored;using StoredBuffers=c::FieldCodec<BufferAttributes>::Stored;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren,std::string,StoredBuffers,StoredBuffers> fields;};
    friend struct c::NodeFactory<Function>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Children children,std::string tag){
        auto buffers=BufferAttributes{attr(tag+"_b0"),attr(tag+"_b1")};auto inputs=BufferAttributes{attr(tag+"_i0"),attr(tag+"_i1")};
        return prepare(access,std::move(children),std::move(tag),std::move(buffers),std::move(inputs));
    }
    static GCArgs prepare(e::PlanningOwnerAccess &access,Children children,std::string tag,BufferAttributes buffers,BufferAttributes inputs){return {capture_origin(),{c::FieldCodec<Children>::store(access,children),std::move(tag),c::FieldCodec<BufferAttributes>::store(access,buffers),c::FieldCodec<BufferAttributes>::store(access,inputs)}};}
public:
    Function(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    c::PlanningChildrenView<const c::Expression> children()const override{return member_view(fields_.get<0>());}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{return d::LogicalType::INTEGER;}
    d::LogicalType agg_buffer_schema()const override{return d::LogicalType::STRUCT({{"b0",d::LogicalType::INTEGER},{"b1",d::LogicalType::INTEGER}});}
    BufferAttributes agg_buffer_attributes()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredBuffers>::read(access,fields_.get<2>());}
    BufferAttributes input_agg_buffer_attributes()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredBuffers>::read(access,fields_.get<3>());}
    std::string node_name()const override{return "AggUtilsFunctionFixture";}std::string arg_string(int32_t)const override{return fields_.get<1>();}
    std::string code_arguments()const override{return fields_.get<1>();}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{AggregateFunction::Trace(visitor);fields_.Trace(visitor);}
protected:
    bool same_parameters(const c::Expression &other)const override{return fields_.get<1>()==static_cast<const Function&>(other).fields_.get<1>();}
    size_t parameter_hash()const override{return std::hash<std::string>{}(fields_.get<1>());}
    Expr copy_with_children(Children children)const override{return make<Function>(children,fields_.get<1>(),agg_buffer_attributes(),input_agg_buffer_attributes());}
private:c::PlanningFields<StoredChildren,std::string,StoredBuffers,StoredBuffers> fields_;
};
// Actual request fields are traced, never a native vector containing Borrow.
class RecordedRequest final : public e::PlanningHeapObject {
    using OptionalExprs=c::FieldCodec<std::optional<e::SparkPlan::Expressions>>::Stored;
    using StoredNames=c::FieldCodec<Names>::Stored;using StoredAggregates=c::FieldCodec<Aggregates>::Stored;using StoredAttrs=c::FieldCodec<e::SparkPlan::Attributes>::Stored;
    struct GCArgs{std::tuple<OptionalExprs,bool,std::optional<int32_t>,StoredNames,StoredAggregates,StoredAttrs,int32_t,StoredNames,cppgc::Member<const e::SparkPlan>> fields;};
    friend struct c::NodeFactory<RecordedRequest>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const a::AggregateExecRequest &r){return {{c::FieldCodec<std::optional<e::SparkPlan::Expressions>>::store(access,r.required_child_distribution_expressions),r.is_streaming,r.num_shuffle_partitions,c::FieldCodec<Names>::store(access,r.grouping_expressions),c::FieldCodec<Aggregates>::store(access,r.aggregate_expressions),c::FieldCodec<e::SparkPlan::Attributes>::store(access,r.aggregate_attributes),r.initial_input_buffer_offset,c::FieldCodec<Names>::store(access,r.result_expressions),access.member(r.child)}};}
public:
    RecordedRequest(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    a::AggregateExecRequest read()const{
        auto access=c::CurrentAccess::get();a::AggregateExecRequest r;
        r.required_child_distribution_expressions=c::FieldRead<OptionalExprs>::read(access,fields_.get<0>());r.is_streaming=fields_.get<1>();r.num_shuffle_partitions=fields_.get<2>();
        r.grouping_expressions=c::FieldRead<StoredNames>::read(access,fields_.get<3>());r.aggregate_expressions=c::FieldRead<StoredAggregates>::read(access,fields_.get<4>());r.aggregate_attributes=c::FieldRead<StoredAttrs>::read(access,fields_.get<5>());r.initial_input_buffer_offset=fields_.get<6>();r.result_expressions=c::FieldRead<StoredNames>::read(access,fields_.get<7>());r.child=access.local(fields_.get<8>());return r;
    }
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<OptionalExprs,bool,std::optional<int32_t>,StoredNames,StoredAggregates,StoredAttrs,int32_t,StoredNames,cppgc::Member<const e::SparkPlan>> fields_;
};
class Log final : public e::PlanningHeapObject {
    using Records=std::vector<cppgc::Member<const RecordedRequest>>;using StoredExprs=c::FieldCodec<c::Expression::Children>::Stored;
    struct GCArgs{};friend struct c::NodeFactory<Log>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    using Ptr=e::PlanningBorrow<const Log>;
    Log(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access),fields_(std::make_tuple(Records{},StoredExprs{})){}
    void append(const a::AggregateExecRequest &r)const{auto access=c::CurrentAccess::get();fields_.get<0>().push_back(access.member(make<RecordedRequest>(r)));}
    std::vector<a::AggregateExecRequest> calls()const{auto access=c::CurrentAccess::get();std::vector<a::AggregateExecRequest> result;for(const auto &record:fields_.get<0>())result.push_back(access.local(record)->read());return result;}
    void clear()const{fields_.get<0>().clear();}
    void normalized(Expr key)const{auto access=c::CurrentAccess::get();fields_.get<1>().push_back(access.member(key));}
    c::Expression::Children normalized_keys()const{auto access=c::CurrentAccess::get();return c::FieldRead<StoredExprs>::read(access,fields_.get<1>());}
    void clear_keys()const{fields_.get<1>().clear();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Records,StoredExprs> fields_;
};
enum class Mode { Normal, Alias, MissingNormalize, Stateful, NullFactory };
class Backend final : public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<cppgc::Member<const Log>,Mode,int,std::vector<int>> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Log::Ptr log,Mode mode=Mode::Normal){return {{access.member(log),mode,0,{}}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(a::AggregateExecRequest request)const override{
        if(fields_.get<1>()==Mode::NullFactory)return {};
        log()->append(request);check(!request.is_streaming&&!request.num_shuffle_partitions,"batch source defaults");
        if(fields_.get<1>()==Mode::Stateful)fields_.get<3>().push_back(++fields_.get<2>());
        return make<a::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child);
    }
    Expr normalize_key(const Expr &key)const override{if(fields_.get<1>()==Mode::MissingNormalize)throw std::logic_error("explicit backend");if(fields_.get<1>()==Mode::Normal)log()->normalized(key);if(fields_.get<1>()==Mode::Alias)return make<c::Coalesce>(c::Expression::Children{key});return key;}
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &)const override{throw std::logic_error("unused default literal");}
    bool hash_key_supported(const Expr &)const override{throw std::logic_error("unused hash support");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unused ordering support");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return {};}
    std::vector<int> sequence()const{return fields_.get<3>();}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:
    Log::Ptr log()const{return c::CurrentAccess::get().local(fields_.get<0>());}
    mutable c::PlanningFields<cppgc::Member<const Log>,Mode,int,std::vector<int>> fields_;
};
void run() {
    auto key = attr("k"), value = attr("v"), other = attr("other");
    auto input = make<e::PlanLater>(make<c::LocalRelation>(c::LogicalPlan::Attributes{key, value, other}));
    auto normal_fn = make<Function>(c::Expression::Children{value}, "normal");
    auto filter = c::Literal::true_literal();
    auto normal = normal_fn->to_aggregate_expression(false, filter);
    auto log=make<Log>();auto backend=make<Backend>(log);
    a::AggUtils planner(backend);
    Names results{key, alias(normal, "n")};
    auto plans = planner.plan_aggregate_without_distinct({key}, {normal}, results, input);
    check(plans.size() == 1 && log->calls().size() == 2 && log->calls()[0].child == input && log->calls()[1].child == plans[0]->children()[0],
        "source ordinary aggregation returns one root and creates Partial then Final");
    check(!log->calls()[0].required_child_distribution_expressions && log->calls()[1].required_child_distribution_expressions->size() == 1 &&
        log->calls()[0].initial_input_buffer_offset == 0 && log->calls()[1].initial_input_buffer_offset == 1, "ordinary distribution and offsets");
    check(log->calls()[0].aggregate_expressions[0]->mode() == c::AggregateMode::Partial && log->calls()[0].aggregate_expressions[0]->filter() &&
        log->calls()[1].aggregate_expressions[0]->mode() == c::AggregateMode::Final && !log->calls()[1].aggregate_expressions[0]->filter(),
        "FILTER retained in Partial and removed in Final");
    check(log->calls()[0].aggregate_attributes.size() == 2 && log->calls()[0].aggregate_attributes[0] == normal_fn->agg_buffer_attributes()[0] &&
        log->calls()[0].result_expressions.size() == 3 && log->calls()[0].result_expressions[1] == normal_fn->input_agg_buffer_attributes()[0] &&
        log->calls()[1].aggregate_attributes[0]->expr_id() == normal->result_id() && log->calls()[1].result_expressions == results,
        "ordinary partial uses buffer attrs and input-buffer output, final uses aggregate result attrs");
    check(log->calls()[0].aggregate_expressions[0]->result_id() == normal->result_id() && log->calls()[1].aggregate_expressions[0]->result_id() == normal->result_id(),
        "ordinary mode copies preserve result identity");
    log->clear();
    auto global = planner.plan_aggregate_without_distinct({}, {normal}, {alias(normal,"g")}, input);
    check(log->calls().size() == 2 && !log->calls()[0].required_child_distribution_expressions && log->calls()[1].required_child_distribution_expressions &&
        log->calls()[1].required_child_distribution_expressions->empty() && log->calls()[1].initial_input_buffer_offset == 0 &&
        bool(cast<c::AllTuples>(global[0]->required_child_distribution()[0])), "only global final requires single partition, partial still distributable");
    log->clear();
    a::AggUtils complete_planner(backend, false);
    auto complete = complete_planner.plan_aggregate_without_distinct({key}, {normal}, results, input);
    check(complete.size() == 1 && log->calls().size() == 1 && log->calls()[0].child == input &&
        log->calls()[0].aggregate_expressions[0]->mode() == c::AggregateMode::Complete &&
        log->calls()[0].aggregate_expressions[0]->filter() &&
        log->calls()[0].required_child_distribution_expressions->size() == 1 &&
        log->calls()[0].initial_input_buffer_offset == 0 &&
        log->calls()[0].aggregate_attributes[0]->expr_id() == normal->result_id() &&
        log->calls()[0].result_expressions == results,
        "disabled state aggregation consumes grouped raw input once, retaining FILTER and result identity");
    log->clear();
    auto complete_global = complete_planner.plan_aggregate_without_distinct({}, {normal}, {alias(normal,"g")}, input);
    check(log->calls().size() == 1 && log->calls()[0].required_child_distribution_expressions &&
        log->calls()[0].required_child_distribution_expressions->empty() &&
        bool(cast<c::AllTuples>(complete_global[0]->required_child_distribution()[0])),
        "global Complete requires the entire input in one partition");
    log->clear();
    complete_planner.plan_aggregate_without_distinct({key}, {}, {key}, input);
    check(log->calls().size() == 2, "key-only dedup retains its necessary preparation chain");
    log->clear();
    auto complex = make<c::Coalesce>(c::Expression::Children{value, other});
    auto literal = make<c::Literal>(d::Value::INTEGER(7));
    auto distinct_fn = make<Function>(c::Expression::Children{complex, literal}, "distinct");
    auto distinct = distinct_fn->to_aggregate_expression(true);
    auto named_distinct = alias(complex, "distinct_key");
    Names mixed_results{key, alias(normal,"n"), alias(distinct,"d")};
    complete_planner.plan_aggregate_with_one_distinct({key}, {distinct}, {normal}, {complex}, {named_distinct}, mixed_results, input);
    check(log->calls().size() == 4, "disabled optional state split retains the required DISTINCT chain");
    log->clear();
    auto mixed = planner.plan_aggregate_with_one_distinct({key}, {distinct}, {normal}, {complex}, {named_distinct}, mixed_results, input);
    check(mixed.size() == 1 && log->calls().size() == 4 && log->calls()[0].child == input && mixed[0]->children()[0]->children()[0]->children()[0]->children()[0] == input,
        "source single-distinct path creates exactly four permanent physical nodes");
    check(log->calls()[0].grouping_expressions.size() == 2 && log->calls()[1].grouping_expressions.size() == 2 && log->calls()[2].grouping_expressions.size() == 1 &&
        !log->calls()[0].required_child_distribution_expressions && log->calls()[1].required_child_distribution_expressions->size() == 2 &&
        !log->calls()[2].required_child_distribution_expressions && log->calls()[3].required_child_distribution_expressions->size() == 1,
        "distinct routing uses expanded keys only at dedup merge, then original groups at final");
    check(log->calls()[0].initial_input_buffer_offset == 0 && log->calls()[1].initial_input_buffer_offset == 2 &&
        log->calls()[2].initial_input_buffer_offset == 2 && log->calls()[3].initial_input_buffer_offset == 1, "distinct buffer offsets preserve source expanded-width distinction");
    check(log->calls()[0].aggregate_attributes.size() == 1 && log->calls()[0].aggregate_attributes[0]->expr_id() == normal->result_id(),
        "single-distinct first partial uses result attributes, unlike ordinary partial's buffer attrs");
    check(log->calls()[0].result_expressions.size() == 4 && log->calls()[1].result_expressions.size() == 4 && log->calls()[2].result_expressions.size() == 5 &&
        log->calls()[2].result_expressions[1] == normal_fn->input_agg_buffer_attributes()[0] &&
        log->calls()[2].result_expressions[3] == distinct_fn->input_agg_buffer_attributes()[0], "exact grouping + normal buffers + distinct buffers output layout");
    check(log->calls()[0].aggregate_expressions[0]->filter() && !log->calls()[1].aggregate_expressions[0]->filter() &&
        !log->calls()[2].aggregate_expressions[0]->filter() && !log->calls()[3].aggregate_expressions[0]->filter(), "normal FILTER is evaluated only at its partial stage");
    auto third_distinct = log->calls()[2].aggregate_expressions[1]; auto last_distinct = log->calls()[3].aggregate_expressions[1];
    check(third_distinct->mode() == c::AggregateMode::Partial && last_distinct->mode() == c::AggregateMode::Final &&
        third_distinct->is_distinct() && last_distinct->is_distinct() && !third_distinct->filter() && !last_distinct->filter(), "distinct marker retained as source display identity on rewritten inputs");
    check(third_distinct->result_id() != distinct->result_id() && last_distinct->result_id() != distinct->result_id() &&
        third_distinct->result_id() != last_distinct->result_id() && log->calls()[2].aggregate_attributes[1]->expr_id() == distinct->result_id() &&
        log->calls()[3].aggregate_attributes[1]->expr_id() == distinct->result_id(), "fresh wrappers deliberately bind original distinct output identity");
    check(third_distinct->aggregate_function()->children()[0]->semantic_equals(*named_distinct->to_attribute()) &&
        third_distinct->aggregate_function()->children()[1] == literal && log->calls()[3].result_expressions == mixed_results,
        "canonical distinct expression rewritten to computed attribute; constant argument and final output remain");
    check(distinct_fn->children()[0] == complex && normal->filter(), "original aggregate descriptions remain unchanged");
    log->clear();
    auto cosmetic = value->with_name("COSMETIC"); auto named_value = alias(value,"dv");
    auto distinct_cosmetic = make<Function>(c::Expression::Children{cosmetic}, "cosmetic")->to_aggregate_expression(true);
    planner.plan_aggregate_with_one_distinct({key}, {distinct_cosmetic}, {}, {value}, {named_value}, {alias(distinct_cosmetic,"c")}, input);
    check(log->calls()[2].aggregate_expressions[0]->aggregate_function()->children()[0]->semantic_equals(*named_value->to_attribute()),
        "canonical map matches cosmetic differences instead of raw structural or ExprId-only lookup");
    log->clear();
    auto duplicate_alias = alias(value,"last_duplicate");
    planner.plan_aggregate_with_one_distinct({key}, {distinct_cosmetic}, {}, {value,value}, {named_value,duplicate_alias}, {}, input);
    check(log->calls()[2].aggregate_expressions[0]->aggregate_function()->children()[0]->semantic_equals(*duplicate_alias->to_attribute()),
        "canonical toMap duplicate key is last-wins");
    log->clear();
    planner.plan_aggregate_with_one_distinct({}, {distinct_cosmetic}, {}, {value}, {named_value}, {alias(distinct_cosmetic,"x")}, input);
    check(log->calls().size() == 4 && log->calls()[1].required_child_distribution_expressions->size() == 1 && log->calls()[3].required_child_distribution_expressions->empty(),
        "global distinct dedup remains distributed by distinct key before necessary single final");
    log->clear();
    auto da = make<Function>(c::Expression::Children{value,other}, "da")->to_aggregate_expression(true);
    auto db = make<Function>(c::Expression::Children{other,value}, "db")->to_aggregate_expression(true);
    auto named_other = alias(other,"d_other");
    planner.plan_aggregate_with_one_distinct({key},{da,db},{},{value,other},{named_value,named_other},{alias(da,"da"),alias(db,"db")},input);
    check(log->calls().size() == 4 && log->calls()[2].aggregate_expressions.size() == 2 &&
        log->calls()[2].aggregate_expressions[0]->aggregate_function()->children()[0]->semantic_equals(*named_value->to_attribute()) &&
        log->calls()[2].aggregate_expressions[1]->aggregate_function()->children()[0]->semantic_equals(*named_other->to_attribute()),
        "same DISTINCT set with argument reordering keeps function argument order and shares four-layer path");
    auto session_key = key->with_metadata(c::MetadataBuilder().put("spark.sessionWindow",false).build());
    log->clear();
    rejects([&] { planner.plan_aggregate_without_distinct({session_key},{normal},results,input); }, "session-window");
    check(log->calls().empty(), "session marker is checked by presence, even false, before creating incomplete plans");
    rejects([&] { planner.plan_aggregate_with_one_distinct({session_key},{distinct},{normal},{complex},{named_distinct},mixed_results,input); }, "session-window");
    auto filtered_distinct = distinct_fn->to_aggregate_expression(true, filter);
    rejects([&] { planner.plan_aggregate_with_one_distinct({key},{filtered_distinct},{normal},{complex},{named_distinct},mixed_results,input); }, "RewriteDistinctAggregates");
    auto constant_distinct = make<Function>(c::Expression::Children{literal},"constant")->to_aggregate_expression(true);
    rejects([&] { planner.plan_aggregate_with_one_distinct({}, {constant_distinct}, {}, {}, {}, {}, input); }, "RewriteDistinctAggregates");
    rejects([&] { planner.plan_aggregate_with_one_distinct({key},{distinct},{},{complex},{},{},input); }, "equal lengths");
    rejects([&] { planner.plan_aggregate_with_one_distinct({key},{normal},{},{value},{named_value},{},input); }, "Non-distinct aggregate");
    rejects([&] { a::AggUtils missing(e::SparkPlannerBackend::Ptr{}); }, "explicit native");
    // Real Aggregation strategy -> PhysicalAggregation -> AggUtils -> physical
    // nodes. Integer fixture keys need no floating-point value normalization.
    auto strategy=make<e::Aggregation>(backend);
    const auto logical_input = make<c::LocalRelation>(c::LogicalPlan::Attributes{key,value,other});
    const auto make_plan = [&](Names output, c::Expression::Children groups = {}) {
        return make<c::Aggregate>(std::move(groups), std::move(output), logical_input);
    };
    log->clear();
    auto strategy_plans = strategy->apply(make_plan({key,alias(normal,"n")},{key}));
    check(strategy_plans.size()==1 && log->calls().size()==2 && log->normalized_keys().size()==1 &&
        log->calls()[1].required_child_distribution_expressions->size()==1,
        "batch Aggregation delegates grouped normal functions to exact two-phase path");
    auto deferred = cast<e::PlanLater>(log->calls()[0].child);
    check(deferred && deferred->plan()==logical_input,"strategy defers only extracted child through PlanLater");
    log->clear(); log->clear_keys();
    auto same_distinct=normal_fn->to_aggregate_expression(true);
    auto second_same=make<Function>(c::Expression::Children{value},"another")->to_aggregate_expression(true);
    strategy->apply(make_plan({alias(same_distinct,"d"),alias(second_same,"d2"),alias(normal,"n")}));
    check(log->calls().size()==4 && log->normalized_keys().size()==1 && log->calls()[3].required_child_distribution_expressions->empty(),
        "same semantic DISTINCT set shares four-phase path; global final has AllTuples requirement");
    log->clear();
    auto another_set=make<Function>(c::Expression::Children{other},"other")->to_aggregate_expression(true);
    rejects([&]{strategy->apply(make_plan({alias(same_distinct,"d"),alias(another_set,"other")}));},"RewriteDistinctAggregates");
    check(log->calls().empty(),"multiple DISTINCT sets fail before constructing any physical node");
    check(strategy->apply(logical_input).empty(),"non-aggregate plans are not consumed");
    auto alias_strategy=make<e::Aggregation>(make<Backend>(log,Mode::Alias));
    log->clear();
    alias_strategy->apply(make_plan({key,alias(normal,"n")},{key}));
    check(log->calls()[0].grouping_expressions[0]->expr_id()==key->expr_id() && log->calls()[0].grouping_expressions[0]->name()==key->name() &&
        cast<c::Alias>(log->calls()[0].grouping_expressions[0]),
        "non-named normalized grouping key preserves original source name and ExprId");
    auto absent=make<e::Aggregation>(e::SparkPlannerBackend::Ptr{});
    check(absent->apply(logical_input).empty() && absent->apply(make<c::Project>(Names{key}, logical_input)).empty(),
        "absent aggregate collaborators do not consume unrelated leaf/project plans");
    rejects([&] { absent->apply(make_plan({key}, {key})); }, "explicit native");
    auto missing_normalize=make<e::Aggregation>(make<Backend>(log,Mode::MissingNormalize));
    check(missing_normalize->apply(logical_input).empty(), "normalization is not required for a non-Aggregate");
    rejects([&] { missing_normalize->apply(make_plan({key}, {key})); }, "explicit backend");
    auto stateful_backend=make<Backend>(log,Mode::Stateful);auto stateful=make<e::Aggregation>(stateful_backend);
    check(stateful->apply(logical_input).empty() && stateful_backend->sequence().empty(), "non-Aggregate never invokes the native factory");
    stateful->apply(make_plan({key}, {key}));
    stateful->apply(make_plan({key}, {key}));
    check(stateful_backend->sequence() == std::vector<int>({1,2,3,4}), "delaying construction preserves provider state across repeated apply");
    a::AggUtils null_factory(make<Backend>(log,Mode::NullFactory));
    rejects([&] { null_factory.plan_aggregate_without_distinct({key},{normal},results,input); }, "no physical plan");
}
}

TEST(SparkAggUtils, BatchAggregateConstructionAndPolicies) {
    lemo::test::physical::owner_run(run);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
