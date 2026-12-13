#include "gtest_runner.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/python/python_sql_metrics.hpp"
#include "lemo/execution/python/window_in_pandas_exec.hpp"
#include "lemo/execution/python/aggregate_in_pandas_exec.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/execution/aggregate/object_hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/merging_sessions_exec.hpp"
#include "lemo/execution/aggregate/updating_sessions_exec.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include <iostream>
#include "managed_physical_fixture.hpp"
namespace lemo::object_aggregate_definition_test {
inline util::CallSite call_site() { return {"object aggregate definition", "object aggregate definition fixture"}; }
class ContextLease final {
public:
    static ContextLease create() { return ContextLease(NativeSparkContext::create_native_safe(call_site)); }
    const std::shared_ptr<NativeSparkContext> &get() const { return context_; }
private:
    explicit ContextLease(std::shared_ptr<NativeSparkContext> context) : context_(std::move(context)) {}
    std::shared_ptr<NativeSparkContext> context_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<object_aggregate_definition_test::ContextLease> {
    static object_aggregate_definition_test::ContextLease prepare(object_aggregate_definition_test::ContextLease value) {
        validate(value);
        return value;
    }
    static void validate(const object_aggregate_definition_test::ContextLease &value) {
        if (!NativeSparkContext::is_native_safe(value.get())) throw std::invalid_argument("invalid native fixture context");
    }
};
}
namespace {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace agg = e::aggregate; namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using Expr = c::Expression::Ptr; using Attrs = e::SparkPlan::Attributes; using Named = e::PlanningBorrow<const c::NamedExpression>;
using Names = std::vector<Named>; using AExprs = std::vector<e::PlanningBorrow<const c::AggregateExpression>>;
void check(bool v, const char *m) { if (!v) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
auto attr(const char *s) { return make<c::AttributeReference>(s, d::LogicalType::INTEGER); }
auto alias(Expr e, const char *s) { return make<c::Alias>(e, s); }
// Native aggregate metadata only. No SUM implementation, state allocator or evaluator.
class Function final : public c::AggregateFunction {
    using StoredArgs = c::FieldCodec<Children>::Stored;
    using StoredBuffers = c::FieldCodec<BufferAttributes>::Stored;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredArgs, StoredBuffers, StoredBuffers> fields; };
    friend struct c::NodeFactory<Function>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Expr argument, BufferAttributes buffers, BufferAttributes input) {
        return {capture_origin(), {c::FieldCodec<Children>::store(access, Children{argument}),
            c::FieldCodec<BufferAttributes>::store(access, buffers), c::FieldCodec<BufferAttributes>::store(access, input)}};
    }
public:
    Function(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : AggregateFunction(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    c::PlanningChildrenView<const c::Expression> children() const override { return member_view(fields_.get<0>()); }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state", d::LogicalType::INTEGER}}); }
    BufferAttributes agg_buffer_attributes() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredBuffers>::read(access, fields_.get<1>()); }
    BufferAttributes input_agg_buffer_attributes() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredBuffers>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "AggregateMetadataFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunction::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool same_parameters(const c::Expression &e) const override {
        const auto &other = static_cast<const Function &>(e);
        return agg_buffer_attributes().size() == other.agg_buffer_attributes().size() && input_agg_buffer_attributes().size() == other.input_agg_buffer_attributes().size();
    }
    size_t parameter_hash() const override { return agg_buffer_attributes().size() * 31 + input_agg_buffer_attributes().size(); }
    Expr copy_with_children(Children cs) const override { return make<Function>(cs.at(0), agg_buffer_attributes(), input_agg_buffer_attributes()); }
private:
    c::PlanningFields<StoredArgs, StoredBuffers, StoredBuffers> fields_;
};
class Input final : public e::LeafExecNode {
    using StoredAttrs = c::FieldCodec<Attrs>::Stored;
    using StoredOrders = c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs, cppgc::Member<const c::Partitioning>, StoredOrders> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs attrs, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}) {
        return {prepare_base(access), {c::FieldCodec<Attrs>::store(access, attrs), access.member(partitioning), c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attrs output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::SortOrder::Ordering output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrders>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "AggregateInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children cs) const override { check(cs.empty(), "leaf"); return make<Input>(output(), output_partitioning(), output_ordering()); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter r(es); auto attributes = r.rewrite(output()); r.require_consumed(); return make<Input>(attributes, output_partitioning(), output_ordering()); }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const Input &>(p); const auto attrs = output(), theirs = other.output();
        if (attrs.size() != theirs.size() || !(*output_partitioning() == *other.output_partitioning())) return false;
        for (size_t i = 0; i < attrs.size(); ++i) if (!attrs[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = output_partitioning()->num_partitions(); for (const auto &a : output()) h = h * 31 + a->hash_code(); return h; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("fixture has no computation"); }
private:
    c::PlanningFields<StoredAttrs, cppgc::Member<const c::Partitioning>, StoredOrders> fields_;
};
// Exposes the source protected input/buffer contracts and instantiates the
// partition-only trait composition; it is not a native hash aggregate operator.
class MetadataAggregate final : public agg::BaseAggregateExec<> {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const agg::SortAggregateExec>> fields; };
    friend struct c::NodeFactory<MetadataAggregate>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const agg::SortAggregateExec> plan) {
        return {prepare_base(access, {}, plan->child()), {access.member(plan)}};
    }
public:
    MetadataAggregate(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseAggregateExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { BaseAggregateExec::Trace(visitor); fields_.Trace(visitor); }
    std::optional<Expressions> required_child_distribution_expressions() const override { return plan()->required_child_distribution_expressions(); }
    bool is_streaming() const override { return plan()->is_streaming(); }
    std::optional<int32_t> num_shuffle_partitions() const override { return plan()->num_shuffle_partitions(); }
    NamedList grouping_expressions() const override { return plan()->grouping_expressions(); }
    AggregateList aggregate_expressions() const override { return plan()->aggregate_expressions(); }
    Attributes aggregate_attributes() const override { return plan()->aggregate_attributes(); }
    int32_t initial_input_buffer_offset() const override { return plan()->initial_input_buffer_offset(); }
    NamedList result_expressions() const override { return plan()->result_expressions(); }
    Attrs inputs() const { return input_attributes(); }
    Attrs buffers() const { return aggregate_buffer_attributes(); }
    std::string node_name() const override { return "AggregateContractFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return plan()->expressions().to_vector(); }
    Ptr copy_with_children(Children) const override { throw std::logic_error("unused fixture copy"); }
    Ptr copy_with_expressions(Expressions) const override { throw std::logic_error("unused fixture copy"); }
    bool same_parameters(const e::SparkPlan &p) const override { return plan()->fast_equals(*static_cast<const MetadataAggregate &>(p).plan()); }
    size_t parameter_hash() const override { return plan()->hash_code(); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("fixture has no computation"); }
private:
    e::PlanningBorrow<const agg::SortAggregateExec> plan() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const agg::SortAggregateExec>> fields_;
};
class ObjectAggregateSession final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, c::QualifiedNative<lemo::object_aggregate_definition_test::ContextLease>>;
    friend struct c::NodeFactory<ObjectAggregateSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &) {
        return {c::qualify_native(c::NativeSQLConfLease::create()), c::qualify_native(lemo::object_aggregate_definition_test::ContextLease::create())};
    }
public:
    ObjectAggregateSession(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return fields_.get<0>().get().get(); }
    std::shared_ptr<lemo::SparkContext> spark_context() const override {
        ++context_calls;
        if (fail_context) throw std::runtime_error("fixture context failure");
        return fields_.get<1>().get().get();
    }
    struct Scope final : ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf) : scope(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope scope;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(fields_.get<0>().get().get()); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("definition fixture has no Analyzer"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("definition fixture has no Optimizer"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("definition fixture has no planner"); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr plan) const override { return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override {}
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override { throw std::logic_error("definition fixture has no analysis"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
    mutable int context_calls = 0;
    mutable bool fail_context = false;
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, c::QualifiedNative<lemo::object_aggregate_definition_test::ContextLease>> fields_;
};
void verify_aggregate_copy_context(e::SparkPlan::Ptr plan, e::PlanningBorrow<const ObjectAggregateSession> original) {
    auto other = make<ObjectAggregateSession>();
    e::SparkPlan::Children children(plan->children().begin(), plan->children().end());
    const auto a = original->context_calls;
    e::SparkPlan::Ptr public_copy, cloned;
    { auto active = other->activate_query(); public_copy = plan->make_copy(children); }
    public_copy->metrics();
    check(original->context_calls > a && other->context_calls == 0,
        "public makeCopy eager and lazy metric factories use A, not caller B");
    const auto after_public = original->context_calls;
    { auto active = other->activate_query(); cloned = plan->clone(); }
    cloned->metrics();
    check(original->context_calls == after_public && other->context_calls > 0 && cloned->fast_equals(*public_copy),
        "source clone private overload captures B for eager and lazy metrics; case key stays equal");
}

// Trait-only leaf fixture: no Python or additional physical operator.
class PythonMetricsProbe final : public e::python::PythonSQLMetricsNode<e::LeafExecNode> {
    using Shape = e::python::PythonSQLMetricsNode<e::LeafExecNode>;
    struct GCArgs { GCBase base; PreparedPythonMetrics metrics; };
    friend struct c::NodeFactory<PythonMetricsProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {prepare_base(access), prepare_python_metrics(access)}; }
    static GCArgs prepare(e::PlanningOwnerAccess &access, PreparedPythonMetrics metrics) { return {prepare_base(access), std::move(metrics)}; }
public:
    PythonMetricsProbe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.metrics), std::move(args.base)) {}
    Attrs output() const override { return {}; }
    e::metric::SQLMetricMap exposed_python_metrics() const { return python_metrics(); }
    std::string node_name() const override { return "PythonMetricsDefinitionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("metric fixture is a leaf");
        auto access = c::CurrentAccess::get();
        return c::NodeFactory<PythonMetricsProbe>::make(access, prepare_python_metrics_for_copy(access));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("metric fixture has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("metric definition fixture has no execution"); }
};
void python_metrics_definition() {
    using Metrics = e::python::PythonSQLMetrics;
    static_assert(std::is_abstract_v<Metrics> && !std::is_default_constructible_v<Metrics>);
    static_assert(!std::is_base_of_v<e::SparkPlan, Metrics> && std::is_base_of_v<e::SparkPlan, PythonMetricsProbe>);
    static_assert(std::is_convertible_v<const PythonMetricsProbe *, const e::SparkPlan *>);
    check(Metrics::python_size_metrics_desc().size() == 2 && Metrics::python_timing_metrics_desc().size() == 3 &&
        Metrics::python_other_metrics_desc().size() == 1, "source companion describes two size, three timing and one sum metric");
    rejects([&] { make<PythonMetricsProbe>(); }, "construction requires its actual Session");
    auto first = make<ObjectAggregateSession>(), other = make<ObjectAggregateSession>();
    first->fail_context = true;
    { auto active = first->activate_query(); rejects([&] { make<PythonMetricsProbe>(); }, "fixture context failure"); }
    first->fail_context = false;
    e::PlanningBorrow<const PythonMetricsProbe> plan;
    { auto active = first->activate_query(); plan = make<PythonMetricsProbe>(); }
    check(first->context_calls == 2, "metrics require actual context during construction, not first accessor");
    const auto hash = plan->hash_code();
    auto values = plan->exposed_python_metrics();
    check(values.size() == 6 && plan->metrics() == values && first->context_calls == 2, "protected pythonMetrics and public lazy facade use the same eager cells without re-registration");
    const auto verify = [&](const auto &descriptions, const std::string &type, int64_t initial) {
        for (const auto &description : descriptions) {
            const auto &metric = values.at(description.first);
            check(metric->name() == std::optional<std::string>(description.second) && metric->metric_type() == type &&
                metric->is_registered() && metric->value() == 0 && metric->is_zero() &&
                std::any_cast<int64_t>(*metric->to_info_update().update) == initial && !metric->count_failed_values() &&
                metric->to_info_update().count_failed_values,
                "metric key/description/factory/initial raw value/registration follow pinned source");
        }
    };
    verify(Metrics::python_size_metrics_desc(), "size", -1);
    verify(Metrics::python_timing_metrics_desc(), "timing", -1);
    verify(Metrics::python_other_metrics_desc(), "sum", 0);
    values.at("pythonDataSent")->add(7);
    check(plan->metrics().at("pythonDataSent")->value() == 7 && plan->hash_code() == hash, "metric mutations are visible through both facades and excluded from structural identity");
    values.erase("pythonDataSent");
    check(plan->metrics().size() == 6, "native returned map copy cannot remove a retained source entry");
    e::PlanningBorrow<const PythonMetricsProbe> copied;
    { auto active = other->activate_query(); copied = cast<PythonMetricsProbe>(plan->make_copy({})); }
    check(first->context_calls == 3 && other->context_calls == 0 && copied->fast_equals(*plan) && copied->hash_code() == hash &&
        copied->metrics().at("pythonDataSent") != plan->metrics().at("pythonDataSent") && copied->metrics().at("pythonDataSent")->value() == 0,
        "makeCopy uses original construction Session and eagerly creates independent metric cells");
    plan->reset_metrics();
    check(plan->metrics().at("pythonDataSent")->is_zero() && plan->metrics().at("pythonDataSent")->value() == 0 &&
        std::any_cast<int64_t>(*plan->metrics().at("pythonDataSent")->to_info_update().update) == -1, "SparkPlan reset delegates to the actual retained metric cells");
    verify_aggregate_copy_context(plan, first);
}

class PythonAggregateDefinition final : public c::NativeFunctionDefinition {
    using GCArgs = std::tuple<c::ExprId>;
    friend struct c::NodeFactory<PythonAggregateDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &, c::ExprId id = c::ExprId::new_expr_id()) { return {id}; }
public:
    PythonAggregateDefinition(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : NativeFunctionDefinition(access), fields_(std::move(args)) {}
    bool equals(const c::NativeFunctionDefinition &other) const override {
        auto value = dynamic_cast<const PythonAggregateDefinition *>(&other); return value && fields_.get<0>() == value->fields_.get<0>();
    }
    size_t hash_code() const override { return fields_.get<0>().hash_code(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeFunctionDefinition::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::ExprId> fields_;
};
void aggregate_in_pandas_definition() {
    using Pandas = e::python::AggregateInPandasExec;
    using UDAF = c::PythonUDAF;
    static_assert(std::is_base_of_v<c::UnevaluableAggregateFunc, UDAF> && std::is_base_of_v<c::PythonFuncExpression, UDAF>);
    static_assert(std::is_base_of_v<c::NonSQLExpression<c::UnevaluableAggregateFunc>, UDAF> && !std::is_base_of_v<c::PythonUDF, UDAF>);
    static_assert(std::is_base_of_v<e::UnaryExecNode, Pandas> && std::is_base_of_v<e::python::PythonSQLMetrics, Pandas> && std::is_convertible_v<const Pandas *, const e::SparkPlan *>);
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "false");
    auto key = attr("key"), value = attr("value"), unused = attr("unused");
    auto function = make<PythonAggregateDefinition>();
    auto udf = make<UDAF>("agg_udf", function, c::AnnotatedType(d::LogicalType::BIGINT), c::Expression::Children{value, value}, true);
    check(udf->name() == "agg_udf" && udf->function() == function && udf->data_type() == d::LogicalType::BIGINT &&
        udf->children().size() == 2 && udf->children()[0] == value && udf->children()[1] == value && udf->eval_type() == 202 && udf->nullable() &&
        udf->deterministic() && !udf->foldable(), "PythonUDAF retains six source fields, duplicate arguments and fixed grouped-agg eval type");
    auto id = udf->result_id();
    auto copied_udf = cast<UDAF>(udf->clone());
    auto new_id = make<UDAF>("agg_udf", function, udf->result_type(), c::Expression::Children{value, value}, true);
    check(copied_udf && copied_udf->fast_equals(*udf) && copied_udf->result_id() == id && !new_id->fast_equals(*udf) &&
        new_id->canonicalized()->fast_equals(*udf->canonicalized()) && cast<UDAF>(udf->canonicalized())->result_id().id == -1,
        "copy keeps resultId; canonicalization removes only cosmetic resultId while retaining function and children");
    auto nondeterministic = make<UDAF>("agg_udf", function, udf->result_type(), c::Expression::Children{value}, false);
    auto random = make<c::Rand>(make<c::Literal>(d::Value::BIGINT(1)));
    auto random_udf = make<UDAF>("agg_udf", function, udf->result_type(), c::Expression::Children{random}, true);
    check(!nondeterministic->deterministic() && !random_udf->deterministic() &&
        !make<UDAF>("agg_udf", make<PythonAggregateDefinition>(), udf->result_type(), c::Expression::Children{value, value}, true, id)->fast_equals(*udf) &&
        !make<UDAF>("agg_udf", function, c::AnnotatedType(d::LogicalType::INTEGER), c::Expression::Children{value, value}, true, id)->fast_equals(*udf),
        "determinism combines explicit flag/children and function/type remain independent keys");
    rejects([&] { udf->agg_buffer_schema(); }, "aggBufferSchema should not be called");
    rejects([&] { udf->agg_buffer_attributes(); }, "aggBufferAttributes should not be called");
    rejects([&] { udf->input_agg_buffer_attributes(); }, "inputAggBufferAttributes should not be called");
    check(udf->sql() == "agg_udf(value, value)" && udf->sql(true).find("agg_udf(DISTINCT ") == 0 &&
        udf->to_agg_string(true).find("agg_udf(distinct ") == 0 && udf->simple_string().find('#' + std::to_string(id.id) + "L") != std::string::npos,
        "NonSQL uses real PrettyPythonUDF placeholder; aggregate variants retain distinct/resultId/Long suffix diagnostics");
    auto nested = make<UDAF>("outer", function, udf->result_type(), c::Expression::Children{udf}, true);
    check(nested->sql() == "outer(agg_udf(value, value))", "nested NonSQL function rendering removes every result identity");
    auto pretty = make<c::PrettyPythonUDF>("agg_udf", udf->result_type(), c::Expression::Children{value});
    check(pretty->children().size() == 1 && pretty->nullable() && pretty->sql() == "agg_udf(value)" &&
        !dynamic_cast<const c::PythonFuncExpression *>(&*pretty), "pretty placeholder retains three fields without a callable or runtime function identity");
    auto agg = udf->to_aggregate_expression();
    auto result = alias(agg, "result");
    auto session_key = key->with_metadata(c::MetadataBuilder{}.put("spark.sessionWindow", false).build());
    auto same_session = key->with_name("same_identity");
    auto second_marker = value->with_metadata(c::MetadataBuilder{}.put("spark.sessionWindow", true).build());
    auto input_order = make<c::SortOrder>(unused, c::SortDirection::descending());
    auto input = make<Input>(Attrs{key, value, unused}, make<c::SinglePartition>(), c::SortOrder::Ordering{input_order});
    auto first = make<ObjectAggregateSession>(), other = make<ObjectAggregateSession>();
    e::PlanningBorrow<const Pandas> plan;
    { auto active = first->activate_query(); plan = make<Pandas>(Names{session_key, second_marker, same_session, session_key}, AExprs{agg, agg}, Names{result, result}, input); }
    check(plan->grouping_expressions().size() == 4 && plan->agg_expressions() == AExprs{agg, agg} && plan->result_expressions() == Names{result, result} &&
        plan->child() == input && first->context_calls == 1 && plan->session_window_option() == std::optional<Named>(session_key) &&
        plan->grouping_without_session_expressions() == Names{second_marker} && plan->udf_expressions() == Pandas::Functions{udf, udf},
        "eager fields preserve ordered duplicates, first marker by presence (even false), semantic filter and typed PythonUDAF cast");
    auto output = plan->output();
    check(output.size() == 2 && output[0] == plan->output()[0] && output[0]->expr_id() == result->expr_id() && output[1]->expr_id() == result->expr_id() &&
        plan->produced_attributes() == c::AttributeSet::from_expressions({output.begin(), output.end()}) && plan->references() == c::AttributeSet(key).added(value) &&
        plan->output_partitioning() == input->output_partitioning() && plan->output_ordering().empty(),
        "output is eager resultExpression attributes including duplicates; partitioning forwards but ordering uses SparkPlan empty default");
    auto ordering = plan->required_child_ordering()[0];
    auto distribution = cast<c::ClusteredDistribution>(plan->required_child_distribution()[0]);
    check(ordering.size() == 2 && ordering[0]->child() == second_marker && ordering[1]->child() == session_key &&
        ordering[0]->direction().is_ascending() && ordering[0]->null_ordering().is_nulls_first() &&
        distribution && distribution->clustering().size() == 4 && !distribution->require_all_cluster_keys(),
        "session key is ordered last once; distribution retains the full original group tuple");
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "true");
    check(cast<c::ClusteredDistribution>(plan->required_child_distribution()[0])->require_all_cluster_keys(), "distribution default reads current SQLConf");
    auto metrics = plan->metrics();
    check(metrics.size() == 6 && metrics == plan->metrics() && metrics.count("pythonNumRowsReceived") && !metrics.count("spillSize"), "uses source PythonSQLMetrics six eager stable cells without window spill metric");
    e::PlanningBorrow<const Pandas> copied;
    { auto active = other->activate_query(); copied = cast<Pandas>(plan->make_copy({plan->child()})); }
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == plan->hash_code() && first->context_calls == 2 && other->context_calls == 0 &&
        copied->metrics().at("pythonDataSent") != metrics.at("pythonDataSent"), "copy recaptures fresh metric cells in original Session");
    auto changed = cast<Pandas>(plan->map_expressions([&](const Expr &expression) -> Expr { return expression == result ? Expr(value) : expression; }));
    check(changed && changed->result_expressions() == Names{value, value} && changed->output() == Attrs{value, value} && changed->agg_expressions() == plan->agg_expressions(),
        "typed result rewrite rebuilds eager output while retaining separate aggregate field");
    rejects([&] { plan->map_expressions([&](const Expr &expression) -> Expr { return expression == agg ? Expr(value) : expression; }); }, "incompatible type");
    { auto active = first->activate_query();
      auto global = make<Pandas>(Names{}, AExprs{}, Names{}, input);
      check(bool(cast<c::AllTuples>(global->required_child_distribution()[0])) && global->required_child_ordering()[0].empty() && global->output().empty() && !global->session_window_option(), "empty source sequences remain legal and require AllTuples");
      auto grouped = make<Pandas>(Names{key, key}, AExprs{agg}, Names{result}, input);
      check(grouped->required_child_ordering()[0].size() == 2 && grouped->grouping_without_session_expressions() == Names{key, key}, "unmarked grouping retains duplicate ordering slots");
      auto ordinary = make<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{})->to_aggregate_expression();
      rejects([&] { make<Pandas>(Names{}, AExprs{ordinary}, Names{}, input); }, "aggregateFunction must be PythonUDAF");
    }
    auto replacement = make<Input>(Attrs{key, value}, make<c::UnknownPartitioning>(5));
    rejects([&] { plan->with_new_children({replacement}); }, "construction requires its actual Session");
    e::PlanningBorrow<const Pandas> replaced;
    { auto active = other->activate_query(); replaced = cast<Pandas>(plan->with_new_children({replacement})); }
    check(replaced && replaced->child() == replacement && replaced->grouping_expressions() == plan->grouping_expressions() &&
        replaced->output_partitioning() == replacement->output_partitioning() && replaced->output().size() == 2, "child replacement retains four-field contract and derives new partitioning");
    for (int attempt = 0; attempt < 2; ++attempt) rejects([&] { plan->execute(); }, "AggregateInPandasExec execution is not implemented (definition-only translation)");
    verify_aggregate_copy_context(plan, first);
}

void window_in_pandas_definition() {
    using Window = e::python::WindowInPandasExec;
    using Ordering = c::SortOrder::Ordering;
    static_assert(std::is_base_of_v<e::window::WindowExecBase, Window> && std::is_base_of_v<e::python::PythonSQLMetrics, Window>);
    static_assert(std::is_convertible_v<const Window *, const e::SparkPlan *>);
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "false");
    auto key = attr("pandas_key"), value = attr("pandas_value"), unused = attr("unused");
    auto window = alias(value, "pandas_result");
    auto order = make<c::SortOrder>(value, c::SortDirection::descending());
    auto input = make<Input>(Attrs{key, value, unused}, make<c::SinglePartition>(), Ordering{order});
    rejects([&] { make<Window>(Names{window}, c::Expression::Children{key}, Ordering{order}, input); }, "construction requires its actual Session");
    auto first = make<ObjectAggregateSession>(), other = make<ObjectAggregateSession>();
    e::PlanningBorrow<const Window> plan;
    { auto active = first->activate_query(); plan = make<Window>(Names{window, window}, c::Expression::Children{key, key}, Ordering{order, order}, input); }
    check(first->context_calls == 1 && plan->window_expressions() == Names{window, window} &&
        plan->partition_spec() == c::Expression::Children{key, key} && plan->order_spec() == Ordering{order, order} && plan->child() == input,
        "WindowInPandas retains four fields and eagerly registers only its Python metric group");
    auto output = plan->output();
    check(output.size() == 5 && output[0] == key && output[2] == unused && output[3]->expr_id() == window->expr_id() &&
        output[4]->expr_id() == window->expr_id() && plan->produced_attributes().empty() && plan->references() == c::AttributeSet(key).added(value) &&
        bool(cast<c::SinglePartition>(plan->output_partitioning())) && plan->output_ordering() == Ordering{order},
        "WindowExecBase appends window slots including duplicates, preserves child properties and source reference/produced defaults");
    auto distribution = cast<c::ClusteredDistribution>(plan->required_child_distribution()[0]);
    auto required = plan->required_child_ordering()[0];
    check(distribution && distribution->clustering().size() == 2 && !distribution->require_all_cluster_keys() &&
        !distribution->required_num_partitions() && required.size() == 4 && required[0]->child() == key && required[1]->child() == key &&
        required[0]->direction().is_ascending() && required[0]->null_ordering().is_nulls_first() && required[2] == order && required[3] == order,
        "window partition keys prefix original ordering and retain the default ClusteredDistribution contract");
    const auto hash = plan->hash_code();
    conf->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "true");
    check(cast<c::ClusteredDistribution>(plan->required_child_distribution()[0])->require_all_cluster_keys() && plan->hash_code() == hash,
        "ClusteredDistribution reads current SQLConf without inventing a fifth source field");
    first->fail_context = true;
    rejects([&] { plan->metrics(); }, "fixture context failure");
    first->fail_context = false;
    e::metric::SQLMetricMap metrics;
    { auto active = other->activate_query(); metrics = plan->metrics(); }
    check(metrics.size() == 7 && metrics.count("pythonDataSent") && metrics.count("pythonDataReceived") && metrics.count("pythonBootTime") &&
        metrics.count("pythonInitTime") && metrics.count("pythonTotalTime") && metrics.count("pythonNumRowsReceived") && metrics.count("spillSize") &&
        metrics.at("spillSize")->name() == std::optional<std::string>("spill size") && metrics.at("spillSize")->metric_type() == "size" &&
        std::any_cast<int64_t>(*metrics.at("spillSize")->to_info_update().update) == -1 && first->context_calls == 3 && other->context_calls == 0,
        "spill metric is lazy, retries provider failure and uses original actual Session alongside six Python metrics");
    check(plan->metrics() == metrics && first->context_calls == 3 && plan->hash_code() == hash, "seven-cell lazy map is stable and outside structural identity");
    e::PlanningBorrow<const Window> copied;
    { auto active = other->activate_query(); copied = cast<Window>(plan->make_copy({plan->child()})); }
    check(copied && copied->fast_equals(*plan) && copied->hash_code() == hash && first->context_calls == 4 && other->context_calls == 0,
        "copy eagerly makes six new Python metrics in the original Session and leaves spill cold");
    auto copy_metrics = copied->metrics();
    check(first->context_calls == 5 && copy_metrics.at("spillSize") != metrics.at("spillSize") &&
        copy_metrics.at("pythonDataSent") != metrics.at("pythonDataSent"), "clone owns seven independent metric cells after its first spill accessor");
    auto regrouped = cast<Window>(plan->with_new_children({input}));
    check(regrouped && regrouped->window_expressions() == plan->window_expressions(), "child-preserving traversal keeps window definitions");
    auto replacement = make<Input>(Attrs{key}, make<c::UnknownPartitioning>(3));
    rejects([&] { plan->with_new_children({replacement}); }, "construction requires its actual Session");
    e::PlanningBorrow<const Window> replaced;
    { auto active = other->activate_query(); replaced = cast<Window>(plan->with_new_children({replacement})); }
    check(replaced && replaced->child() == replacement && replaced->output().size() == 3 && replaced->output_ordering().empty() &&
        bool(cast<c::UnknownPartitioning>(replaced->output_partitioning())), "child replacement preserves raw fields and delegates new child properties");
    auto changed = cast<Window>(plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == window ? c::Expression::Ptr(unused) : expression;
    }));
    check(changed && changed->window_expressions() == Names{unused, unused} && changed->partition_spec() == plan->partition_spec(),
        "typed NamedExpression rewrite rebuilds both duplicate slots while preserving other field groups");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == window ? c::Expression::Ptr(c::Literal::true_literal()) : expression;
    }); }, "incompatible type");
    rejects([&] { plan->map_expressions([&](const c::Expression::Ptr &expression) -> c::Expression::Ptr {
        return expression == order ? c::Expression::Ptr(value) : expression;
    }); }, "incompatible type");
    e::PlanningBorrow<const Window> global;
    { auto active = first->activate_query(); global = make<Window>(Names{}, c::Expression::Children{}, Ordering{}, input); }
    check(bool(cast<c::AllTuples>(global->required_child_distribution()[0])) && global->required_child_ordering()[0].empty() && global->output() == input->output(),
        "empty partition spec requires AllTuples while empty window/output lists remain legal source fields");
    rejects([&] { global->execute(); }, "WindowInPandasExec execution is not implemented (definition-only translation)");
    verify_aggregate_copy_context(plan, first);
}
void object_hash_definition() {
    using Object = agg::ObjectHashAggregateExec;
    static_assert(std::is_base_of_v<agg::BaseAggregateExec<>, Object>);
    auto key = attr("object_key"), value = attr("object_value"), buffer = attr("object_buffer"), incoming = attr("object_input_buffer");
    auto fn = make<Function>(value, c::AggregateFunction::BufferAttributes{buffer}, c::AggregateFunction::BufferAttributes{incoming});
    auto complete = make<c::AggregateExpression>(fn, c::AggregateMode::Complete, false);
    auto input = make<Input>(Attrs{key, value}, make<c::HashPartitioning>(c::Expression::Children{key}, 4));
    auto build = [&] { return make<Object>(c::Expression::Children{key}, false, std::optional<int32_t>(4), Names{key}, AExprs{complete}, Attrs{value}, 3, Names{key}, input); };
    auto without_session = build();
    auto first_session = make<ObjectAggregateSession>(), other_session = make<ObjectAggregateSession>();
    e::PlanningBorrow<const Object> plan;
    { auto active = first_session->activate_query(); plan = build(); }
    check(plan->node_name() == "ObjectHashAggregate" && plan->child() == input && plan->required_child_distribution_expressions()->size() == 1 &&
        !plan->is_streaming() && plan->num_shuffle_partitions() == std::optional<int32_t>(4) && plan->grouping_expressions() == Names{key} &&
        plan->aggregate_expressions() == AExprs{complete} && plan->aggregate_attributes() == Attrs{value} && plan->initial_input_buffer_offset() == 3 &&
        plan->result_expressions() == Names{key}, "ObjectHashAggregate retains all nine raw source parameters");
    check(plan->all_attributes() == Attrs({key, value, buffer, value, incoming}),
        "source allAttributes appends child, buffers, aggregate attributes and all input buffers even in Complete mode");
    check(plan->output() == Attrs{key} && plan->output_ordering().empty() && plan->required_child_ordering()[0].empty() &&
        bool(cast<c::ClusteredDistribution>(plan->required_child_distribution()[0])) && first_session->context_calls == 0,
        "ObjectHash uses partition-only BaseAggregate planning defaults and metrics remain cold");
    auto converted = plan->to_sort_aggregate();
    check(converted->child() == input && converted->aggregate_expressions() == AExprs{complete} && converted->initial_input_buffer_offset() == 3,
        "inherited toSortAggregate preserves source common fields without installing the replacement rule");
    auto no_requirement = make<Object>(std::nullopt, false, std::nullopt, Names{}, AExprs{}, Attrs{}, 0, Names{}, input);
    auto global = make<Object>(c::Expression::Children{}, false, std::nullopt, Names{}, AExprs{}, Attrs{}, 0, Names{}, input);
    check(!no_requirement->fast_equals(*global) && bool(cast<c::UnspecifiedDistribution>(no_requirement->required_child_distribution()[0])) &&
        bool(cast<c::AllTuples>(global->required_child_distribution()[0])), "None and Some(empty) remain distinct distribution fields");
    auto shifted = make<Object>(c::Expression::Children{key}, false, std::optional<int32_t>(4), Names{key}, AExprs{complete}, Attrs{value}, 4, Names{key}, input);
    check(!shifted->fast_equals(*plan) && without_session->fast_equals(*plan) && without_session->hash_code() == plan->hash_code(),
        "offset participates in source identity while captured Session does not");
    const auto hash = plan->hash_code();
    first_session->fail_context = true;
    rejects([&] { plan->metrics(); }, "fixture context failure");
    first_session->fail_context = false;
    e::metric::SQLMetricMap values;
    e::PlanningBorrow<const Object> copied;
    { auto active = other_session->activate_query(); values = plan->metrics(); copied = cast<Object>(plan->make_copy({plan->child()})); }
    check(values.size() == 4 && values.at("numOutputRows")->metric_type() == "sum" && values.at("aggTime")->metric_type() == "timing" &&
        values.at("spillSize")->metric_type() == "size" && values.at("numTasksFallBacked")->metric_type() == "sum" &&
        values.at("aggTime")->name() == std::optional<std::string>("time in aggregation build") && values.at("spillSize")->is_registered() &&
        first_session->context_calls == 2 && other_session->context_calls == 0, "lazy metrics retry failure and register four source metrics in the construction Session");
    check(plan->metrics().at("numOutputRows") == values.at("numOutputRows") && first_session->context_calls == 2 &&
        plan->hash_code() == hash && copied->fast_equals(*plan) && copied->hash_code() == hash,
        "metrics are cached outside source structural identity and clone preserves all source keys");
    auto copy_metrics = copied->metrics();
    check(copy_metrics.at("numOutputRows") != values.at("numOutputRows") && first_session->context_calls == 3 && other_session->context_calls == 0,
        "public makeCopy gets a cold metric cache and retains the original actual Session");
    { auto active = other_session->activate_query(); rejects([&] { without_session->metrics(); }, "construction Session"); }
    { auto active = other_session->activate_query();
      auto recaptured = cast<Object>(without_session->clone());
      check(recaptured->metrics().size() == 4 && other_session->context_calls == 1,
          "SparkPlan.makeCopy with no captured Session follows the current active construction Session"); }

    check(plan->simple_string(0).find("ObjectHashAggregate(keys=") == 0 && plan->simple_string(0).find("more fields") != std::string::npos &&
        plan->simple_string().find("output=") == std::string::npos && plan->verbose_string().find("output=") != std::string::npos,
        "simple and verbose diagnostics preserve source labels and truncation roles");
    auto changed_input = make<Input>(Attrs{key, value}, make<c::UnknownPartitioning>(2));
    auto replaced = cast<Object>(plan->with_new_children({changed_input}));
    check(replaced && replaced->child() == changed_input && replaced->aggregate_expressions() == AExprs{complete}, "child copy retains source fields");
    auto rewritten = cast<Object>(plan->transform_expressions_down([&](const Expr &expression) -> std::optional<Expr> {
        if (expression->fast_equals(*key)) return key->with_name("renamed_object_key");
        return {};
    }));
    check(rewritten && rewritten->grouping_expressions()[0]->name() == "renamed_object_key" && rewritten->initial_input_buffer_offset() == 3 &&
        rewritten->aggregate_expressions()[0]->result_id() == complete->result_id(), "expression rewriting retains field types and non-expression keys");
    rejects([&] { plan->execute(); }, "ObjectHashAggregateExec execution is not implemented");
    rejects([&] { global->execute(); }, "ObjectHashAggregateExec execution is not implemented");
    verify_aggregate_copy_context(plan, first_session);
}
void merging_sessions_definition() {
    using Merge = agg::MergingSessionsExec;
    static_assert(std::is_base_of_v<agg::BaseAggregateExec<>, Merge>);
    auto key = attr("merge_key"), value = attr("merge_value"), buffer = attr("merge_buffer"), incoming = attr("merge_input_buffer");
    auto window = make<c::AttributeReference>("window", d::LogicalType::STRUCT({{"start", d::LogicalType::TIMESTAMP}, {"end", d::LogicalType::TIMESTAMP}}));
    auto fn = make<Function>(value, c::AggregateFunction::BufferAttributes{buffer}, c::AggregateFunction::BufferAttributes{incoming});
    auto aggregate = make<c::AggregateExpression>(fn, c::AggregateMode::Complete, false);
    auto descending = make<c::SortOrder>(key, c::SortDirection::descending());
    auto child = make<Input>(Attrs{window, key, value, value}, make<c::HashPartitioning>(c::Expression::Children{key}, 4), c::SortOrder::Ordering{descending});
    auto session = make<ObjectAggregateSession>(), other_session = make<ObjectAggregateSession>();
    e::PlanningBorrow<const Merge> plan;
    { auto active = session->activate_query();
      plan = make<Merge>(std::nullopt, false, std::optional<int32_t>(4), Names{window, key, window}, window, AExprs{aggregate}, Attrs{value}, 7, Names{key}, child); }
    check(!plan->required_child_distribution_expressions() && !plan->is_streaming() && plan->num_shuffle_partitions() == std::optional<int32_t>(4) &&
        plan->grouping_expressions() == Names({window, key, window}) && plan->session_expression() == window &&
        plan->aggregate_expressions() == AExprs{aggregate} && plan->aggregate_attributes() == Attrs{value} && plan->initial_input_buffer_offset() == 7 &&
        plan->result_expressions() == Names{key} && plan->child() == child, "MergingSessions keeps ten raw source fields including its independent session expression");
    check(plan->output() == child->output() && plan->output().size() == 4 && plan->output_ordering() == child->output_ordering() &&
        plan->all_attributes() == child->output(), "source output and ordering preserve child occurrences; allAttributes stays the inherited child-only default");
    const auto required = plan->required_child_ordering();
    check(required.size() == 1 && required[0].size() == 3 && required[0][0]->child() == key && required[0][1]->child() == window &&
        required[0][2]->child() == window && required[0][0]->is_ascending() && required[0][0]->null_ordering() == c::NullOrdering::nulls_first(),
        "Seq.diff removes exactly one structural session occurrence before appending the session key; source Ascending uses NullsFirst");
    check(bool(cast<c::UnspecifiedDistribution>(plan->required_child_distribution()[0])) && session->context_calls == 0,
        "None distribution permits local merging with ordering still required, and definition getters leave metrics cold");
    auto cosmetic = window->with_name("same_id_different_name");
    auto structural = make<Merge>(std::nullopt, false, std::nullopt, Names{cosmetic}, window, AExprs{}, Attrs{}, 0, Names{}, child);
    const auto structural_order = structural->required_child_ordering()[0];
    check(cosmetic->expr_id() == window->expr_id() && structural_order.size() == 2 && structural_order[0]->child() == cosmetic &&
        structural_order[1]->child() == window, "source diff uses structural equality rather than ExprId or semantic equality");
    auto absent = make<Merge>(std::nullopt, false, std::nullopt, Names{key}, window, AExprs{}, Attrs{}, 0, Names{}, child);
    check(absent->required_child_ordering()[0].size() == 2 && absent->required_child_ordering()[0][1]->child() == window,
        "a session expression absent from grouping keys is still appended; the definition adds no analyzer-only restriction");
    auto no_groups = make<Merge>(c::Expression::Children{}, false, std::nullopt, Names{}, window, AExprs{}, Attrs{}, 0, Names{}, child);
    check(no_groups->required_child_ordering()[0].size() == 1 && bool(cast<c::AllTuples>(no_groups->required_child_distribution()[0])),
        "empty groups still require a session ordering key and Some(empty) keeps AllTuples");
    auto required_keys = make<Merge>(c::Expression::Children{key}, false, std::optional<int32_t>(4), Names{key}, window, AExprs{}, Attrs{}, 0, Names{}, child);
    check(bool(cast<c::ClusteredDistribution>(required_keys->required_child_distribution()[0])), "nonempty required distribution delegates to BaseAggregate");
    auto different_window = make<c::AttributeReference>("other_window", window->data_type());
    auto changed_session_key = make<Merge>(std::nullopt, false, std::optional<int32_t>(4), Names{window, key, window}, different_window, AExprs{aggregate}, Attrs{value}, 7, Names{key}, child);
    check(!changed_session_key->fast_equals(*plan), "sessionExpression participates in case-class identity independently of grouping expressions");
    const auto original_hash = plan->hash_code();
    e::PlanningBorrow<const Merge> copy;
    e::metric::SQLMetricMap metrics;
    session->fail_context = true;
    rejects([&] { plan->metrics(); }, "fixture context failure");
    session->fail_context = false;
    { auto active = other_session->activate_query(); metrics = plan->metrics(); copy = cast<Merge>(plan->make_copy({plan->child()})); }
    check(metrics.size() == 1 && metrics.at("numOutputRows")->is_registered() && metrics.at("numOutputRows")->metric_type() == "sum" &&
        metrics.at("numOutputRows")->name() == std::optional<std::string>("number of output rows") &&
        session->context_calls == 2 && other_session->context_calls == 0 && plan->metrics().at("numOutputRows") == metrics.at("numOutputRows"),
        "the one source metric retries initialization failure, then stays registered in the captured actual Session");
    check(copy && copy->fast_equals(*plan) && copy->hash_code() == original_hash && plan->hash_code() == original_hash &&
        copy->required_child_ordering()[0].size() == 3 && copy->session_expression() == window, "clone retains source keys and recomputes the derived diff");
    check(copy->metrics().at("numOutputRows") != metrics.at("numOutputRows") && session->context_calls == 3,
        "clone has a cold metric cache independent of the source structural key");
    auto rewritten = cast<Merge>(plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr->fast_equals(*window)) return cosmetic;
        return {};
    }));
    check(rewritten && rewritten->session_expression()->name() == "same_id_different_name" && rewritten->required_child_ordering()[0].size() == 3 &&
        rewritten->initial_input_buffer_offset() == 7 && rewritten->aggregate_expressions()[0]->result_id() == aggregate->result_id(),
        "expression rewrite retains NamedExpression type and rebuilds the derived ordering keys");
    auto new_child = make<Input>(Attrs{key, window}, make<c::UnknownPartitioning>(2));
    auto replaced = cast<Merge>(plan->with_new_children({new_child}));
    check(replaced && replaced->output() == new_child->output() && replaced->output_ordering().empty() && replaced->session_expression() == window &&
        replaced->required_child_ordering()[0].size() == 3, "child replacement recomputes pass-through output/order without changing required source keys");
    rejects([&] { plan->execute(); }, "MergingSessionsExec execution is not implemented");
    rejects([&] { no_groups->execute(); }, "MergingSessionsExec execution is not implemented");
    verify_aggregate_copy_context(plan, session);
}
void updating_sessions_definition() {
    using Update = agg::UpdatingSessionsExec;
    static_assert(std::is_base_of_v<e::UnaryExecNode, Update>);
    static_assert(!std::is_base_of_v<agg::BaseAggregateExec<>, Update>);
    auto key = attr("update_key"), payload = attr("update_payload");
    auto window = make<c::AttributeReference>("window", d::LogicalType::STRUCT({{"start", d::LogicalType::TIMESTAMP}, {"end", d::LogicalType::TIMESTAMP}}));
    auto cosmetic = window->with_name("same_id_other_name");
    check(!cosmetic->fast_equals(*window) && cosmetic->semantic_equals(*window), "fixture distinguishes structural and semantic session equality");
    auto descending = make<c::SortOrder>(key, c::SortDirection::descending());
    auto partitioning = make<c::HashPartitioning>(c::Expression::Children{key}, 4);
    auto child = make<Input>(Attrs{window, key, payload, payload}, partitioning, c::SortOrder::Ordering{descending});
    auto plan = make<Update>(false, std::optional<int32_t>(99), Attrs{window, key, cosmetic, window, key}, window, child);
    check(!plan->is_streaming() && plan->num_shuffle_partitions() == std::optional<int32_t>(99) &&
        plan->grouping_expression() == Attrs({window, key, cosmetic, window, key}) && plan->session_expression() == window && plan->child() == child,
        "UpdatingSessions preserves five raw source parameters without filtering the public grouping field");
    const auto ordering = plan->required_child_ordering()[0];
    check(ordering.size() == 3 && ordering[0]->child() == key && ordering[1]->child() == key && ordering[2]->child() == window &&
        ordering[0]->is_ascending() && ordering[0]->null_ordering() == c::NullOrdering::nulls_first(),
        "filterNot semanticEquals removes all session references, including differently named attributes, and retains duplicate regular keys");
    const auto required = cast<c::ClusteredDistribution>(plan->required_child_distribution()[0]);
    check(required && required->clustering() == c::Expression::Children({key, key}) && !required->required_num_partitions() &&
        !required->require_all_cluster_keys(), "batch distribution uses filtered keys and does not impose the streaming partition-count field");
    check(plan->output() == child->output() && plan->output_partitioning() == partitioning && plan->output_ordering().empty() &&
        !child->output_ordering().empty(), "source output and partitioning pass through while output ordering retains the SparkPlan default");
    check(plan->expressions().size() == 6 && plan->references() == c::AttributeSet::from_expressions({window, key}) &&
        !plan->references().contains(*payload) && plan->produced_attributes().empty() && plan->metrics().empty(),
        "derived fields are not repeated Product expressions; no ReferenceAllColumns, producer or metrics trait is invented");
    auto global = make<Update>(false, std::nullopt, Attrs{window, cosmetic, window}, window, child);
    auto empty = make<Update>(false, std::nullopt, Attrs{}, window, child);
    auto streaming_global = make<Update>(true, std::nullopt, Attrs{cosmetic}, window, child);
    check(bool(cast<c::AllTuples>(global->required_child_distribution()[0])) &&
        bool(cast<c::AllTuples>(empty->required_child_distribution()[0])) &&
        bool(cast<c::AllTuples>(streaming_global->required_child_distribution()[0])) && global->required_child_ordering()[0].size() == 1,
        "empty filtered keys select AllTuples before the streaming-count check and still require the session ordering key");
    auto absent = make<Update>(false, std::nullopt, Attrs{key}, window, child);
    check(absent->required_child_ordering()[0].size() == 2, "the source constructor does not require the session expression to occur in grouping");
    auto strict = make<Update>(false, std::optional<int32_t>(99), plan->grouping_expression(), window, child, true);
    check(cast<c::ClusteredDistribution>(strict->required_child_distribution()[0])->require_all_cluster_keys() &&
        strict->fast_equals(*plan) && strict->hash_code() == plan->hash_code(), "native configuration snapshot affects the distribution but not source case-class identity");
    auto other_count = make<Update>(false, std::optional<int32_t>(100), plan->grouping_expression(), window, child);
    auto other_window = make<c::AttributeReference>("window", window->data_type());
    auto other_session_field = make<Update>(false, std::optional<int32_t>(99), plan->grouping_expression(), other_window, child);
    check(!other_count->fast_equals(*plan) && !other_session_field->fast_equals(*plan), "raw count and independent session expression participate in the source key");
    auto clone = cast<Update>(plan->clone());
    check(clone && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->required_child_ordering()[0].size() == 3,
        "clone preserves source fields and recomputes both derived descriptors");
    auto new_child = make<Input>(Attrs{key, window}, make<c::UnknownPartitioning>(2));
    auto replaced = cast<Update>(strict->with_new_children({new_child}));
    check(replaced && replaced->output() == new_child->output() && replaced->output_partitioning()->num_partitions() == 2 &&
        cast<c::ClusteredDistribution>(replaced->required_child_distribution()[0])->require_all_cluster_keys(),
        "child copy preserves native configuration and gets new child output/partitioning");
    auto rewritten = cast<Update>(plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr->fast_equals(*window)) return cosmetic;
        return {};
    }));
    check(rewritten && rewritten->session_expression()->name() == "same_id_other_name" && rewritten->required_child_ordering()[0].size() == 3,
        "Attribute-only expression fields retain their type and semantic filtering is recomputed");
    rejects([&] { plan->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr->fast_equals(*key)) return alias(payload, "wrong_field_kind");
        return {};
    }); }, "incompatible type");
    auto missing_stream_count = make<Update>(true, std::nullopt, Attrs{key, window}, window, child);
    auto stateful = make<Update>(true, std::optional<int32_t>(4), Attrs{key, window}, window, child);
    rejects([&] { missing_stream_count->required_child_distribution(); }, "Expected to set the number");
    rejects([&] { stateful->required_child_distribution(); }, "outside the batch Task backend");
    rejects([&] { plan->execute(); }, "UpdatingSessionsExec execution is not implemented");
    rejects([&] { empty->execute(); }, "UpdatingSessionsExec execution is not implemented");
}
void run() {
    python_metrics_definition();
    aggregate_in_pandas_definition();
    window_in_pandas_definition();
    object_hash_definition();
    merging_sessions_definition();
    updating_sessions_definition();
    auto k = attr("key"), value = attr("value"), old_input = attr("old_input"), current_input = attr("current_input"), buffer = attr("buffer");
    auto fn = make<Function>(value, c::AggregateFunction::BufferAttributes{buffer}, c::AggregateFunction::BufferAttributes{current_input});
    auto partial = make<c::AggregateExpression>(fn, c::AggregateMode::Partial, false);
    auto final = make<c::AggregateExpression>(fn, c::AggregateMode::Final, false, std::nullopt, partial->result_id());
    auto hash = make<c::HashPartitioning>(c::Expression::Children{k}, 8);
    auto input = make<Input>(Attrs{k, old_input}, hash,
        c::SortOrder::Ordering{make<c::SortOrder>(k, c::SortDirection::ascending())});
    auto make_aggregate = [&](std::optional<c::Expression::Children> required, AExprs functions, Names output, Names groups = {}, bool streaming = false,
        std::optional<int32_t> partitions = std::nullopt) {
        return make<agg::SortAggregateExec>(required, streaming, partitions, groups, functions, Attrs{partial->result_attribute()},
            1, output, input);
    };
    auto local = make_aggregate(std::nullopt, {partial}, {k, current_input}, {k});
    auto grouped = make_aggregate(c::Expression::Children{k}, {final}, {k, final->result_attribute()}, {k});
    auto global = make_aggregate(c::Expression::Children{}, {final}, {final->result_attribute()});
    check(cast<c::UnspecifiedDistribution>(local->required_child_distribution()[0]) &&
        cast<c::ClusteredDistribution>(grouped->required_child_distribution()[0]) &&
        cast<c::AllTuples>(global->required_child_distribution()[0]), "None / Some(keys) / Some(empty) distribution distinction");
    check(!grouped->required_child_distribution()[0]->required_num_partitions() &&
        global->required_child_distribution()[0]->required_num_partitions() == 1, "only empty-key final requires a single partition");
    auto base_local = make<MetadataAggregate>(local), base_final = make<MetadataAggregate>(grouped);
    check(base_local->inputs() == input->output() && base_final->inputs() == Attrs({k, current_input}),
        "SPARK-31620 final input tail uses current function buffer identities after copy; Partial keeps original child");
    check(base_final->buffers() == Attrs{buffer} && base_final->produced_attributes().contains(*current_input) &&
        base_final->produced_attributes().contains(*buffer) && base_final->produced_attributes().contains(*final->result_attribute()) &&
        !base_final->produced_attributes().contains(*k), "produced attributes cover result/internal/rebound buffers but exclude unchanged group");
    check(base_local->output_ordering().empty(), "partition-only base does not claim child ordering");
    auto x = alias(k, "renamed_key");
    auto renamed = make_aggregate(c::Expression::Children{k}, {final}, {x, final->result_attribute()}, {k});
    auto projected_hash = cast<c::HashPartitioning>(renamed->output_partitioning());
    check(projected_hash && projected_hash->num_partitions() == 8 && projected_hash->expressions()[0]->semantic_equals(*x->to_attribute()),
        "aggregate output alias projects hash guarantee without gather");
    const auto orders = renamed->output_ordering();
    check(orders.size() == 1 && orders[0]->child()->semantic_equals(*x->to_attribute()) && orders[0]->is_ascending() && orders[0]->null_ordering().is_nulls_first(),
        "SortAggregate projects ascending grouping order through result alias");
    check(grouped->required_child_ordering().size() == 1 && grouped->required_child_ordering()[0].size() == 1 &&
        global->required_child_ordering()[0].empty(), "source grouping-only required child ordering; global empty");
    check(global->output_partitioning()->num_partitions() == 8 && cast<c::UnknownPartitioning>(global->output_partitioning()),
        "dropping group loses hash guarantee without claiming single-partition output before preparation");
    check(e::exchange::ValidateRequirements::validate(*grouped) && !e::exchange::ValidateRequirements::validate(*global), "existing validator accepts clustered input, rejects unsatisfied AllTuples");
    auto cosmetic_input = cast<c::AttributeReference>(old_input->with_name("cosmetic"));
    auto cosmetic_fn = make<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{cosmetic_input});
    auto cosmetic_final = make<c::AggregateExpression>(cosmetic_fn, c::AggregateMode::Final, false);
    auto cosmetic_plan = make_aggregate(c::Expression::Children{k}, {cosmetic_final}, {k}, {k});
    check(make<MetadataAggregate>(cosmetic_plan)->produced_attributes().contains(*cosmetic_input),
        "input buffer missing check uses structural equality, not ExprId");
    auto duplicate_result = make_aggregate(std::nullopt, {}, {k, k}, {k});
    check(duplicate_result->produced_attributes().contains(*k), "Seq.diff removes only one grouping occurrence, not all matching results");
    auto current2 = attr("current_input2"), old2 = attr("old_input2");
    auto fn2 = make<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{current2});
    auto fn_complete = make<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{value});
    auto merge2 = make<c::AggregateExpression>(fn2, c::AggregateMode::PartialMerge, false);
    auto complete = make<c::AggregateExpression>(fn_complete, c::AggregateMode::Complete, false);
    auto mixed_input = make<Input>(Attrs{k, old_input, old2}, hash);
    auto mixed = make<agg::SortAggregateExec>(std::nullopt, false, std::nullopt, Names{k}, AExprs{final, complete, merge2},
        Attrs{}, 42, Names{k}, mixed_input);
    check(make<MetadataAggregate>(mixed)->inputs() == Attrs({k, current_input, current2}),
        "mixed modes replace only Final/PartialMerge tail in aggregate order; offset does not select input tail");
    auto short_input = make<Input>(Attrs{k}, hash);
    auto short_plan = cast<agg::SortAggregateExec>(mixed->with_new_children({short_input}));
    check(make<MetadataAggregate>(short_plan)->inputs() == Attrs({current_input, current2}), "source dropRight saturates when current buffers exceed child width");
    auto cosmetic_group = k->with_name("different_name");
    auto different_group = make_aggregate(std::nullopt, {}, {cosmetic_group}, {k});
    check(different_group->produced_attributes().contains(*k), "result-group diff uses structural equality despite equal ExprId");
    auto converted = base_final->to_sort_aggregate();
    check(converted->child() == input && converted->grouping_expressions() == grouped->grouping_expressions() &&
        converted->aggregate_expressions() == grouped->aggregate_expressions() && converted->initial_input_buffer_offset() == 1 &&
        converted->result_expressions() == grouped->result_expressions(), "toSortAggregate preserves complete common descriptor");
    auto clone = cast<agg::SortAggregateExec>(renamed->clone());
    check(clone && clone->fast_equals(*renamed) && clone->hash_code() == renamed->hash_code(), "clone structural identity");
    auto rewritten = cast<agg::SortAggregateExec>(renamed->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr->fast_equals(*k)) return k->with_name("changed");
        return {};
    }));
    check(rewritten && rewritten->grouping_expressions()[0]->name() == "changed" && rewritten->child() == input &&
        rewritten->initial_input_buffer_offset() == 1 && rewritten->aggregate_expressions()[0]->result_id() == final->result_id(), "expression rewrite preserves shape and non-expression fields");
    check(grouped->same_result(*grouped->clone()), "inherited canonicalization remains usable");
    auto other_key = attr("key");
    auto sem_child1 = make<Input>(Attrs{k}, make<c::UnknownPartitioning>(8));
    auto sem_child2 = make<Input>(Attrs{other_key}, make<c::UnknownPartitioning>(8));
    auto sem1 = make<agg::SortAggregateExec>(c::Expression::Children{k}, false, std::nullopt, Names{k}, AExprs{},
        Attrs{}, 0, Names{alias(k, "display_one")}, sem_child1);
    auto sem2 = make<agg::SortAggregateExec>(c::Expression::Children{other_key}, false, std::nullopt, Names{other_key}, AExprs{},
        Attrs{}, 0, Names{alias(other_key, "display_two")}, sem_child2);
    check(!sem1->fast_equals(*sem2) && sem1->same_result(*sem2) && sem1->semantic_hash() == sem2->semantic_hash(),
        "group-only aggregate canonicalization normalizes different ExprIds and result alias display names");
    auto required_empty = make<agg::SortAggregateExec>(c::Expression::Children{}, false, std::nullopt, Names{}, AExprs{}, Attrs{}, 0, Names{}, sem_child1);
    auto required_none = make<agg::SortAggregateExec>(std::nullopt, false, std::nullopt, Names{}, AExprs{}, Attrs{}, 0, Names{}, sem_child1);
    check(!required_empty->fast_equals(*required_none), "optional empty requirement differs structurally from missing requirement");
    check(renamed->simple_string().find("SortAggregate(key=[") == 0 && renamed->verbose_string().find("output=[") != std::string::npos &&
        renamed->verbose_string_with_operator_id().find("Aggregate Attributes") != std::string::npos, "source explain fields");
    auto streaming = make_aggregate(c::Expression::Children{k}, {final}, {k}, {k}, true);
    rejects([&] { streaming->required_child_distribution(); }, "Expected to set the number");
    auto stateful = make_aggregate(c::Expression::Children{k}, {final}, {k}, {k}, true, 8);
    rejects([&] { stateful->required_child_distribution(); }, "Stateful streaming");
    rejects([&] { local->execute(); }, "SparkPlan native RDD backend unavailable");
}
}

TEST(SparkAggregateExec, AggregateExecutionPlanning) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run(run);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
