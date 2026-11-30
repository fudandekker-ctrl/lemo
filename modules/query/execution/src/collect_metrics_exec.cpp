#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_helper.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/rdd/internal_accumulator.hpp"
namespace lemo::execution {
namespace c = catalyst;
CollectMetricsExec::GCArgs CollectMetricsExec::prepare(PlanningOwnerAccess &access, std::string name,
        Metrics expressions, SparkPlan::Ptr child) {
    for (auto expression : expressions) if (!expression) throw std::invalid_argument("null metric expression");
    return {prepare_base(access, child), {std::move(name), c::FieldCodec<Metrics>::store(access, expressions)}};
}
SparkPlan::Attributes CollectMetricsExec::metrics_schema() const {
    Attributes result; for (auto expression : metric_expressions()) result.push_back(expression->to_attribute()); return result;
}
AggregatingAccumulator::NativePtr CollectMetricsExec::accumulator() const {
    if (!accumulator_) {
        auto backend = rdd_backend();
        if (native_observation_) {
            auto source = c::CurrentAccess::get().local(native_observation_);
            // Reaffirming the original backend is legal after execution; a
            // foreign backend fails before sharing the registered observation.
            source->bind_rdd_backend(backend);
            accumulator_.emplace(c::qualify_native(AggregatingAccumulatorLease::acquire(source->accumulator())));
            return accumulator_->get().get();
        }
        auto value = backend->aggregating_accumulator(c::CurrentAccess::get().cast<const CollectMetricsExec>(self()));
        if (!value) throw std::logic_error("native backend returned no metrics accumulator");
        value = value->sealed_handle();
        auto context = backend->spark_context();
        if (!context) throw std::logic_error("metric collection requires its actual SparkContext");
        value->register_accumulator(*context, ::lemo::InternalAccumulator::collect_metrics_accumulator);
        accumulator_.emplace(c::qualify_native(AggregatingAccumulatorLease::acquire(value)));
    }
    return accumulator_->get().get();
}
PlanningBorrow<const CollectMetricsExec> CollectMetricsExec::with_native_input(SparkPlan::Ptr input) const {
    if (!input) throw std::invalid_argument("native metrics view requires an actual input");
    const auto before = child()->output(), after = input->output();
    if (before.size() != after.size()) throw std::invalid_argument("native metrics view changed input width");
    for (size_t i = 0; i < before.size(); ++i)
        if (!before[i]->fast_equals(*after[i]))
            throw std::invalid_argument("native metrics view changed its original input binding");
    auto access = c::CurrentAccess::get();
    if (input == child()) return access.cast<const CollectMetricsExec>(self());
    auto view = c::NodeFactory<CollectMetricsExec>::make(access,name(),metric_expressions(),input);
    // Collapse view chains without forcing registration during plan copying.
    const auto source = native_observation_ ? access.local(native_observation_) : access.cast<const CollectMetricsExec>(self());
    view->native_observation_ = access.member(source);
    view->copy_tags_from(*this);
    view->bind_rdd_backend(rdd_backend());
    return view;
}
void CollectMetricsExec::reset_metrics() const { accumulator()->reset(); SparkPlan::reset_metrics(); }
SparkPlan::Expressions CollectMetricsExec::expression_arguments() const {
    Expressions result; for (auto expression : metric_expressions()) result.push_back(expression); return result;
}
SparkPlan::Ptr CollectMetricsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("CollectMetrics requires one child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<CollectMetricsExec>::make(access, name(), metric_expressions(), children[0]);
}
SparkPlan::Ptr CollectMetricsExec::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get(); Metrics named;
    for (auto expression : expressions) {
        auto metric = access.cast<const c::NamedExpression>(expression);
        if (!metric) throw std::invalid_argument("CollectMetrics requires named expressions");
        named.push_back(metric);
    }
    return c::NodeFactory<CollectMetricsExec>::make(access, name(), std::move(named), child());
}
bool CollectMetricsExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CollectMetricsExec &>(plan);
    if (name() != other.name()) return false;
    auto a = metric_expressions(), b = other.metric_expressions();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t CollectMetricsExec::parameter_hash() const {
    size_t result = std::hash<std::string>{}(name());
    for (auto expression : metric_expressions()) result = result * 31 + expression->hash_code();
    return result;
}
std::string CollectMetricsExec::arg_string(int32_t limit) const {
    std::string result = name(); size_t n = 0;
    for (auto expression : metric_expressions()) { if (n++ == lemo::catalyst::diagnostic_field_count(limit)) break; result += ", " + expression->simple_string(limit); }
    return result;
}
std::string CollectMetricsExec::code_arguments() const {
    std::string result = quote_json(name()) + ", Seq("; bool first = true;
    for (auto expression : metric_expressions()) { if (!first) result += ", "; first = false; result += expression->as_code(); }
    return result + "), " + child()->as_code();
}
SparkPlan::JsonFields CollectMetricsExec::json_fields() const { return {{"name", quote_json(name())}}; }
PlanningRDD::Ptr CollectMetricsExec::do_execute() const {
    auto result = rdd_backend()->collect_metrics(c::CurrentAccess::get().cast<const CollectMetricsExec>(self()), child()->execute(), accumulator());
    if (!result) throw std::logic_error("native metrics backend returned no actual RDD");
    return result;
}
CollectMetricsExec::CollectedMetrics CollectMetricsExec::collect(SparkPlan::Ptr plan) {
    auto access = c::CurrentAccess::get();
    auto groups = adaptive::AdaptiveSparkPlanHelper::collect_with_subqueries<CollectedMetrics>(plan,
        [&](SparkPlan::Ptr node) -> std::optional<CollectedMetrics> {
            if (auto collector = access.cast<const CollectMetricsExec>(node))
                return CollectedMetrics{{collector->name(), collector->collected_metrics()}};
            if (auto scan = access.cast<const columnar::InMemoryTableScanExec>(node)) return collect(scan->relation()->cached_plan());
            return {};
        });
    CollectedMetrics result;
    for (auto &group : groups) for (auto &value : group) result.insert_or_assign(value.first, std::move(value.second));
    return result;
}
} // namespace lemo::execution
