// Apache Spark 4.0.1 CachedBatchSerializer.scala / InMemoryRelation.scala; Apache-2.0.
#include "lemo/execution/columnar/cached_batch_serializer.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include <limits>
namespace lemo::execution::columnar {
namespace {
std::shared_ptr<util::LongAccumulator> new_long(SparkContext &context) {
    auto value=std::make_shared<util::LongAccumulator>();
    value->register_accumulator(context);return value;
}
template<class T> std::shared_ptr<T> task_copy(const std::shared_ptr<T> &driver,TaskContext &context) {
    if (TaskContext::get()!=&context) throw std::logic_error("cache counters require the active actual TaskContext");
    auto copy=std::dynamic_pointer_cast<T>(driver->write_replace());
    if (!copy || copy.get()==driver.get()) throw std::logic_error("cache counter Task copy missing");
    copy->read_object();
    if (copy->is_at_driver_side()) throw std::logic_error("cache counter was not attached to Task");
    return copy;
}
PlanningRDD::Ptr nonnull(PlanningRDD::Ptr value) {
    if (!value || !value->core()) throw std::logic_error("cache runtime did not return a real native RDD");
    return value;
}
void validate_projection(const CachedBatchSerializer::Attributes &cache,const CachedBatchSerializer::Attributes &selected) {
    for (const auto &attribute:selected) {
        auto found=std::find_if(cache.begin(),cache.end(),[&](const auto &a){return a->expr_id()==attribute->expr_id();});
        if (found==cache.end() || !(*found)->can_supply_type(*attribute))
            throw std::invalid_argument("cached projection attribute absent or has inconsistent type");
    }
}
}
int64_t SimpleMetricsCachedBatch::size_in_bytes() const {
    uint64_t sum=0;for(auto n:column_sizes_in_bytes())sum+=uint64_t(n);
    return sum<=uint64_t(std::numeric_limits<int64_t>::max())?int64_t(sum):-int64_t(~sum)-1;
}
CacheBatchFilter::GCArgs CacheBatchFilter::prepare(PlanningOwnerAccess &access,Kind kind,int32_t column,
        PlanningBorrow<const catalyst::Literal> literal,std::vector<Ptr> children) {
    std::vector<cppgc::Member<const CacheBatchFilter>> stored;
    for(auto child:children){if(!child)throw std::invalid_argument("null cache pruning child");stored.push_back(access.member(child));}
    const bool binary=kind==Kind::And||kind==Kind::Or;
    if((binary&&children.size()!=2)||(!binary&&!children.empty()))throw std::invalid_argument("cache pruning node arity");
    if(!binary&&kind!=Kind::True&&column<0)throw std::invalid_argument("cache pruning column ordinal");
    const bool needs_literal=kind!=Kind::True&&!binary&&kind!=Kind::HasNull&&kind!=Kind::HasNonNull;
    if(needs_literal&&!literal)throw std::invalid_argument("cache pruning comparison requires literal");
    return {Fields({kind,column,access.member(literal),std::move(stored)})};
}
namespace {
using Prune=CacheBatchFilter::Ptr;
using Kind=CacheBatchFilter::Kind;
using Expr=catalyst::Expression::Ptr;
Prune pruning_node(Kind kind,int32_t column=-1,PlanningBorrow<const catalyst::Literal> literal={},std::vector<Prune> children={}) {
    auto access=catalyst::CurrentAccess::get();return catalyst::NodeFactory<CacheBatchFilter>::make(access,kind,column,literal,std::move(children));
}
PlanningBorrow<const catalyst::Literal> extract_literal(Expr expression) {
    auto access=catalyst::CurrentAccess::get();auto literal=access.cast<const catalyst::Literal>(expression);if(!literal)return {};
    switch(literal->data_type().id()) {
    case duckdb::LogicalTypeId::BOOLEAN:case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:case duckdb::LogicalTypeId::DECIMAL:
    case duckdb::LogicalTypeId::VARCHAR:case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::TIMESTAMP:case duckdb::LogicalTypeId::TIMESTAMP_TZ:
    case duckdb::LogicalTypeId::INTERVAL:return literal;
    // Binary and complex/nonstandard literals are outside ExtractableLiteral's
    // current native qualification; retaining the batch is always safe.
    default:return {};
    }
}
int32_t attribute_index(Expr expression,const CachedBatchSerializer::Attributes &attributes,bool reference_only) {
    auto access=catalyst::CurrentAccess::get();auto attribute=access.cast<const catalyst::Attribute>(expression);
    if(!attribute||(reference_only&&!access.cast<const catalyst::AttributeReference>(expression)))return -1;
    for (size_t i = 0; i < attributes.size(); ++i) {
        if (attributes[i]->expr_id() == attribute->expr_id())
            return attributes[i]->can_supply_type(*attribute) ? int32_t(i) : -1;
    }
    // Source BindReferences allowFailures drops filters whose stats are absent.
    return -1;
}
Prune build_pruning(Expr expression,const CachedBatchSerializer::Attributes &attributes) {
    auto access=catalyst::CurrentAccess::get();
    if(auto a=access.cast<const catalyst::And>(expression)) {
        auto left=build_pruning(a->left(),attributes),right=build_pruning(a->right(),attributes);
        if(left&&right)return pruning_node(Kind::And,-1,{}, {left,right});return left?left:right;
    }
    if(auto o=access.cast<const catalyst::Or>(expression)) {
        auto left=build_pruning(o->left(),attributes),right=build_pruning(o->right(),attributes);
        return left&&right?pruning_node(Kind::Or,-1,{}, {left,right}):Prune{};
    }
    if(auto n=access.cast<const catalyst::IsNull>(expression)) {
        auto index=attribute_index(n->child(),attributes,false);return index<0?Prune{}:pruning_node(Kind::HasNull,index);
    }
    if(auto n=access.cast<const catalyst::IsNotNull>(expression)) {
        auto index=attribute_index(n->child(),attributes,false);return index<0?Prune{}:pruning_node(Kind::HasNonNull,index);
    }
    if(auto in=access.cast<const catalyst::In>(expression)) {
        auto index=attribute_index(in->value(),attributes,true);if(index<0||in->list().empty())return {};
        Prune result;
        for(auto item:in->list()) {
            auto literal = extract_literal(item);
            if (!literal || !literal->same_annotated_type(*attributes[index])) return {};
            auto contains=pruning_node(Kind::Contains,index,literal);
            result=result?pruning_node(Kind::Or,-1,{}, {result,contains}):contains;
        }
        return result;
    }
    if(auto starts=access.cast<const catalyst::StartsWith>(expression)) {
        auto index=attribute_index(starts->left(),attributes,true);auto literal=extract_literal(starts->right());
        if (index < 0 || !literal || !literal->same_annotated_type(*attributes[index])) return {};
        return pruning_node(Kind::PrefixRange, index, literal);
    }
    auto compare=access.cast<const catalyst::BinaryComparison>(expression);if(!compare)return {};
    auto index=attribute_index(compare->left(),attributes,true);auto literal=extract_literal(compare->right());bool reversed=false;
    if(index<0||!literal){index=attribute_index(compare->right(),attributes,true);literal=extract_literal(compare->left());reversed=true;}
    if (index < 0 || !literal || !literal->same_annotated_type(*attributes[index])) return {};
    if(access.cast<const catalyst::EqualTo>(expression)||access.cast<const catalyst::EqualNullSafe>(expression))return pruning_node(Kind::Contains,index,literal);
    if(access.cast<const catalyst::LessThan>(expression))return pruning_node(reversed?Kind::LiteralLTUpper:Kind::LowerLT,index,literal);
    if(access.cast<const catalyst::LessThanOrEqual>(expression))return pruning_node(reversed?Kind::LiteralLEUpper:Kind::LowerLE,index,literal);
    if(access.cast<const catalyst::GreaterThan>(expression))return pruning_node(reversed?Kind::LowerLT:Kind::LiteralLTUpper,index,literal);
    if(access.cast<const catalyst::GreaterThanOrEqual>(expression))return pruning_node(reversed?Kind::LowerLE:Kind::LiteralLEUpper,index,literal);
    return {};
}
}
PlanningRDD::Ptr SimpleMetricsCachedBatchSerializer::build_filter(PlanningRDD::Ptr input,const Expressions &predicates,
        const Attributes &attributes) const {
    if(attributes.size()>size_t(std::numeric_limits<int32_t>::max()))throw std::invalid_argument("cache statistics schema too wide");
    std::vector<CacheBatchFilter::Ptr> filters;
    for(auto expression:predicates){auto filter=build_pruning(expression,attributes);if(filter)filters.push_back(filter);}
    // Native provider combines these with AND and evaluates on each batch's
    // lower/upper/nullCount/count/size metadata with DuckDB SQL semantics.
    // An empty list is the source Literal(true), not an unimplemented filter.
    return nonnull(filter_runtime()->filter(nonnull(input),filters,attributes));
}
struct CacheStatisticsCounters::State final {
    std::shared_ptr<util::LongAccumulator> bytes,rows,partitions;
    explicit State(SparkContext &context) : bytes(new_long(context)),rows(new_long(context)),partitions(new_long(context)) {}
};
CacheStatisticsCounters CacheStatisticsCounters::create(SparkContext &context) {
    return CacheStatisticsCounters(std::make_shared<State>(context));
}
void CacheStatisticsCounters::validate() const {
    if (!state_ || !state_->bytes || !state_->rows || !state_->partitions)
        throw std::invalid_argument("cache counters lack closed factory provenance");
}
int64_t CacheStatisticsCounters::size_in_bytes() const { return state_->bytes->value(); }
int64_t CacheStatisticsCounters::row_count() const { return state_->rows->value(); }
int64_t CacheStatisticsCounters::materialized_partitions() const { return state_->partitions->value(); }
std::shared_ptr<TaskCacheStatistics> CacheStatisticsCounters::task_attachment(TaskContext &task) const {
    validate();
    auto counters=std::shared_ptr<TaskCacheStatistics>(new TaskCacheStatistics(
        task_copy(state_->bytes,task),task_copy(state_->rows,task),task_copy(state_->partitions,task)));
    task.add_task_completion_listener([counters](TaskContext &context){counters->completed(context);});
    return counters;
}
TaskCacheStatistics::TaskCacheStatistics(std::shared_ptr<util::LongAccumulator> bytes,
        std::shared_ptr<util::LongAccumulator> rows,std::shared_ptr<util::LongAccumulator> partitions)
    : bytes_(std::move(bytes)),rows_(std::move(rows)),partitions_(std::move(partitions)) {}
void TaskCacheStatistics::batch(int64_t bytes,int64_t rows) {
    if (bytes<0 || rows<0) throw std::invalid_argument("negative cached batch statistics");
    bytes_->add(bytes);rows_->add(rows);
}
void TaskCacheStatistics::completed(TaskContext &task) {
    if (!task.is_failed() && !task.is_interrupted()) partitions_->add(1);
}
struct CacheScanCounters::State final {
    metric::SQLMetric::Ptr output;
    std::shared_ptr<util::LongAccumulator> partitions,batches;
    State(SparkContext &context,bool enabled)
        : output(metric::SQLMetrics::create_metric(context,"number of output rows")),
          partitions(enabled?new_long(context):nullptr),batches(enabled?new_long(context):nullptr) {}
};
CacheScanCounters CacheScanCounters::create(SparkContext &context,bool enabled) {
    return CacheScanCounters(std::make_shared<State>(context,enabled));
}
void CacheScanCounters::validate() const {
    if (!state_ || !state_->output || bool(state_->partitions)!=bool(state_->batches))
        throw std::invalid_argument("cache scan counters lack closed factory provenance");
}
metric::SQLMetricMap CacheScanCounters::metrics() const { return {{"numOutputRows",state_->output}}; }
bool CacheScanCounters::test_counters_enabled() const { return bool(state_->partitions); }
void CacheScanCounters::reset_test_counters() const {
    if (state_->partitions) {state_->partitions->set_value(0);state_->batches->set_value(0);}
}
int64_t CacheScanCounters::read_partitions() const { return state_->partitions?state_->partitions->value():0; }
int64_t CacheScanCounters::read_batches() const { return state_->batches?state_->batches->value():0; }
std::shared_ptr<TaskCacheScanMetrics> CacheScanCounters::task_attachment(TaskContext &task,bool row_path) const {
    validate();
    auto output=task_copy(state_->output,task);
    const bool test=row_path&&bool(state_->partitions);
    return std::shared_ptr<TaskCacheScanMetrics>(new TaskCacheScanMetrics(std::move(output),
        test?task_copy(state_->partitions,task):nullptr,test?task_copy(state_->batches,task):nullptr));
}
TaskCacheScanMetrics::TaskCacheScanMetrics(metric::SQLMetric::Ptr output,
        std::shared_ptr<util::LongAccumulator> partitions,std::shared_ptr<util::LongAccumulator> batches)
    : output_(std::move(output)),partitions_(std::move(partitions)),batches_(std::move(batches)) {}
void TaskCacheScanMetrics::batch(int64_t rows) {
    if (rows<0) throw std::invalid_argument("negative cache scan batch row count");
    if (partitions_) {
        if (!partition_seen_) {partitions_->add(1);partition_seen_=true;}
        batches_->add(1);
    }
    output_->add(rows);
}
DefaultCachedBatchSerializer::GCArgs DefaultCachedBatchSerializer::prepare(PlanningOwnerAccess &access,CacheRuntime::Ptr runtime) {
    if (!runtime) throw std::invalid_argument("default cached serializer requires the actual native cache runtime");
    return {access.member(runtime)};
}
bool DefaultCachedBatchSerializer::supports_columnar_output(const catalyst::PlanSchema &schema) const {
    for (const auto &field:schema.fields) {
        switch (field.data_type.id()) {
        case duckdb::LogicalTypeId::BOOLEAN:case duckdb::LogicalTypeId::TINYINT:
        case duckdb::LogicalTypeId::SMALLINT:case duckdb::LogicalTypeId::INTEGER:
        case duckdb::LogicalTypeId::BIGINT:case duckdb::LogicalTypeId::FLOAT:case duckdb::LogicalTypeId::DOUBLE:break;
        default:return false;
        }
    }
    return true;
}
std::optional<std::vector<std::string>> DefaultCachedBatchSerializer::vector_types(const Attributes &attributes,
        const sql::internal::SQLConf &) const {
    // The actual native vector implementation replaces JVM on/off-heap classes.
    return std::vector<std::string>(attributes.size(),"duckdb::Vector");
}
PlanningRDD::Ptr DefaultCachedBatchSerializer::convert_internal_row_to_cached_batch(PlanningRDD::Ptr input,
        const Attributes &schema,storage::StorageLevel::Ptr level,const sql::internal::SQLConf &conf) const {
    return nonnull(runtime()->encode(nonnull(input),schema,std::move(level),conf,false));
}
PlanningRDD::Ptr DefaultCachedBatchSerializer::convert_columnar_batch_to_cached_batch(PlanningRDD::Ptr,
        const Attributes &,storage::StorageLevel::Ptr,const sql::internal::SQLConf &) const {
    throw std::logic_error("Columnar input is not supported by DefaultCachedBatchSerializer");
}
PlanningRDD::Ptr DefaultCachedBatchSerializer::convert_cached_batch_to_columnar_batch(PlanningRDD::Ptr input,
        const Attributes &cache,const Attributes &selected,const sql::internal::SQLConf &conf,SparkPlan::Ptr scan) const {
    validate_projection(cache,selected);
    if(!scan)throw std::invalid_argument("cache decode requires its actual scan region");
    auto decoded=nonnull(runtime()->decode(nonnull(input),cache,selected,conf,true,scan));
    if(decoded->region()!=scan)throw std::logic_error("cache decoder replaced the actual scan region");
    return decoded;
}
PlanningRDD::Ptr DefaultCachedBatchSerializer::convert_cached_batch_to_internal_row(PlanningRDD::Ptr input,
        const Attributes &cache,const Attributes &selected,const sql::internal::SQLConf &conf,SparkPlan::Ptr scan) const {
    validate_projection(cache,selected);
    if(!scan)throw std::invalid_argument("cache decode requires its actual scan region");
    auto decoded=nonnull(runtime()->decode(nonnull(input),cache,selected,conf,false,scan));
    if(decoded->region()!=scan)throw std::logic_error("cache decoder replaced the actual scan region");
    return decoded;
}
}
