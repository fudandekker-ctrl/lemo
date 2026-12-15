#include "lemo/execution/columnar.hpp"
#include "lemo/execution/input_adapter.hpp"
#include "lemo/execution/whole_stage_codegen_exec.hpp"
// Apache Spark 4.0.1 InMemoryRelation.scala; Apache-2.0.
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
namespace lemo::execution::columnar {
namespace c=catalyst;
namespace {
PlanningRDD::Ptr actual_rdd(PlanningRDD::Ptr rdd) {
    if (!rdd || !rdd->core()) throw std::logic_error("cache runtime returned no actual RDD");
    return rdd;
}
}
SparkPlan::Ptr InMemoryRelation::convert_to_columnar_if_possible(SparkPlan::Ptr plan) {
    if (!plan) throw std::invalid_argument("cache columnar conversion requires an actual plan");
    auto access = c::CurrentAccess::get();
    if (const auto whole = access.cast<const WholeStageCodegenExec>(plan)) {
        if (const auto transition = access.cast<const ColumnarToRowTransition>(whole->child()))
            if (const auto adapter = access.cast<const InputAdapter>(transition->child())) return adapter->child();
        return plan;
    }
    if (const auto transition = access.cast<const ColumnarToRowTransition>(plan)) return transition->child();
    if (const auto adaptive_plan = access.cast<const adaptive::AdaptiveSparkPlanExec>(plan)) return adaptive_plan->with_supports_columnar(true);
    return plan;
}
CachedRDDBuilder::GCArgs CachedRDDBuilder::prepare(PlanningOwnerAccess &access,CachedBatchSerializer::Ptr serializer,
        storage::StorageLevel::Ptr level,SparkPlan::Ptr plan,std::optional<std::string> name,
        c::LogicalPlan::Ptr logical,QueryExecutionSession::Ptr session) {
    if (!serializer || !level || !plan || !logical || !session)
        throw std::invalid_argument("CachedRDDBuilder requires serializer/storage/plan/logical/session");
    auto runtime=session->cache_runtime();
    if (!runtime) throw std::logic_error("native cache runtime unavailable");
    auto context=session->spark_context();
    if (!context) throw std::logic_error("cache statistics require the actual SparkContext");
    auto counters=c::qualify_native(CacheStatisticsCounters::create(*context));
    auto cached_name=name?"In-memory table "+*name:plan->simple_string();
    if (!name && cached_name.size()>1024) cached_name=cached_name.substr(0,1021)+"...";
    const bool columnar=plan->supports_columnar()&&serializer->supports_columnar_input(plan->output());
    return {Fields({access.member(serializer),level->to_int(),level->replication(),access.member(plan),std::move(name),
        access.member(logical),access.member(session),access.member(runtime),columnar,std::move(cached_name),std::move(counters)})};
}
PlanningRDD::Ptr CachedRDDBuilder::cached_column_buffers() const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    auto access=c::CurrentAccess::get();
    if (!buffers_) {
        auto built=build_buffers();
        // Successful lazy val semantics: a throwing build is never installed.
        buffers_=access.member(built);
    }
    return access.local(buffers_);
}
void CachedRDDBuilder::clear_cache(bool blocking) const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (buffers_) {
        runtime()->unpersist(c::CurrentAccess::get().local(buffers_),blocking);
        buffers_=nullptr;
    }
    // Source does not reset accumulator sums or the monotonic loaded flag here.
    // Recache creates a new builder with new accumulator identities.
}
bool CachedRDDBuilder::is_cached_column_buffers_loaded() const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (!buffers_) return false;
    if (uses_disk_fill()) return bool(disk_cache_statistics());
    if (buffers_are_loaded_) return true;
    auto buffers=actual_rdd(c::CurrentAccess::get().local(buffers_));
    const bool loaded=buffers->core()->get_num_partitions()==statistics_counters().materialized_partitions();
    if (loaded) buffers_are_loaded_=true;
    return loaded;
}
bool CachedRDDBuilder::uses_disk_fill() const {
    const auto disk_only = storage::StorageLevel::disk_only();
    return fields_.get<1>() == disk_only->to_int() && fields_.get<2>() == disk_only->replication() &&
        runtime()->supports_disk_fill();
}
std::optional<CacheRuntime::DiskStatistics> CachedRDDBuilder::disk_cache_statistics() const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (!buffers_ || !uses_disk_fill()) return {};
    return runtime()->disk_cache_statistics(c::CurrentAccess::get().local(buffers_));
}
CachedRDDBuilder::Ptr CachedRDDBuilder::with_cached_plan(SparkPlan::Ptr plan) const {
    auto access=c::CurrentAccess::get();
    return c::NodeFactory<CachedRDDBuilder>::make(access,serializer(),storage_level(),std::move(plan),table_name(),logical_plan(),session());
}
PlanningRDD::Ptr CachedRDDBuilder::build_buffers() const {
    auto plan=cached_plan();
    const auto owner=session();
    auto conf=owner->sql_conf();
    if (!conf) throw std::logic_error("cached plan has no SQLConf");
    PlanningRDD::Ptr buffers;
    try {
        if (const auto backend=owner->native_rdd_backend()) plan->bind_rdd_backend(backend);
        if (supports_columnar_input()) {
            buffers=serializer()->convert_columnar_batch_to_cached_batch(plan->execute_columnar(),plan->output(),storage_level(),*conf);
        } else {
            buffers=serializer()->convert_internal_row_to_cached_batch(plan->execute(),plan->output(),storage_level(),*conf);
        }
    } catch (...) {
        auto access=c::CurrentAccess::get();
        if (access.cast<const adaptive::AdaptiveSparkPlanExec>(plan))
            session()->cache_manager()->recache_by_plan(session(),logical_plan());
        throw;
    }
    // The runtime installs the closed Task statistics attachment before
    // persisting, and names that exact persisted RDD; it cannot gather rows.
    return actual_rdd(runtime()->persist(actual_rdd(buffers),storage_level(),cached_name(),statistics_counters()));
}
InMemoryRelation::GCArgs InMemoryRelation::prepare(PlanningOwnerAccess &access,Attributes output,
        CachedRDDBuilder::Ptr builder,c::SortOrder::Ordering ordering,std::optional<c::Statistics> stats) {
    auto origin=capture_origin();auto children=prepare_children(access,{});
    if (!builder) throw std::invalid_argument("InMemoryRelation requires its real cache builder");
    StoredAttributes attributes;for(auto a:output) {if(!a)throw std::invalid_argument("null cache attribute");attributes.push_back(access.member(a));}
    StoredOrdering orders;for(auto order:ordering) {if(!order)throw std::invalid_argument("null cache ordering");orders.push_back(access.member(order));}
    std::optional<c::StatisticsStored> stored_stats;
    if (stats) stored_stats.emplace(c::FieldCodec<c::Statistics>::store(access, std::move(*stats)));
    const auto partition_statistics = c::NodeFactory<PartitionStatistics>::make(access, output);
    return {std::move(origin),std::move(children),Fields({std::move(attributes),access.member(builder),std::move(orders),access.member(partition_statistics)}), std::move(stored_stats)};
}
InMemoryRelation::Ptr InMemoryRelation::create(PlanningOwnerAccess &access,storage::StorageLevel::Ptr storage,
        PlanningBorrow<const QueryExecution> qe,std::optional<std::string> name) {
    if (!qe) throw std::invalid_argument("cache requires actual QueryExecution");
    auto optimized=qe->optimized_plan();
    auto serializer=qe->session()->cached_batch_serializer();
    const bool columnar = serializer->supports_columnar_input(optimized->output());
    auto child=qe->executed_plan();
    if (columnar) child=convert_to_columnar_if_possible(child);
    auto builder=c::NodeFactory<CachedRDDBuilder>::make(access,serializer,std::move(storage),child,std::move(name),qe->logical(),qe->session());
    return c::NodeFactory<InMemoryRelation>::make(access,child->output(),builder,optimized->output_ordering(),
        optimized->stats(qe->session()->cache_statistics_options()));
}
InMemoryRelation::Ptr InMemoryRelation::create(PlanningOwnerAccess &access,CachedRDDBuilder::Ptr builder,
        PlanningBorrow<const QueryExecution> qe) {
    if (!builder || !qe) throw std::invalid_argument("recache requires actual builder and QueryExecution");
    auto optimized=qe->optimized_plan();
    const bool columnar = builder->serializer()->supports_columnar_input(optimized->output());
    auto child=qe->executed_plan();
    if (columnar) child=convert_to_columnar_if_possible(child);
    auto replacement=builder->with_cached_plan(child);
    return c::NodeFactory<InMemoryRelation>::make(access,child->output(),replacement,optimized->output_ordering(),
        optimized->stats(qe->session()->cache_statistics_options()));
}
InMemoryRelation::Ptr InMemoryRelation::create(PlanningOwnerAccess &access,CachedBatchSerializer::Ptr serializer,
        storage::StorageLevel::Ptr storage,SparkPlan::Ptr child,std::optional<std::string> name,
        c::LogicalPlan::Ptr optimized,QueryExecutionSession::Ptr session) {
    auto builder=c::NodeFactory<CachedRDDBuilder>::make(access,serializer,std::move(storage),child,std::move(name),optimized,session);
    return c::NodeFactory<InMemoryRelation>::make(access,child->output(),builder,optimized->output_ordering(),
        optimized->stats(session->cache_statistics_options()));
}
std::optional<c::Statistics> InMemoryRelation::optional_plan_statistics() const {
    std::lock_guard<std::recursive_mutex> lock(stats_mutex_); auto access=c::CurrentAccess::get();
    return stats_ ? std::optional<c::Statistics>(c::FieldRead<c::StatisticsStored>::read(access,*stats_)) : std::nullopt;
}
c::Statistics InMemoryRelation::stats_of_plan_to_cache() const {
    std::lock_guard<std::recursive_mutex> lock(stats_mutex_);auto access=c::CurrentAccess::get();
    if (!stats_) throw std::logic_error("cache relation has no source plan statistics");
    return c::FieldRead<c::StatisticsStored>::read(access,*stats_);
}
void InMemoryRelation::update_stats(int64_t rows,c::AttributeMap<c::ColumnStat> columns) const {
    std::lock_guard<std::recursive_mutex> lock(stats_mutex_);
    auto stats=stats_of_plan_to_cache();stats.row_count=c::BigInt(rows);stats.attribute_stats=stats.attribute_stats.concat(columns);
    auto access=c::CurrentAccess::get();stats_.emplace(c::FieldCodec<c::Statistics>::store(access,std::move(stats)));
}
c::Statistics InMemoryRelation::compute_stats(const c::StatisticsOptions &) const {
    return compute_stats();
}
c::Statistics InMemoryRelation::compute_stats() const {
    const auto builder = cache_builder();
    auto stats=stats_of_plan_to_cache();
    if (builder->uses_disk_fill()) {
        if (const auto cached = builder->disk_cache_statistics()) {
            stats.size_in_bytes = cached->bytes;
            stats.row_count = c::BigInt(cached->rows);
        }
    } else if (builder->is_cached_column_buffers_loaded()) {
        stats.size_in_bytes=builder->statistics_counters().size_in_bytes();
        stats.row_count=c::BigInt(builder->statistics_counters().row_count());
    }
    return stats;
}
InMemoryRelation::Ptr InMemoryRelation::with_output(Attributes attributes) const {
    auto access=c::CurrentAccess::get();
    return c::NodeFactory<InMemoryRelation>::make(access,std::move(attributes),cache_builder(),output_ordering(),optional_plan_statistics());
}
c::LogicalPlan::Ptr InMemoryRelation::new_instance() const {
    auto access=c::CurrentAccess::get();Attributes attributes;
    for(auto a:output()) attributes.push_back(access.cast<const c::Attribute>(a->new_instance()));
    return with_output(std::move(attributes));
}
c::LogicalPlan::Expressions InMemoryRelation::expression_arguments() const {
    Expressions expressions;for(auto a:output())expressions.push_back(a);for(auto order:output_ordering())expressions.push_back(order);return expressions;
}
c::LogicalPlan::Ptr InMemoryRelation::copy_with_expressions(Expressions expressions) const {
    const auto attributes=output();const auto orders=output_ordering();
    if(expressions.size()!=attributes.size()+orders.size())throw std::invalid_argument("cache relation expression arity mismatch");
    auto access=c::CurrentAccess::get();Attributes new_attributes;c::SortOrder::Ordering new_orders;
    for(size_t i=0;i<attributes.size();++i) {auto a=access.cast<const c::Attribute>(expressions[i]);if(!a)throw std::invalid_argument("cache output must be attributes");new_attributes.push_back(a);}
    for(size_t i=attributes.size();i<expressions.size();++i) {auto order=access.cast<const c::SortOrder>(expressions[i]);if(!order)throw std::invalid_argument("cache ordering must be SortOrder");new_orders.push_back(order);}
    return c::NodeFactory<InMemoryRelation>::make(access,std::move(new_attributes),cache_builder(),std::move(new_orders),optional_plan_statistics());
}
c::LogicalPlan::Ptr InMemoryRelation::copy_with_children(Children children) const {
    if(!children.empty())throw std::invalid_argument("InMemoryRelation is a logical leaf");return with_output(output());
}
c::LogicalPlan::Ptr InMemoryRelation::do_canonicalize() const {
    auto access=c::CurrentAccess::get();Attributes attributes;
    for(auto a:output())attributes.push_back(access.cast<const c::Attribute>(c::QueryPlan<c::LogicalPlan>::normalize_expressions(a,output())));
    return c::NodeFactory<InMemoryRelation>::make(access, std::move(attributes), cache_builder(), output_ordering());
}
bool InMemoryRelation::same_parameters(const c::LogicalPlan &other) const {
    auto *relation=dynamic_cast<const InMemoryRelation *>(&other);
    if(!relation || output().size()!=relation->output().size())return false;
    auto left=cache_builder(),right=relation->cache_builder();
    auto access=c::CurrentAccess::get();
    // CachedRDDBuilder is a source case class: compare its five constructor
    // fields, not semantic plan equivalence or native Session/runtime state.
    if(!access.same_identity(left->serializer(),right->serializer()))return false;
    if(left->storage_level()->to_int()!=right->storage_level()->to_int() || left->storage_level()->replication()!=right->storage_level()->replication() || left->table_name()!=right->table_name())return false;
    if(!left->cached_plan()->fast_equals(*right->cached_plan()))return false;
    if(!left->logical_plan()->fast_equals(*right->logical_plan()))return false;
    const auto a=expression_arguments(),b=relation->expression_arguments();
    if(a.size()!=b.size())return false;
    for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;
    return true;
}
size_t InMemoryRelation::parameter_hash() const {
    auto access=c::CurrentAccess::get();auto builder=cache_builder();
    size_t hash=access.identity_hash(builder->serializer());
    hash=hash*31+size_t(builder->storage_level()->hash_code());
    hash=hash*31+builder->cached_plan()->hash_code();
    hash=hash*31+size_t(builder->table_name().has_value());
    if(builder->table_name())hash=hash*31+std::hash<std::string>{}(*builder->table_name());
    hash=hash*31+builder->logical_plan()->hash_code();
    for(auto e:expression_arguments())hash=hash*31+e->hash_code();return hash;
}
namespace {
template<class Items> std::string short_sequence(const Items &items, int32_t fields) {
    const auto count = std::min(c::diagnostic_field_count(fields), items.size());
    std::string text = "[";
    for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += items[i]->simple_string(fields); }
    if (count < items.size()) { if (count) text += ", "; text += "... " + std::to_string(items.size() - count) + " more fields"; }
    return text + ']';
}
}
std::string InMemoryRelation::simple_string(int32_t fields) const {
    return "InMemoryRelation " + short_sequence(output(), fields) + ", " + cache_builder()->storage_level()->to_string();
}
std::string InMemoryRelation::arg_string(int32_t fields) const {
    const auto attributes = output(); const auto ordering = output_ordering();
    std::string text;
    if (!attributes.empty()) text = short_sequence(attributes, fields) + ", ";
    text += cache_builder()->storage_level()->to_string();
    if (!ordering.empty()) text += ", " + short_sequence(ordering, fields);
    return text;
}
namespace cache_description {
template<class T> std::string identity(PlanningBorrow<const T> value) { return value ? "{\"identity\":" + std::to_string(c::CurrentAccess::get().identity_hash(value)) + '}' : "null"; }
template<class T> std::string list(const std::vector<T> &values, bool json) { std::string text = "["; for (auto value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); } return text + ']'; }
std::string builder(CachedRDDBuilder::Ptr value, bool json) {
    return "{\"serializer\":" + identity(value->serializer()) + ",\"storageLevel\":{\"flags\":" + std::to_string(value->storage_level()->to_int()) + ",\"replication\":" + std::to_string(value->storage_level()->replication()) +
        "},\"cachedPlan\":" + (json ? value->cached_plan()->to_json() : value->cached_plan()->as_code()) + ",\"tableName\":" + (value->table_name() ? c::AnyTreeNode::quote_json(*value->table_name()) : "null") +
        ",\"logicalPlan\":" + (json ? value->logical_plan()->to_json() : value->logical_plan()->as_code()) + '}';
}
}
std::string InMemoryRelation::code_arguments() const { return cache_description::list(output(), false) + ',' + cache_description::builder(cache_builder(), false) + ',' + cache_description::list(output_ordering(), false); }
InMemoryRelation::JsonFields InMemoryRelation::json_fields() const { return {{"output", cache_description::list(output(), true)}, {"cacheBuilder", cache_description::builder(cache_builder(), true)}, {"outputOrdering", cache_description::list(output_ordering(), true)}}; }

}
