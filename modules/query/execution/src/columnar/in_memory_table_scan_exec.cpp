// Apache Spark 4.0.1 InMemoryTableScanExec.scala; Apache-2.0.
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution::columnar {
namespace c=catalyst;
InMemoryTableScanExec::GCArgs InMemoryTableScanExec::prepare(PlanningOwnerAccess &access,Attributes attributes,
        Expressions predicates,InMemoryRelation::Ptr relation,QueryExecutionSession::Ptr session) {
    if(!relation)throw std::invalid_argument("InMemoryTableScan requires its actual relation");
    if(!session)session=relation->cache_builder()->session();
    if(!session)throw std::invalid_argument("InMemoryTableScan requires its actual Session");
    auto conf=session->sql_conf();if(!conf)throw std::logic_error("cache scan SQLConf unavailable");
    StoredAttributes stored_attributes;for(auto a:attributes){if(!a)throw std::invalid_argument("null cache scan output");stored_attributes.push_back(access.member(a));}
    StoredExpressions stored_predicates;for(auto e:predicates){if(!e)throw std::invalid_argument("null cache scan predicate");stored_predicates.push_back(access.member(e));}
    // JVM whole-stage maxFields is a code-generation limitation. DuckDB owns
    // local vector execution, so that JVM-only gate is not imposed on native
    // schema support. The configured reader and serializer gates remain real.
    bool columnar=conf->cache_vectorized_reader_enabled()&&relation->cache_builder()->serializer()->supports_columnar_output(relation->schema());
    return {prepare_base(access),Fields({std::move(stored_attributes),std::move(stored_predicates),access.member(relation),
        access.member(session),columnar,conf->in_memory_partition_pruning()})};
}
const CacheScanCounters &InMemoryTableScanExec::scan_counters() const {
    std::lock_guard<std::recursive_mutex> lock(counters_mutex_);
    if(!counters_) {
        auto context=session()->spark_context();if(!context)throw std::logic_error("cache scan actual SparkContext unavailable");
        counters_.emplace(c::qualify_native(CacheScanCounters::create(*context,session()->sql_conf()->in_memory_table_scan_statistics_enabled())));
    }
    return counters_->get();
}
std::optional<std::vector<std::string>> InMemoryTableScanExec::vector_types() const {
    return relation()->cache_builder()->serializer()->vector_types(output(),*session()->sql_conf());
}
SparkPlan::Ptr InMemoryTableScanExec::cached_plan() const {
    auto access=c::CurrentAccess::get();auto plan=relation()->cached_plan();
    if(auto adaptive=access.cast<const adaptive::AdaptiveSparkPlanExec>(plan);adaptive&&adaptive->is_final_plan())return adaptive->executed_plan();
    return plan;
}
c::Expression::Ptr InMemoryTableScanExec::update_attribute(c::Expression::Ptr expression) const {
    auto plan=cached_plan();const auto original=plan->output(),cached=relation()->output();
    if(original.size()!=cached.size())throw std::logic_error("cached output identity mapping arity mismatch");
    c::AttributeMap<c::AttributePtr>::Entries entries;
    for(size_t i=0;i<original.size();++i)entries.emplace_back(original[i],cached[i]);
    c::AttributeMap<c::AttributePtr> mapping(std::move(entries));
    return expression->transform_down([&](const c::Expression::Ptr &e)->std::optional<c::Expression::Ptr>{
        auto access=c::CurrentAccess::get();if(auto a=access.cast<const c::Attribute>(e)){auto replacement=mapping.get(*a);if(replacement)return *replacement;}
        return {};
    });
}
c::PartitioningPtr InMemoryTableScanExec::output_partitioning() const {
    auto access=c::CurrentAccess::get();auto partitioning=cached_plan()->output_partitioning();
    if(auto expression=access.cast<const c::Expression>(partitioning)) {
        auto mapped=access.cast<const c::Partitioning>(update_attribute(expression));
        if(!mapped)throw std::logic_error("cache attribute transform lost Partitioning role");return mapped;
    }
    return partitioning;
}
c::SortOrder::Ordering InMemoryTableScanExec::output_ordering() const {
    auto access=c::CurrentAccess::get();c::SortOrder::Ordering ordering;
    for(auto e:cached_plan()->output_ordering()) {
        auto mapped=access.cast<const c::SortOrder>(update_attribute(e));if(!mapped)throw std::logic_error("cache attribute transform lost SortOrder");ordering.push_back(mapped);
    }
    return ordering;
}
PlanningRDD::Ptr InMemoryTableScanExec::filtered_cached_batches() const {
    auto buffers=base_cache_rdd();
    return partition_pruning_enabled()?relation()->cache_builder()->serializer()->build_filter(buffers,predicates(),relation()->output()):buffers;
}
PlanningRDD::Ptr InMemoryTableScanExec::do_execute() const {
    const auto &counters=scan_counters();counters.reset_test_counters();
    auto builder=relation()->cache_builder();
    auto with_metrics=builder->runtime()->with_scan_metrics(filtered_cached_batches(),counters,true);
    return builder->serializer()->convert_cached_batch_to_internal_row(with_metrics,relation()->output(),output(),
        *session()->sql_conf(),local_self<SparkPlan>());
}
PlanningRDD::Ptr InMemoryTableScanExec::do_execute_columnar() const {
    auto builder=relation()->cache_builder();
    auto batches=builder->serializer()->convert_cached_batch_to_columnar_batch(filtered_cached_batches(),relation()->output(),output(),
        *session()->sql_conf(),local_self<SparkPlan>());
    return builder->runtime()->with_scan_metrics(batches,scan_counters(),false);
}
c::Statistics InMemoryTableScanExec::runtime_statistics() const {
    return relation()->compute_stats(session()->cache_statistics_options());
}
std::string InMemoryTableScanExec::node_name() const {
    auto builder=relation()->cache_builder();return builder->table_name()?"Scan "+builder->cached_name():"InMemoryTableScan";
}
std::string InMemoryTableScanExec::arg_string(int32_t max) const {
    std::string result="[";auto attributes=output();for(size_t i=0;i<attributes.size()&&i< lemo::catalyst::diagnostic_field_count(max);++i){if(i)result+=", ";result+=attributes[i]->simple_string(max);}
    result+="], predicates=[";auto filters=predicates();for(size_t i=0;i<filters.size()&&i< lemo::catalyst::diagnostic_field_count(max);++i){if(i)result+=", ";result+=filters[i]->simple_string(max);}
    result+=']';if(relation()->cache_builder()->supports_columnar_input()||supports_columnar())result+=" (columnarIn="+std::string(relation()->cache_builder()->supports_columnar_input()?"true":"false")+", columnarOut="+(supports_columnar()?"true":"false")+")";
    return result;
}
SparkPlan::Expressions InMemoryTableScanExec::expression_arguments() const {
    Expressions result;for(auto a:output())result.push_back(a);auto filters=predicates();result.insert(result.end(),filters.begin(),filters.end());return result;
}
SparkPlan::Ptr InMemoryTableScanExec::copy_with_expressions(Expressions expressions) const {
    auto access=c::CurrentAccess::get();auto attributes=output();auto filters=predicates();if(expressions.size()!=attributes.size()+filters.size())throw std::invalid_argument("cache scan expression arity");
    Attributes replaced;for(size_t i=0;i<attributes.size();++i){auto a=access.cast<const c::Attribute>(expressions[i]);if(!a)throw std::invalid_argument("cache scan output must be Attribute");replaced.push_back(a);}
    Expressions remaining(expressions.begin()+attributes.size(),expressions.end());
    return c::NodeFactory<InMemoryTableScanExec>::make(access,std::move(replaced),std::move(remaining),relation(),session());
}
SparkPlan::Ptr InMemoryTableScanExec::copy_with_children(Children children) const {
    if(!children.empty())throw std::invalid_argument("InMemoryTableScan is a leaf");auto access=c::CurrentAccess::get();return c::NodeFactory<InMemoryTableScanExec>::make(access,output(),predicates(),relation(),session());
}
SparkPlan::Ptr InMemoryTableScanExec::do_canonicalize() const {
    auto access=c::CurrentAccess::get();Attributes attributes;Expressions filters;
    for(auto a:output())attributes.push_back(access.cast<const c::Attribute>(c::QueryPlan<SparkPlan>::normalize_expressions(a,relation()->output())));
    for(auto e:predicates())filters.push_back(c::QueryPlan<SparkPlan>::normalize_expressions(e,relation()->output()));
    auto canonical_relation=access.cast<const InMemoryRelation>(relation()->canonicalized());
    if(!canonical_relation)throw std::logic_error("cache relation canonicalization lost relation role");
    return c::NodeFactory<InMemoryTableScanExec>::make(access,std::move(attributes),std::move(filters),canonical_relation,session());
}
bool InMemoryTableScanExec::same_parameters(const SparkPlan &other) const {
    auto *scan=dynamic_cast<const InMemoryTableScanExec *>(&other);if(!scan)return false;
    if(!relation()->fast_equals(*scan->relation()))return false;
    auto a=expression_arguments(),b=scan->expression_arguments();if(a.size()!=b.size())return false;
    for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;
}
size_t InMemoryTableScanExec::parameter_hash() const {
    auto hash=relation()->hash_code();for(auto e:expression_arguments())hash=hash*31+e->hash_code();return hash;
}
}
