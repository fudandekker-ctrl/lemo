/* C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Apache License, Version 2.0. https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/static_metrics_sources.hpp"
#include <exception>
namespace cspark::metrics::source {
CodegenMetrics::CodegenMetrics() : registry_(std::make_shared<MetricRegistry>()),
    metric_source_code_size(registry_->histogram("sourceCodeSize")),
    metric_compilation_time(registry_->histogram("compilationTime")),
    metric_generated_class_bytecode_size(registry_->histogram("generatedClassSize")),
    metric_generated_method_bytecode_size(registry_->histogram("generatedMethodSize")) {}
const std::shared_ptr<CodegenMetrics> &CodegenMetrics::instance() {
    static const auto state = [] {
        using State = std::pair<std::shared_ptr<CodegenMetrics>, std::exception_ptr>;
        try { return State{std::shared_ptr<CodegenMetrics>(new CodegenMetrics), {}}; }
        catch (...) { return State{{}, std::current_exception()}; }
    }();
    if (state.second) std::rethrow_exception(state.second);
    return state.first;
}
HiveCatalogMetrics::HiveCatalogMetrics() : registry_(std::make_shared<MetricRegistry>()),
    metric_partitions_fetched(registry_->counter("partitionsFetched")),
    metric_files_discovered(registry_->counter("filesDiscovered")),
    metric_file_cache_hits(registry_->counter("fileCacheHits")),
    metric_hive_client_calls(registry_->counter("hiveClientCalls")),
    metric_parallel_listing_job_count(registry_->counter("parallelListingJobCount")) {}
const std::shared_ptr<HiveCatalogMetrics> &HiveCatalogMetrics::instance() {
    static const auto state = [] {
        using State = std::pair<std::shared_ptr<HiveCatalogMetrics>, std::exception_ptr>;
        try { return State{std::shared_ptr<HiveCatalogMetrics>(new HiveCatalogMetrics), {}}; }
        catch (...) { return State{{}, std::current_exception()}; }
    }();
    if (state.second) std::rethrow_exception(state.second);
    return state.first;
}
void HiveCatalogMetrics::reset() {
    metric_partitions_fetched->dec(metric_partitions_fetched->get_count());
    metric_files_discovered->dec(metric_files_discovered->get_count());
    metric_file_cache_hits->dec(metric_file_cache_hits->get_count());
    metric_hive_client_calls->dec(metric_hive_client_calls->get_count());
    metric_parallel_listing_job_count->dec(metric_parallel_listing_job_count->get_count());
}
const std::vector<std::shared_ptr<Source>> &StaticSources::all_sources() {
    static const auto state = [] {
        using State = std::pair<std::vector<std::shared_ptr<Source>>, std::exception_ptr>;
        try { return State{{CodegenMetrics::instance(), HiveCatalogMetrics::instance()}, {}}; }
        catch (...) { return State{{}, std::current_exception()}; }
    }();
    if (state.second) std::rethrow_exception(state.second);
    return state.first;
}
}
