/* C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Apache License, Version 2.0. https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metrics_source.hpp"
#include <vector>
namespace cspark::metrics::source {
class CodegenMetrics final : public Source {
public:
    static const std::shared_ptr<CodegenMetrics> &instance();
    CodegenMetrics(const CodegenMetrics &) = delete;
    std::string source_name() const override { return "CodeGenerator"; }
    std::shared_ptr<MetricRegistry> metric_registry() const override { return registry_; }
private:
    CodegenMetrics();
    const std::shared_ptr<MetricRegistry> registry_;
public:
    const std::shared_ptr<Histogram> metric_source_code_size;
    const std::shared_ptr<Histogram> metric_compilation_time;
    const std::shared_ptr<Histogram> metric_generated_class_bytecode_size;
    const std::shared_ptr<Histogram> metric_generated_method_bytecode_size;
};
class HiveCatalogMetrics final : public Source {
public:
    static const std::shared_ptr<HiveCatalogMetrics> &instance();
    HiveCatalogMetrics(const HiveCatalogMetrics &) = delete;
    std::string source_name() const override { return "HiveExternalCatalog"; }
    std::shared_ptr<MetricRegistry> metric_registry() const override { return registry_; }
    void reset();
    void increment_fetched_partitions(int32_t n) { metric_partitions_fetched->inc(n); }
    void increment_files_discovered(int32_t n) { metric_files_discovered->inc(n); }
    void increment_file_cache_hits(int32_t n) { metric_file_cache_hits->inc(n); }
    void increment_hive_client_calls(int32_t n) { metric_hive_client_calls->inc(n); }
    void increment_parallel_listing_job_count(int32_t n) { metric_parallel_listing_job_count->inc(n); }
private:
    HiveCatalogMetrics();
    const std::shared_ptr<MetricRegistry> registry_;
public:
    const std::shared_ptr<Counter> metric_partitions_fetched;
    const std::shared_ptr<Counter> metric_files_discovered;
    const std::shared_ptr<Counter> metric_file_cache_hits;
    const std::shared_ptr<Counter> metric_hive_client_calls;
    const std::shared_ptr<Counter> metric_parallel_listing_job_count;
};
class StaticSources {
public:
    static const std::vector<std::shared_ptr<Source>> &all_sources();
private:
    StaticSources() = delete;
};
}
