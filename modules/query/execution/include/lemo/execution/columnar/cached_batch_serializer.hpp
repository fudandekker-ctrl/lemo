// Apache Spark 4.0.1 CachedBatchSerializer.scala / InMemoryRelation.scala.
// C++ adaptation of 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/rdd/storage_level.hpp"
#include "lemo/rdd/accumulator.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo { class TaskContext; class DiskCacheGeneration; }
namespace lemo::sql::internal { class SQLConf; }
namespace lemo::execution::columnar {
// Source CachedBatch metadata. Payload remains a native DataChunk in the original
// RDD; this interface never creates a driver collection or a row/value codec.
class CachedBatch {
public:
    virtual ~CachedBatch() = default;
    virtual int32_t num_rows() const = 0;
    virtual int64_t size_in_bytes() const = 0;
};
// Source SimpleMetricsCachedBatch exposes five metadata fields per column;
// payload/statistics evaluation remains native. No InternalRow encoding is added.
class SimpleMetricsCachedBatch : public CachedBatch {
public:
    virtual const std::vector<int64_t> &column_sizes_in_bytes() const = 0;
    int64_t size_in_bytes() const override;
};
class CacheBatchFilter final : public PlanningHeapObject {
public:
    using Ptr=PlanningBorrow<const CacheBatchFilter>;
    // Bounds are inclusive. The native evaluator uses source SQL comparison/null
    // semantics, not C++ Value ordering. PrefixRange compares the first length(l)
    // characters of both bounds to l, exactly as the upstream StartsWith case.
    enum class Kind { True,And,Or,Contains,LowerLT,LiteralLTUpper,LowerLE,LiteralLEUpper,
        HasNull,HasNonNull,PrefixRange };
private:
    using Fields=catalyst::PlanningFields<Kind,int32_t,cppgc::Member<const catalyst::Literal>,
        std::vector<cppgc::Member<const CacheBatchFilter>>>;
    struct GCArgs {Fields fields;};
    friend struct catalyst::NodeFactory<CacheBatchFilter>;
    static GCArgs prepare(PlanningOwnerAccess &,Kind,int32_t=-1,
        PlanningBorrow<const catalyst::Literal> = {},std::vector<Ptr> = {});
public:
    CacheBatchFilter(PlanningOwnerAccess &a,GCArgs &&v) noexcept:PlanningHeapObject(a),fields_(std::move(v.fields)){}
    Kind kind() const{return fields_.get<0>();}
    int32_t column_ordinal() const{return fields_.get<1>();}
    PlanningBorrow<const catalyst::Literal> literal() const{return catalyst::CurrentAccess::get().local(fields_.get<2>());}
    std::vector<Ptr> children() const{auto a=catalyst::CurrentAccess::get();return catalyst::FieldRead<std::vector<cppgc::Member<const CacheBatchFilter>>>::read(a,fields_.get<3>());}
    void Trace(cppgc::Visitor *v) const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
private:
    Fields fields_;
};
class TaskCacheStatistics;
class TaskCacheScanMetrics;
// Closed native factories: no caller-provided accumulator/control block, function,
// managed pointer or Root can enter these leases. Task copies retain source IDs.
class CacheStatisticsCounters final {
public:
    static CacheStatisticsCounters create(SparkContext &);
    int64_t size_in_bytes() const;
    int64_t row_count() const;
    int64_t materialized_partitions() const;
    std::shared_ptr<TaskCacheStatistics> task_attachment(TaskContext &) const;
    void validate() const;
private:
    struct State;
    explicit CacheStatisticsCounters(std::shared_ptr<State> state) : state_(std::move(state)) {}
    std::shared_ptr<State> state_;
};
class TaskCacheStatistics final {
public:
    void batch(int64_t bytes, int64_t rows);
private:
    friend class CacheStatisticsCounters;
    TaskCacheStatistics(std::shared_ptr<util::LongAccumulator>,std::shared_ptr<util::LongAccumulator>,
        std::shared_ptr<util::LongAccumulator>);
    void completed(TaskContext &);
    std::shared_ptr<util::LongAccumulator> bytes_, rows_, partitions_;
};
class CacheScanCounters final {
public:
    static CacheScanCounters create(SparkContext &, bool enable_test_counters);
    metric::SQLMetricMap metrics() const;
    bool test_counters_enabled() const;
    void reset_test_counters() const;
    int64_t read_partitions() const;
    int64_t read_batches() const;
    std::shared_ptr<TaskCacheScanMetrics> task_attachment(TaskContext &, bool row_path) const;
    void validate() const;
private:
    struct State;
    explicit CacheScanCounters(std::shared_ptr<State> state) : state_(std::move(state)) {}
    std::shared_ptr<State> state_;
};
class TaskCacheScanMetrics final {
public:
    // Call once for each emitted cached batch (row path), or decoded native batch
    // (columnar path). Empty partitions do not increment readPartitions.
    void batch(int64_t rows);
private:
    friend class CacheScanCounters;
    TaskCacheScanMetrics(metric::SQLMetric::Ptr,std::shared_ptr<util::LongAccumulator>,
        std::shared_ptr<util::LongAccumulator>);
    metric::SQLMetric::Ptr output_;
    std::shared_ptr<util::LongAccumulator> partitions_, batches_;
    bool partition_seen_ = false;
};
class CacheRuntime : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CacheRuntime>;
    using Attributes = catalyst::LogicalPlan::Attributes;
    using Expressions = catalyst::LogicalPlan::Expressions;
    // Owner-only compilation/admission boundary. Returned native RDDs retain
    // actual dependencies and partition identity. Tasks must not reenter this
    // managed runtime. persist installs TaskCacheStatistics on partition reads;
    // completed partitions count only after successful, uninterrupted completion.
    virtual PlanningRDD::Ptr encode(PlanningRDD::Ptr, const Attributes &,storage::StorageLevel::Ptr,
        const sql::internal::SQLConf &,bool columnar_input) const = 0;
    // Compile the typed statistics tree with DuckDB. Missing min/max, unknown
    // native comparisons or unavailable metadata must retain a batch. This is
    // pruning only: it never replaces the ordinary row predicate above scan.
    virtual PlanningRDD::Ptr filter(PlanningRDD::Ptr,const std::vector<CacheBatchFilter::Ptr> &,const Attributes &) const = 0;
    virtual PlanningRDD::Ptr decode(PlanningRDD::Ptr,const Attributes &,const Attributes &,
        const sql::internal::SQLConf &,bool columnar_output,SparkPlan::Ptr scan) const = 0;
    virtual PlanningRDD::Ptr persist(PlanningRDD::Ptr,storage::StorageLevel::Ptr,const std::string &,
        const CacheStatisticsCounters &) const = 0;
    virtual void unpersist(PlanningRDD::Ptr,bool blocking) const = 0;
    // Only runtimes with a Worker-backed generation opt into preparation.
    // Associate the exact RDD with its generation and retain deferred release
    // obligations if eviction races the fill.
    virtual bool supports_disk_fill() const { return false; }
    virtual std::shared_ptr<DiskCacheGeneration> disk_generation(PlanningRDD::Ptr) const { return {}; }
    // Retain the exact generation already selected by a cached read. This
    // lookup does not create a generation or switch to a later publication.
    virtual std::shared_ptr<const DiskCacheGeneration> retain_disk_generation(
        PlanningRDD::Ptr, uint64_t, uint32_t) const { return {}; }
    // Publish readiness and statistics together only while this is still
    // the runtime's current generation. Return false after retirement.
    virtual bool disk_fill_completed(PlanningRDD::Ptr, const DiskCacheGeneration &) const { return false; }
    struct DiskStatistics { uint64_t bytes; uint64_t rows; };
    // An owner-local observation of the exact RDD's current sealed generation.
    // Return no observation for incomplete, retired or replaced generations.
    virtual std::optional<DiskStatistics> disk_cache_statistics(PlanningRDD::Ptr) const { return {}; }
    virtual PlanningRDD::Ptr with_scan_metrics(PlanningRDD::Ptr,const CacheScanCounters &,
        bool row_path) const = 0;
protected:
    explicit CacheRuntime(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class CachedBatchSerializer : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CachedBatchSerializer>;
    using Attributes = catalyst::LogicalPlan::Attributes;
    using Expressions = catalyst::LogicalPlan::Expressions;
    virtual bool supports_columnar_input(const Attributes &) const = 0;
    virtual bool supports_columnar_output(const catalyst::PlanSchema &) const = 0;
    virtual std::optional<std::vector<std::string>> vector_types(const Attributes &,
        const sql::internal::SQLConf &) const { return {}; }
    virtual PlanningRDD::Ptr convert_internal_row_to_cached_batch(PlanningRDD::Ptr,const Attributes &,
        storage::StorageLevel::Ptr,const sql::internal::SQLConf &) const = 0;
    virtual PlanningRDD::Ptr convert_columnar_batch_to_cached_batch(PlanningRDD::Ptr,const Attributes &,
        storage::StorageLevel::Ptr,const sql::internal::SQLConf &) const = 0;
    virtual PlanningRDD::Ptr build_filter(PlanningRDD::Ptr,const Expressions &,const Attributes &) const = 0;
    virtual PlanningRDD::Ptr convert_cached_batch_to_columnar_batch(PlanningRDD::Ptr,const Attributes &,
        const Attributes &,const sql::internal::SQLConf &,SparkPlan::Ptr scan) const = 0;
    virtual PlanningRDD::Ptr convert_cached_batch_to_internal_row(PlanningRDD::Ptr,const Attributes &,
        const Attributes &,const sql::internal::SQLConf &,SparkPlan::Ptr scan) const = 0;
protected:
    explicit CachedBatchSerializer(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Source SimpleMetricsCachedBatchSerializer: compile only safe statistics
// predicates. Unsupported predicates are conservatively excluded from pruning.
class SimpleMetricsCachedBatchSerializer : public CachedBatchSerializer {
public:
    PlanningRDD::Ptr build_filter(PlanningRDD::Ptr,const Expressions &,const Attributes &) const override;
protected:
    explicit SimpleMetricsCachedBatchSerializer(PlanningOwnerAccess &a) noexcept:CachedBatchSerializer(a){}
    virtual CacheRuntime::Ptr filter_runtime() const=0;
};
// JVM ColumnBuilder, ColumnAccessor and unsafe rows are replaced at this typed
// native boundary by DuckDB's own vectors/compression/filter/projection. No
// provider is installed here and no identity conversion pretends to cache data.
class DefaultCachedBatchSerializer final : public SimpleMetricsCachedBatchSerializer {
    struct GCArgs { cppgc::Member<const CacheRuntime> runtime; };
    friend struct catalyst::NodeFactory<DefaultCachedBatchSerializer>;
    static GCArgs prepare(PlanningOwnerAccess &,CacheRuntime::Ptr);
public:
    DefaultCachedBatchSerializer(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : SimpleMetricsCachedBatchSerializer(access),runtime_(args.runtime) {}
    bool supports_columnar_input(const Attributes &) const override { return false; }
    bool supports_columnar_output(const catalyst::PlanSchema &) const override;
    std::optional<std::vector<std::string>> vector_types(const Attributes &,const sql::internal::SQLConf &) const override;
    PlanningRDD::Ptr convert_internal_row_to_cached_batch(PlanningRDD::Ptr,const Attributes &,
        storage::StorageLevel::Ptr,const sql::internal::SQLConf &) const override;
    PlanningRDD::Ptr convert_columnar_batch_to_cached_batch(PlanningRDD::Ptr,const Attributes &,
        storage::StorageLevel::Ptr,const sql::internal::SQLConf &) const override;
    PlanningRDD::Ptr convert_cached_batch_to_columnar_batch(PlanningRDD::Ptr,const Attributes &,
        const Attributes &,const sql::internal::SQLConf &,SparkPlan::Ptr scan) const override;
    PlanningRDD::Ptr convert_cached_batch_to_internal_row(PlanningRDD::Ptr,const Attributes &,
        const Attributes &,const sql::internal::SQLConf &,SparkPlan::Ptr scan) const override;
    void Trace(cppgc::Visitor *v) const override { SimpleMetricsCachedBatchSerializer::Trace(v);v->Trace(runtime_); }
protected:
    CacheRuntime::Ptr filter_runtime() const override{return runtime();}
private:
    CacheRuntime::Ptr runtime() const { return catalyst::CurrentAccess::get().local(runtime_); }
    cppgc::Member<const CacheRuntime> runtime_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::columnar::CacheStatisticsCounters> {
    static execution::columnar::CacheStatisticsCounters prepare(execution::columnar::CacheStatisticsCounters v) { v.validate();return v; }
    static void validate(const execution::columnar::CacheStatisticsCounters &v) { v.validate(); }
};
template<> struct NativeQualification<execution::columnar::CacheScanCounters> {
    static execution::columnar::CacheScanCounters prepare(execution::columnar::CacheScanCounters v) { v.validate();return v; }
    static void validate(const execution::columnar::CacheScanCounters &v) { v.validate(); }
};
}
