#include "lemo/plan/capacity.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <charconv>
#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace lemo {
namespace {
constexpr size_t max_bytes = 64 * 1024 * 1024;
constexpr uint64_t max_entries = 10000;
constexpr uint64_t max_total_entries = 4000000;
constexpr uint32_t execution_plan_version_with_storage_schema = 32;
constexpr uint32_t execution_plan_version_without_cache = 26;
constexpr uint32_t execution_plan_version_with_partition_spec = 28;
constexpr uint32_t execution_plan_version_with_partition_spec_and_cache = 29;
constexpr uint32_t execution_plan_version_with_multi_partition_spec = 30;
constexpr uint32_t execution_plan_version_with_multi_partition_spec_and_cache = 31;
const std::vector<std::pair<PartitionRule, std::string>> rules{
    {PartitionRule::DuckDBHash, "duckdb_hash_2_0_0"}};
const std::vector<std::pair<StorageTypeId, std::string>> types{
    {StorageTypeId::BigInt, "bigint"}, {StorageTypeId::Decimal, "decimal"},
    {StorageTypeId::Boolean, "boolean"}, {StorageTypeId::Varchar, "varchar"},
    {StorageTypeId::Date, "date"}, {StorageTypeId::Integer, "integer"}, {StorageTypeId::Double, "double"}, {StorageTypeId::SmallInt, "smallint"}, {StorageTypeId::Float, "float"}, {StorageTypeId::Uuid, "uuid"}, {StorageTypeId::Blob, "blob"}, {StorageTypeId::Timestamp, "timestamp"}, {StorageTypeId::Time, "time"}, {StorageTypeId::TimestampTz, "timestamptz"}, {StorageTypeId::TinyInt, "tinyint"}, {StorageTypeId::UTinyInt, "utinyint"}, {StorageTypeId::USmallInt, "usmallint"}, {StorageTypeId::UInteger, "uinteger"}, {StorageTypeId::UBigInt, "ubigint"}};
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("saved plan: ") + message);
}
template <class T> std::string name(T value, const std::vector<std::pair<T, std::string>> &names) {
    for (const auto &entry : names) if (entry.first == value) return entry.second;
    throw std::runtime_error("saved plan: unknown enum");
}
void count_entries(uint64_t size, uint64_t &entries, uint64_t maximum = max_entries) {
    if (size > maximum || size > max_total_entries - entries)
        throw PlanCapacityExceeded("saved plan: entry capacity exceeded");
    entries += size;
}
struct Reader {
    std::istringstream in;
    uint64_t entries = 0;
    explicit Reader(const std::string &text) : in(text) {}
    std::string token() { std::string s; require(bool(in >> s), "missing token"); return s; }
    void field(const char *s) { require(token() == s, "unexpected field"); }
    uint64_t number(uint64_t maximum = UINT32_MAX) {
        const auto s = token(); uint64_t value = 0;
        const auto result = std::from_chars(s.data(), s.data() + s.size(), value);
        require(result.ec == std::errc{} && result.ptr == s.data() + s.size() && value <= maximum, "invalid integer");
        return value;
    }
    uint64_t count(uint64_t maximum = max_entries) {
        const auto value = number();
        count_entries(value, entries, maximum); return value;
    }
    std::string quoted() {
        in >> std::ws; require(in.peek() == '"', "expected quoted string");
        std::string s; require(bool(in >> std::quoted(s)), "invalid string"); return s;
    }
    template <class T> T enumeration(const std::vector<std::pair<T, std::string>> &names) {
        const auto s = token();
        for (const auto &entry : names) if (entry.second == s) return entry.first;
        throw std::runtime_error("saved plan: unknown enum");
    }
    StorageSchema schema() {
        field("schema"); const auto size = count(); StorageSchema result;
        for (uint64_t i = 0; i < size; ++i) {
            field("column"); const auto id = static_cast<uint32_t>(number());
            const auto label = quoted(); const auto kind = enumeration(types);
            const auto precision = static_cast<uint32_t>(number(38));
            const auto scale = static_cast<uint32_t>(number(38));
            require(kind == StorageTypeId::Decimal || (precision == 0 && scale == 0), "unexpected type parameters");
            const bool nullable = number(1);
            result.push_back({id, label, {kind, precision, scale}, nullable});
        }
        if (!result.empty()) validate_table_storage_schema(result);
        return result;
    }
};
template<class Writer> void schema(Writer &out, const StorageSchema &columns) {
    out << "schema " << columns.size() << '\n';
    for (const auto &column : columns)
        out << "column " << column.id << ' ' << wire_quoted(column.name) << ' ' << name(column.type.kind, types)
            << ' ' << column.type.precision << ' ' << column.type.scale << ' ' << column.nullable << '\n';
}
}

static void write_fragment(std::ostream &out, const NativeTaskFragment &fragment) {
    out << wire_quoted(encode_native_task_fragment(fragment));
}
static void write_fragment(WireSizeCounter &out, const NativeTaskFragment &fragment) {
    out << native_task_fragment_wire_size(fragment).quoted();
}
template<class Writer> static void write_checked_fragment(Writer &out, const NativeTaskFragment &fragment,
    const TaskComputationBase *checked) {
    if(checked)out<<wire_quoted(checked->encoded_fragment());
    else write_fragment(out,fragment);
}
template<class Writer> static void write_plan(Writer &out, const ExecutionPlan &plan, const std::string &query_id,
    const ExecutionPlanSnapshot *definition = nullptr) {
    const bool has_cache = std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
        return std::any_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task) {
            return std::any_of(task.inputs.begin(),task.inputs.end(),[](const auto &input) { return bool(input.cache); });
        });
    });
    const bool has_partition_spec = std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
        return stage.table_output && stage.table_output->partition_spec.has_value();
    });
    const bool has_multi_partition_spec = std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
        return stage.table_output && stage.table_output->partition_spec &&
            !stage.table_output->partition_spec->additional_fields.empty();
    });
    const bool has_storage_schema=std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
        return stage.table_output && !stage.table_output->storage_schema.empty();
    });
    const auto version = has_storage_schema ? execution_plan_version_with_storage_schema : has_multi_partition_spec
        ? (has_cache ? execution_plan_version_with_multi_partition_spec_and_cache : execution_plan_version_with_multi_partition_spec)
        : has_partition_spec
        ? (has_cache ? execution_plan_version_with_partition_spec_and_cache : execution_plan_version_with_partition_spec)
        : (has_cache ? execution_plan_wire_version : execution_plan_version_without_cache);
    out << "LEMO_EXECUTION_PLAN " << version << '\n';
    if (has_storage_schema) out << "features " << has_cache << ' ' << has_partition_spec << ' ' << has_multi_partition_spec << '\n';
    out << "query " << wire_quoted(query_id)
        << "\npartitions " << plan.partition_count << ' ' << name(plan.partition_rule, rules)
        << "\nresult " << plan.result_stage
        << "\nstrategy " << wire_quoted(plan.strategy_reason) << "\nsnapshots " << plan.snapshots.size() << '\n';
    out << "result_port " << plan.result_port << '\n';
    out << "historical_stages " << plan.historical_stages.size();
    for (auto id : plan.historical_stages) out << ' ' << id;
    out << '\n';
    for (const auto &s : plan.snapshots)
        out << "snapshot " << wire_quoted(s.table_id) << ' ' << s.catalog_revision << ' '
            << s.snapshot_id << ' ' << wire_quoted(s.metadata_uri) << '\n';
    out << "stages " << plan.stages.size() << '\n';
    for (const auto &s : plan.stages) {
        out << "stage " << s.id << '\n';
        {
            out << "shuffle_reads " << s.shuffle_reads.size() << '\n';
            for (const auto &read : s.shuffle_reads) {
                out << "shuffle_read " << read.id << ' ' << read.revision << ' ' << read.buckets << ' ' << read.inputs.size();
                for (const auto &input : read.inputs) out << ' ' << input.port << ' ' << input.exchange << ' ' << bool(input.read_group) << ' ' << input.read_group.value_or(0);
                out << ' ' << read.tasks.size(); for (auto task : read.tasks) out << ' ' << task;
                out << ' ' << read.boundaries.size(); for (auto boundary : read.boundaries) out << ' ' << boundary;
                out << '\n';
            }
        }
        out << "table_output " << bool(s.table_output) << '\n';
        if (s.table_output) {
            out << "table_port " << s.table_output->port << '\n';
            schema(out, scalar_storage_schema(s.table_output->schema));
            if (has_storage_schema) {out << "table_storage_schema\n";schema(out,s.table_output->storage_schema);
                out << "preserve_input_file " << s.table_output->preserve_input_file << '\n';}
            out << "table_destination " << wire_quoted(s.table_output->destination) << '\n';
            out << "partition_source " << s.table_output->identity_partition_source << '\n';
            if (has_partition_spec) {
                const auto &partition = s.table_output->partition_spec;
                out << "partition_spec " << bool(partition);
                if (partition) {
                    out << ' ' << partition->spec_id << ' ' << partition->source_id << ' ' << partition->field_id
                        << ' ' << wire_quoted(partition->name) << ' ' << wire_quoted(partition->transform);
                    if (has_multi_partition_spec) {
                        out << ' ' << partition->additional_fields.size();
                        for (const auto &field : partition->additional_fields)
                            out << ' ' << field.source_id << ' ' << field.field_id << ' '
                                << wire_quoted(field.name) << ' ' << wire_quoted(field.transform);
                    }
                }
                out << '\n';
            }
            out << "upload_registry " << wire_quoted(s.table_output->upload_registry) << '\n';
            out << "count_matched_rows " << s.table_output->count_matched_rows << '\n';
        }
        {
            out << "native_plan "; write_checked_fragment(out, *s.native_fragment,definition?definition->task_base(s.id,0)->computation().get():nullptr); out << '\n';
            {
                out << "native_variants " << s.native_variants.size() << '\n';
                uint32_t variant_index=0;
                for (const auto &variant : s.native_variants) {
                    ++variant_index;
                    out << "native_variant "; write_checked_fragment(out, variant,definition?definition->task_base(s.id,variant_index)->computation().get():nullptr); out << '\n';
                }
            }
            out << "exchanges " << s.exchanges.size() << '\n';
            for (const auto &exchange : s.exchanges) {
                out << "exchange " << exchange.id << ' ' << exchange.port << ' '
                    << unsigned(exchange.kind) << ' ' << exchange.buckets << ' ' << exchange.key_fields.size();
                for (auto key : exchange.key_fields) out << ' ' << key;
                out << '\n';
            }
        }
        out << "tasks " << s.tasks.size() << '\n';
        for (const auto &t : s.tasks) {
            out << "task " << t.id << ' ' << t.inputs.size() << '\n';
            out << "native_task_variant " << t.native_variant << ' ' << bool(t.partition_id)
                << ' ' << t.partition_id.value_or(0) << '\n';
            for (const auto &i : t.inputs) {
                if (i.producer) {
                    out << "producer " << i.producer->stage_id << ' ' << i.producer->task_id << ' ' << i.producer->partition;
                    out << ' ' << i.producer->port;
                }
                else if (i.empty) out << "empty";
                else if (i.cache) out << "cache " << i.cache->generation << ' ' << i.cache->partition;
                else if (!i.uri.empty()) out << "uri " << wire_quoted(i.uri);
                else throw std::invalid_argument("input requires a Worker-readable storage URI");
                out << " range " << i.range.has_value();
                if (i.range) out << ' ' << i.range->begin << ' ' << i.range->end;
                {
                    out << " shared_shuffle " << bool(i.shuffle);
                    if (i.shuffle) out << ' ' << i.shuffle->map_begin << ' ' << i.shuffle->map_end << ' ' << i.shuffle->bucket_end;
                }
                out << '\n';
                schema(out, i.parquet_read_schema);
            }
            {
                out << "input_ports " << t.input_ports.size() << '\n';
                for (const auto &port : t.input_ports) {
                    out << "input_port " << port.port << ' ' << unsigned(port.kind) << ' ' << port.exchange << ' ' << port.inputs.size();
                    for (auto index : port.inputs) out << ' ' << index;
                    out << ' ' << bool(port.read_group) << ' ' << port.read_group.value_or(0);
                    out << '\n';
                }
                out << "output_ports " << t.output_ports.size() << '\n';
                for (const auto &port : t.output_ports) {
                    out << "output_port " << port.port << ' ' << unsigned(port.layout)
                        << ' ' << port.buckets << ' ' << port.partition << ' ' << port.key_fields.size();
                    for (auto key : port.key_fields) out << ' ' << key;
                    out << '\n';
                }
            }
        }
    }
}
static std::string encode_plan_impl(const ExecutionPlan &plan, const std::string &query_id,
    ExecutionPlan *validated) {
    validate_plan(plan);
    require(!query_id.empty(), "empty query identity");
    std::ostringstream out;
    write_plan(out, plan, query_id);
    auto text = out.str();
    // Apply exactly the same size, field and graph constraints to both directions.
    if (validated) *validated = decode_plan(text, query_id);
    else decode_plan(text, query_id);
    return text;
}
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id) {
    return encode_plan_impl(plan,query_id,nullptr);
}
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id, ExecutionPlan *validated) {
    return encode_plan_impl(plan,query_id,validated);
}
// The decoder's field/count limits also apply to in-process snapshots. Graph,
// schema, URI and native computation validity are checked by validate_plan.
static void validate_snapshot_capacity(const ExecutionPlan &plan, const std::string &query) {
    require(!query.empty(), "empty query identity");
    require(plan.partition_count <= max_entries, "partition count limit");
    uint64_t entries = 0;
    const auto count = [&](uint64_t size) {
        count_entries(size, entries);
    };
    count(plan.snapshots.size());
    for (const auto &snapshot : plan.snapshots)
        require(snapshot.catalog_revision >= 0 && snapshot.snapshot_id >= 0, "negative source snapshot");
    count(plan.stages.size());
    for (const auto &stage : plan.stages) {
        count(stage.shuffle_reads.size());
        for (const auto &read : stage.shuffle_reads) {
            require(read.revision <= 1 && read.buckets <= 4096, "Shuffle read field limit");
            count(read.inputs.size()); count(read.tasks.size()); count(read.boundaries.size());
            for (auto boundary : read.boundaries) require(boundary <= 4096, "Shuffle boundary limit");
        }
        if (stage.table_output) {count(stage.table_output->schema.size());count(stage.table_output->storage_schema.size());}
        require(stage.native_variants.size() <= 128, "native variant limit");
        count(stage.exchanges.size());
        for (const auto &exchange : stage.exchanges) {
            require(unsigned(exchange.kind) <= 4 && exchange.buckets <= max_entries, "exchange field limit");
            // v18 counts every output key list; empty lists add zero.
            count(exchange.key_fields.size());
        }
        count_entries(stage.tasks.size(), entries, max_execution_partitions);
        for (const auto &task : stage.tasks) {
            require(task.native_variant <= 128, "task variant limit");
            count(task.inputs.size());
            for (const auto &input : task.inputs) {
                count(input.parquet_read_schema.size());
                if (input.range)require(input.range->begin <= INT64_MAX && input.range->end <= INT64_MAX, "input range limit");
            }
            count(task.input_ports.size());
            for (const auto &port : task.input_ports) {
                const auto kind = unsigned(port.kind);
                require(kind <= 4 || kind == 9 || kind == 10, "retired partition read kind");
                count(port.inputs.size());
            }
            count(task.output_ports.size());
            for (const auto &port : task.output_ports) {
                require(unsigned(port.layout) <= 3 && port.buckets <= max_entries, "output field limit");
                count(port.key_fields.size());
            }
        }
    }
}
ExecutionPlanSnapshot::ExecutionPlanSnapshot(ExecutionPlan plan, std::string query, const ExecutionPlanSnapshot *base, std::shared_ptr<const ExecutionPlanValidation> proof)
    : plan_(std::move(plan)), query_(std::move(query)) {
    order_ = validate_plan_reusing(plan_, base ? base->validation_ : proof, validation_, reuse_);
    validate_snapshot_capacity(plan_, query_);
    WireSizeCounter counter;
    write_plan(counter, plan_, query_);
    wire_size_ = counter.size();
    if (wire_size_.bytes > max_bytes) throw PlanCapacityExceeded("saved plan: byte capacity exceeded");
}
std::string ExecutionPlanSnapshot::wire() const {
    // A query-local set of Exchange targets has no standalone Result action.
    if (!preparation_roots().empty()) throw std::logic_error("cannot export an Exchange preparation graph");
    std::ostringstream out;
    write_plan(out, plan_, query_, this);
    return out.str();
}
const std::string &ExecutionPlanSnapshot::sha256() const {
    std::call_once(digest_once_, [&] {
        const auto encoded = [&] {
            StartupTrace timing("plan","snapshot.canonical_wire");
            if (preparation_roots().empty()) return wire();
            // Bind the internal action to the exact targets without extending
            // the saved-plan or Worker wire formats.
            std::ostringstream out;
            out << "ExchangePreparation";
            for (auto id : preparation_roots()) out << ' ' << id;
            out << '\n';
            write_plan(out, plan_, query_, this);
            return out.str();
        }();
        StartupTrace timing("plan","snapshot.hash");
        digest_ = fingerprint_bytes(encoded).sha256;
    });
    return digest_;
}
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan plan, const std::string &query) {
    return std::shared_ptr<const ExecutionPlanSnapshot>(new ExecutionPlanSnapshot(std::move(plan),query));
}
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan plan, const std::string &query,
    const std::shared_ptr<const ExecutionPlanSnapshot> &base) {
    if (base && base->query() != query) throw std::invalid_argument("snapshot base query mismatch");
    return std::shared_ptr<const ExecutionPlanSnapshot>(new ExecutionPlanSnapshot(std::move(plan),query,base.get()));
}
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot_from_validation(ExecutionPlan plan, const std::string &query,
    const std::shared_ptr<const ExecutionPlanValidation> &proof) {
    return std::shared_ptr<const ExecutionPlanSnapshot>(new ExecutionPlanSnapshot(std::move(plan),query,nullptr,proof));
}
ExecutionPlan decode_plan(const std::string &text, const std::string &expected_query_id) {
    if(text.size()>max_bytes)throw PlanCapacityExceeded("saved plan: byte capacity exceeded");
    require(!text.empty() && text.find('\0') == std::string::npos, "invalid payload size or NUL");
    Reader r(text); r.field("LEMO_EXECUTION_PLAN"); const auto version = r.number();
    const bool has_storage_schema = version == execution_plan_version_with_storage_schema;
    bool has_multi_partition_spec = version == execution_plan_version_with_multi_partition_spec ||
        version == execution_plan_version_with_multi_partition_spec_and_cache;
    bool has_partition_spec = has_multi_partition_spec || version == execution_plan_version_with_partition_spec ||
        version == execution_plan_version_with_partition_spec_and_cache;
    bool has_cache = version == execution_plan_wire_version ||
        version == execution_plan_version_with_partition_spec_and_cache ||
        version == execution_plan_version_with_multi_partition_spec_and_cache;
    require(has_storage_schema || version == execution_plan_version_without_cache || version == execution_plan_wire_version ||
        has_partition_spec,
        "unsupported version; recompile saved plan");
    if (has_storage_schema) {
        r.field("features");has_cache=r.number(1);has_partition_spec=r.number(1);has_multi_partition_spec=r.number(1);
        require(!has_multi_partition_spec || has_partition_spec,"invalid storage plan features");
    }
    r.field("query"); require(!expected_query_id.empty() && r.quoted() == expected_query_id, "query identity mismatch");
    ExecutionPlan plan;
    r.field("partitions"); plan.partition_count = static_cast<uint32_t>(r.number(max_entries)); plan.partition_rule = r.enumeration(rules);
    r.field("result"); plan.result_stage = static_cast<uint32_t>(r.number());
    r.field("strategy"); plan.strategy_reason = r.quoted();
    r.field("snapshots"); const auto snapshots = r.count();
    r.field("result_port"); plan.result_port = r.number();
    r.field("historical_stages"); const auto historical = r.count();
    for (uint64_t i = 0; i < historical; ++i) plan.historical_stages.push_back(r.number());
    for (uint64_t i = 0; i < snapshots; ++i) {
        r.field("snapshot"); SourceSnapshot s; s.table_id = r.quoted();
        s.catalog_revision = static_cast<int64_t>(r.number(INT64_MAX));
        s.snapshot_id = static_cast<int64_t>(r.number(INT64_MAX)); s.metadata_uri = r.quoted(); plan.snapshots.push_back(s);
    }
    r.field("stages"); const auto stages = r.count();
    for (uint64_t i = 0; i < stages; ++i) {
        r.field("stage"); PlanStage s; s.id = static_cast<uint32_t>(r.number());
        {
            r.field("shuffle_reads"); const auto count = r.count();
            for (uint64_t j = 0; j < count; ++j) {
                r.field("shuffle_read"); PhysicalShuffleReadGroup read;
                read.id = r.number(); read.revision = r.number(1); read.buckets = r.number(4096);
                const auto ports = r.count();
                for (uint64_t k = 0; k < ports; ++k) {
                    PhysicalShuffleReadInput input; input.port = r.number(); input.exchange = r.number();
                    const bool grouped = r.number(1); const auto group = r.number();
                    if (grouped) input.read_group = group; else require(!group,"ungrouped Shuffle read has an identity");
                    read.inputs.push_back(std::move(input));
                }
                const auto tasks = r.count(); for (uint64_t k = 0; k < tasks; ++k) read.tasks.push_back(r.number());
                const auto boundaries = r.count(); for (uint64_t k = 0; k < boundaries; ++k) read.boundaries.push_back(r.number(4096));
                s.shuffle_reads.push_back(std::move(read));
            }
        }
        r.field("table_output");
        if (r.number(1)) {
            r.field("table_port"); TableOutput table; table.port = r.number(); table.schema = logical_scalar_schema(r.schema());
            if (has_storage_schema) {r.field("table_storage_schema");table.storage_schema=r.schema();
                r.field("preserve_input_file");table.preserve_input_file=r.number(1);}
            r.field("table_destination"); table.destination = r.quoted();
            r.field("partition_source"); table.identity_partition_source = r.number();
            if (has_partition_spec) {
                r.field("partition_spec");
                if (r.number(1)) {
                    IcebergWritePartitionSpec partition;
                    partition.spec_id = r.number();
                    partition.source_id = r.number();
                    partition.field_id = r.number();
                    partition.name = r.quoted();
                    partition.transform = r.quoted();
                    const auto additional = has_multi_partition_spec ? r.number(max_entries - 1) : 0;
                    require(additional < table.schema.size(), "partition specification exceeds table schema");
                    for (size_t i = 0; i < additional; ++i) {
                        IcebergWritePartitionField extra;
                        extra.source_id = r.number();
                        extra.field_id = r.number();
                        extra.name = r.quoted();
                        extra.transform = r.quoted();
                        partition.additional_fields.push_back(std::move(extra));
                    }
                    table.partition_spec = std::move(partition);
                }
            }
            r.field("upload_registry"); table.upload_registry = r.quoted();
            r.field("count_matched_rows"); table.count_matched_rows = r.number(1);
            s.table_output = std::move(table);
        }
        r.field("native_plan"); const auto payload = r.quoted();
        if (!payload.empty()) s.native_fragment = decode_native_task_fragment(payload);
        {
            r.field("native_variants"); const auto count = r.number(128);
            for (uint64_t j = 0; j < count; ++j) {
                r.field("native_variant"); s.native_variants.push_back(decode_native_task_fragment(r.quoted()));
            }
        }
        require(s.native_fragment.has_value(), "native Stage fragment required");
        r.field("exchanges"); auto count = r.count();
        for (uint64_t j = 0; j < count; ++j) {
            r.field("exchange"); PlanExchange exchange; exchange.id = r.number(); exchange.port = r.number();
            exchange.kind = static_cast<ExchangeKind>(r.number(4)); exchange.buckets = r.number(max_entries);
            {
                const auto keys = r.count();
                for (uint64_t k = 0; k < keys; ++k) exchange.key_fields.push_back(r.number());
            }
            s.exchanges.push_back(exchange);
        }
        r.field("tasks"); const auto tasks = r.count(max_execution_partitions);
        for (uint64_t j = 0; j < tasks; ++j) {
            r.field("task"); PlanTask t; t.id = static_cast<uint32_t>(r.number());
            const auto inputs = r.count();
            {
                r.field("native_task_variant"); t.native_variant = r.number(128);
                const bool has_partition = r.number(1); const auto partition = r.number();
                if (has_partition) t.partition_id = partition;
                else require(!partition, "logical partition without domain flag");
            }
            for (uint64_t k = 0; k < inputs; ++k) {
                PlanInput input; const auto kind = r.token();
                if (kind == "empty") input.empty = true;
                else if (kind == "uri") input.uri = r.quoted();
                else if (kind == "cache" && has_cache)
                    input.cache = CachedPartitionRef{r.number(UINT64_MAX),static_cast<uint32_t>(r.number(4095))};
                else if (kind == "file") throw std::invalid_argument("master-local input files are retired; use Worker-readable storage URI");
                else if (kind == "producer") {
                    const auto stage = static_cast<uint32_t>(r.number());
                    const auto task = static_cast<uint32_t>(r.number());
                    input.producer = ProducerPartition{stage, task, static_cast<uint32_t>(r.number())};
                    input.producer->port = r.number();
                } else throw std::runtime_error("saved plan: unknown source");
                r.field("range");
                if (r.number(1)) {
                    const auto begin = r.number(INT64_MAX), end = r.number(INT64_MAX);
                    input.range = ParquetReadRange{begin, end};
                }
                {
                    r.field("shared_shuffle");
                    if (r.number(1)) {
                        SharedShuffleRead read;
                        read.map_begin = r.number(max_execution_partitions);
                        read.map_end = r.number(max_execution_partitions);
                        read.bucket_end = r.number(max_entries);
                        input.shuffle = read;
                    }
                }
                input.parquet_read_schema=r.schema();
                t.inputs.push_back(input);
            }
            r.field("input_ports"); auto count = r.count();
            for (uint64_t k = 0; k < count; ++k) {
                r.field("input_port"); PlanInputPort port; port.port = r.number();
                const auto read_kind = r.number(10); require(read_kind<=4 || read_kind==9 || read_kind==10,"retired partition read kind");
                port.kind = static_cast<PartitionReadKind>(read_kind); port.exchange = r.number();
                auto size = r.count();
                for (uint64_t m = 0; m < size; ++m) port.inputs.push_back(r.number());
                const bool grouped=r.number(1);const auto group=r.number();if(grouped)port.read_group=group;else require(!group,"group on ungrouped read");
                t.input_ports.push_back(std::move(port));
            }
            r.field("output_ports"); count = r.count();
            for (uint64_t k = 0; k < count; ++k) {
                r.field("output_port"); TaskOutputPort port; port.port = r.number();
                port.layout = static_cast<OutputLayout>(r.number(3)); port.buckets = r.number(max_entries);
                port.partition = r.number();
                {
                    const auto keys = r.count();
                    for (uint64_t m = 0; m < keys; ++m) port.key_fields.push_back(r.number());
                }
                t.output_ports.push_back(port);
            }
            s.tasks.push_back(std::move(t));
        }
        plan.stages.push_back(std::move(s));
    }
    r.in >> std::ws; require(r.in.eof(), "trailing data");
    if (has_partition_spec) {
        require(std::any_of(plan.stages.begin(), plan.stages.end(), [&](const auto &stage) {
            return stage.table_output && stage.table_output->partition_spec &&
                (!has_multi_partition_spec || !stage.table_output->partition_spec->additional_fields.empty());
        }), "saved plan version requires a fixed partition specification");
    }
    validate_plan(plan);
    return plan;
}
} // namespace lemo
