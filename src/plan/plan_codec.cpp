#include "cspark/plan/plan.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <charconv>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
constexpr size_t max_bytes = 8 * 1024 * 1024;
constexpr uint64_t max_entries = 10000;
const std::vector<std::pair<PartitionRule, std::string>> rules{
    {PartitionRule::DuckDBHash, "duckdb_hash_2_0_0"}};
const std::vector<std::pair<TypeKind, std::string>> types{
    {TypeKind::BigInt, "bigint"}, {TypeKind::Decimal, "decimal"},
    {TypeKind::Boolean, "boolean"}, {TypeKind::Varchar, "varchar"},
    {TypeKind::Date, "date"}, {TypeKind::Integer, "integer"}, {TypeKind::Double, "double"}, {TypeKind::SmallInt, "smallint"}, {TypeKind::Float, "float"}, {TypeKind::Uuid, "uuid"}, {TypeKind::Blob, "blob"}, {TypeKind::Timestamp, "timestamp"}, {TypeKind::Time, "time"}, {TypeKind::TimestampTz, "timestamptz"}, {TypeKind::TinyInt, "tinyint"}, {TypeKind::UTinyInt, "utinyint"}, {TypeKind::USmallInt, "usmallint"}, {TypeKind::UInteger, "uinteger"}, {TypeKind::UBigInt, "ubigint"}};
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("saved plan: ") + message);
}
template <class T> std::string name(T value, const std::vector<std::pair<T, std::string>> &names) {
    for (const auto &entry : names) if (entry.first == value) return entry.second;
    throw std::runtime_error("saved plan: unknown enum");
}
void count_entries(uint64_t size, uint64_t &entries) {
    if (size > max_entries || size > 100000 - entries)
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
    uint64_t count() {
        const auto value = number();
        count_entries(value, entries); return value;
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
    Schema schema() {
        field("schema"); const auto size = count(); Schema result;
        for (uint64_t i = 0; i < size; ++i) {
            field("column"); const auto id = static_cast<uint32_t>(number());
            const auto label = quoted(); const auto kind = enumeration(types);
            const auto precision = static_cast<uint32_t>(number(38));
            const auto scale = static_cast<uint32_t>(number(38));
            require(kind == TypeKind::Decimal || (precision == 0 && scale == 0), "unexpected type parameters");
            const bool nullable = number(1);
            result.push_back({id, label, {kind, precision, scale}, nullable});
        }
        if (!result.empty()) validate_schema(result);
        return result;
    }
};
template<class Writer> void schema(Writer &out, const Schema &columns) {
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
template<class Writer> static void write_plan(Writer &out, const ExecutionPlan &plan, const std::string &query_id) {
    bool composite = false;
    for (const auto &stage : plan.stages) {
        for (const auto &exchange : stage.exchanges) composite |= !exchange.key_fields.empty();
        for (const auto &task : stage.tasks) for (const auto &port : task.output_ports) composite |= !port.key_fields.empty();
    }
    bool native_variants = false;
    for (const auto &stage : plan.stages) {
        native_variants |= !stage.native_variants.empty();
        for (const auto &task : stage.tasks) native_variants |= task.native_variant || task.partition_id.has_value();
    }
    const bool shuffle_reads = composite || std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return !stage.shuffle_reads.empty();});
    native_variants |= shuffle_reads;
    const bool physical_read = native_variants || std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &s) { return s.physical_read.has_value(); });
    out << "CSPARK_EXECUTION_PLAN " << (composite ? 17 : shuffle_reads ? 16 : native_variants ? 15 : physical_read ? 14 : 13) << "\nquery " << wire_quoted(query_id)
        << "\npartitions " << plan.partition_count << ' ' << name(plan.partition_rule, rules)
        << "\nresult " << plan.result_stage << ' ' << wire_quoted("SELECT * FROM input")
        << "\nstrategy " << wire_quoted(plan.strategy_reason) << "\nsnapshots " << plan.snapshots.size() << '\n';
    out << "result_port " << plan.result_port << '\n';
    for (const auto &s : plan.snapshots)
        out << "snapshot " << wire_quoted(s.table_id) << ' ' << s.catalog_revision << ' '
            << s.snapshot_id << ' ' << wire_quoted(s.metadata_uri) << '\n';
    out << "stages " << plan.stages.size() << '\n';
    for (const auto &s : plan.stages) {
        out << "stage " << s.id << ' ' << "local_plan" << ' ' << wire_quoted(std::string{})
            << ' ' << wire_quoted(std::string{}) << '\n';
        if (physical_read) {
            out << "physical_read " << bool(s.physical_read);
            if (s.physical_read) {
                const auto &read = *s.physical_read;
                out << ' ' << read.plan << ' ' << read.node << ' ' << read.revision << ' ' << read.buckets << ' ' << read.boundaries.size();
                for (auto boundary : read.boundaries) out << ' ' << boundary;
            }
            out << '\n';
        }
        if (shuffle_reads) {
            out << "shuffle_reads " << s.shuffle_reads.size() << '\n';
            for (const auto &read : s.shuffle_reads) {
                out << "shuffle_read " << read.id << ' ' << read.revision << ' ' << read.buckets << ' ' << read.inputs.size();
                for (const auto &input : read.inputs) out << ' ' << input.port << ' ' << input.exchange << ' ' << bool(input.read_group) << ' ' << input.read_group.value_or(0);
                out << ' ' << read.tasks.size(); for (auto task : read.tasks) out << ' ' << task;
                out << ' ' << read.boundaries.size(); for (auto boundary : read.boundaries) out << ' ' << boundary;
                out << '\n';
            }
        }
        out << "explicit_read_sets 0 dataset_input none\n";
        out << "table_output " << bool(s.table_output) << '\n';
        if (s.table_output) { out << "table_port " << s.table_output->port << '\n'; schema(out,s.table_output->schema); }
        // Reserved empty fields preserve current typed-plan wire positions.
        schema(out, {}); schema(out, {}); schema(out, {});
        {
            out << "native_plan "; write_fragment(out, *s.native_fragment); out << '\n';
            if (native_variants) {
                out << "native_variants " << s.native_variants.size() << '\n';
                for (const auto &variant : s.native_variants) {
                    out << "native_variant "; write_fragment(out, variant); out << '\n';
                }
            }
            out << "local_plan " << wire_quoted(std::string{}) << "\nexchanges " << s.exchanges.size() << '\n';
            for (const auto &exchange : s.exchanges) {
                out << "exchange " << exchange.id << ' ' << exchange.port << ' '
                    << unsigned(exchange.kind) << ' ' << exchange.buckets << ' ' << exchange.key_field;
                if (composite) { out << ' ' << exchange.key_fields.size(); for (auto key : exchange.key_fields) out << ' ' << key; }
                out << '\n';
            }
        }
        out << "tasks " << s.tasks.size() << '\n';
        for (const auto &t : s.tasks) {
            out << "task " << t.id << " 0 0 " << t.inputs.size() << '\n';
            out << "task_plan " << wire_quoted(std::string{}) << '\n';
            if (native_variants) out << "native_task_variant " << t.native_variant << ' ' << bool(t.partition_id)
                << ' ' << t.partition_id.value_or(0) << '\n';
            for (const auto &i : t.inputs) {
                if (i.producer) {
                    out << "producer " << i.producer->stage_id << ' ' << i.producer->task_id << ' ' << i.producer->partition;
                    out << ' ' << i.producer->port;
                }
                else if (i.empty) out << "empty";
                else if (!i.uri.empty()) out << "uri " << wire_quoted(i.uri);
                else throw std::invalid_argument("input requires a Worker-readable storage URI");
                out << " range " << i.range.has_value();
                if (i.range) out << ' ' << i.range->begin << ' ' << i.range->end;
                out << '\n';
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
                        << ' ' << port.buckets << ' ' << port.partition << ' ' << port.key_field;
                    if (composite) { out << ' ' << port.key_fields.size(); for (auto key : port.key_fields) out << ' ' << key; }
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
        if (stage.physical_read) {
            const auto &read = *stage.physical_read;
            require(read.revision <= 1 && read.buckets <= max_entries, "physical read field limit");
            count(read.boundaries.size());
            for (auto boundary : read.boundaries) require(boundary <= max_entries, "physical boundary limit");
        }
        count(stage.shuffle_reads.size());
        for (const auto &read : stage.shuffle_reads) {
            require(read.revision <= 1 && read.buckets <= 4096, "Shuffle read field limit");
            count(read.inputs.size()); count(read.tasks.size()); count(read.boundaries.size());
            for (auto boundary : read.boundaries) require(boundary <= 4096, "Shuffle boundary limit");
        }
        if (stage.table_output) count(stage.table_output->schema.size());
        require(stage.native_variants.size() <= 128, "native variant limit");
        count(stage.exchanges.size());
        for (const auto &exchange : stage.exchanges) {
            require(unsigned(exchange.kind) <= 3 && exchange.buckets <= max_entries, "exchange field limit");
            // Composite-key vectors are counted only in v17; empty vectors add zero.
            count(exchange.key_fields.size());
        }
        count(stage.tasks.size());
        for (const auto &task : stage.tasks) {
            require(task.native_variant <= 128, "task variant limit");
            count(task.inputs.size());
            for (const auto &input : task.inputs) if (input.range)
                require(input.range->begin <= INT64_MAX && input.range->end <= INT64_MAX, "input range limit");
            count(task.input_ports.size());
            for (const auto &port : task.input_ports) {
                const auto kind = unsigned(port.kind);
                require(kind <= 4 || kind == 9 || kind == 10, "retired partition read kind");
                count(port.inputs.size());
            }
            count(task.output_ports.size());
            for (const auto &port : task.output_ports) {
                require(unsigned(port.layout) <= 2 && port.buckets <= max_entries, "output field limit");
                count(port.key_fields.size());
            }
        }
    }
}
ExecutionPlanSnapshot::ExecutionPlanSnapshot(ExecutionPlan plan, std::string query, const ExecutionPlanSnapshot *base)
    : plan_(std::move(plan)), query_(std::move(query)) {
    order_ = validate_plan_reusing(plan_, base ? base->validation_ : nullptr, validation_, reuse_);
    validate_snapshot_capacity(plan_, query_);
    WireSizeCounter counter;
    write_plan(counter, plan_, query_);
    wire_size_ = counter.size();
    if (wire_size_.bytes > max_bytes) throw PlanCapacityExceeded("saved plan: byte capacity exceeded");
}
std::string ExecutionPlanSnapshot::wire() const {
    // Explicit export only. Runtime AQE admission uses the owned graph and sizes.
    std::ostringstream out;
    write_plan(out, plan_, query_);
    return out.str();
}
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan plan, const std::string &query) {
    return std::shared_ptr<const ExecutionPlanSnapshot>(new ExecutionPlanSnapshot(std::move(plan),query));
}
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan plan, const std::string &query,
    const std::shared_ptr<const ExecutionPlanSnapshot> &base) {
    if (base && base->query() != query) throw std::invalid_argument("snapshot base query mismatch");
    return std::shared_ptr<const ExecutionPlanSnapshot>(new ExecutionPlanSnapshot(std::move(plan),query,base.get()));
}
ExecutionPlan decode_plan(const std::string &text, const std::string &expected_query_id) {
    if(text.size()>max_bytes)throw PlanCapacityExceeded("saved plan: byte capacity exceeded");
    require(!text.empty() && text.find('\0') == std::string::npos, "invalid payload size or NUL");
    Reader r(text); r.field("CSPARK_EXECUTION_PLAN"); const auto version = r.number(17); require(version >= 13, "unsupported version");
    r.field("query"); require(!expected_query_id.empty() && r.quoted() == expected_query_id, "query identity mismatch");
    ExecutionPlan plan;
    r.field("partitions"); plan.partition_count = static_cast<uint32_t>(r.number(max_entries)); plan.partition_rule = r.enumeration(rules);
    r.field("result"); plan.result_stage = static_cast<uint32_t>(r.number()); require(r.quoted() == "SELECT * FROM input", "retired result SQL must be identity");
    r.field("strategy"); plan.strategy_reason = r.quoted();
    r.field("snapshots"); const auto snapshots = r.count();
    r.field("result_port"); plan.result_port = r.number();
    for (uint64_t i = 0; i < snapshots; ++i) {
        r.field("snapshot"); SourceSnapshot s; s.table_id = r.quoted();
        s.catalog_revision = static_cast<int64_t>(r.number(INT64_MAX));
        s.snapshot_id = static_cast<int64_t>(r.number(INT64_MAX)); s.metadata_uri = r.quoted(); plan.snapshots.push_back(s);
    }
    r.field("stages"); const auto stages = r.count();
    for (uint64_t i = 0; i < stages; ++i) {
        r.field("stage"); PlanStage s; s.id = static_cast<uint32_t>(r.number()); r.field("local_plan");
        require(r.quoted().empty() && r.quoted().empty(), "retired SQL/key fields must be empty");
        if (version >= 14) {
            r.field("physical_read");
            if (r.number(1)) {
                PhysicalCoalesceRead read;
                read.plan = r.number(UINT64_MAX); read.node = r.number(UINT64_MAX); read.revision = r.number(1);
                read.buckets = r.number(max_entries); const auto count = r.count();
                for (uint64_t j = 0; j < count; ++j) read.boundaries.push_back(r.number(max_entries));
                s.physical_read = std::move(read);
            }
        }
        if (version >= 16) {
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
        r.field("explicit_read_sets"); require(r.number(1) == 0, "retired read-set field");
        r.field("dataset_input"); r.field("none");
        r.field("table_output");
        if (r.number(1)) { r.field("table_port"); TableOutput table; table.port = r.number(); table.schema = r.schema(); s.table_output = std::move(table); }
        for (unsigned reserved = 0; reserved < 3; ++reserved)
            require(r.schema().empty(), "retired SQL-stage schema must be empty");
        r.field("native_plan"); const auto payload = r.quoted();
        if (!payload.empty()) s.native_fragment = decode_native_task_fragment(payload);
        if (version >= 15) {
            r.field("native_variants"); const auto count = r.number(128);
            for (uint64_t j = 0; j < count; ++j) {
                r.field("native_variant"); s.native_variants.push_back(decode_native_task_fragment(r.quoted()));
            }
        }
        r.field("local_plan"); const auto fragment = r.quoted();
        require(fragment.empty(), "retired LocalPlan Stage payload");
        require(s.native_fragment.has_value(), "native Stage fragment required");
        r.field("exchanges"); auto count = r.count();
        for (uint64_t j = 0; j < count; ++j) {
            r.field("exchange"); PlanExchange exchange; exchange.id = r.number(); exchange.port = r.number();
            exchange.kind = static_cast<ExchangeKind>(r.number(3)); exchange.buckets = r.number(max_entries); exchange.key_field = r.number();
            if (version >= 17) {
                const auto keys = r.count();
                for (uint64_t k = 0; k < keys; ++k) exchange.key_fields.push_back(r.number());
            }
            s.exchanges.push_back(exchange);
        }
        r.field("tasks"); const auto tasks = r.count();
        for (uint64_t j = 0; j < tasks; ++j) {
            r.field("task"); PlanTask t; t.id = static_cast<uint32_t>(r.number());
            require(r.number() == 0 && r.number() == 0, "retired task fields must be zero");
            const auto inputs = r.count();
            r.field("task_plan");const auto fragment=r.quoted();require(fragment.empty(), "retired task LocalPlan payload");
            if (version >= 15) {
                r.field("native_task_variant"); t.native_variant = r.number(128);
                const bool has_partition = r.number(1); const auto partition = r.number();
                if (has_partition) t.partition_id = partition;
                else require(!partition, "logical partition without domain flag");
            }
            for (uint64_t k = 0; k < inputs; ++k) {
                PlanInput input; const auto kind = r.token();
                if (kind == "empty") input.empty = true;
                else if (kind == "uri") input.uri = r.quoted();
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
                port.layout = static_cast<OutputLayout>(r.number(2)); port.buckets = r.number(max_entries);
                port.partition = r.number(); port.key_field = r.number();
                if (version >= 17) {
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
    validate_plan(plan);
    return plan;
}
void save_plan(const std::filesystem::path &path, const ExecutionPlan &plan, const std::string &query_id) {
    const auto text = encode_plan(plan, query_id);
    const auto temporary = std::filesystem::path(path.string() + ".tmp");
    // The coordinator exclusively owns this query directory; never reuse an old checkpoint.
    require(!std::filesystem::exists(path) && !std::filesystem::exists(temporary), "checkpoint already exists");
    { std::ofstream out(temporary, std::ios::binary); out << text; out.close(); require(bool(out), "cannot write checkpoint"); }
    publish_local_file(temporary, path);
    std::filesystem::remove(temporary);
}
} // namespace cspark
