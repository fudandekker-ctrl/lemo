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
const std::vector<std::pair<TaskOperation, std::string>> operations{{TaskOperation::LocalPlan, "local_plan"}};
const std::vector<std::pair<PartitionRule, std::string>> rules{
    {PartitionRule::DuckDBHash, "duckdb_hash_2_0_0"}, {PartitionRule::FileRoundRobin, "file_round_robin"}};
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
        const auto value = number(max_entries);
        entries += value; require(entries <= 100000, "too many total entries"); return value;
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
void schema(std::ostream &out, const Schema &columns) {
    out << "schema " << columns.size() << '\n';
    for (const auto &column : columns)
        out << "column " << column.id << ' ' << std::quoted(column.name) << ' ' << name(column.type.kind, types)
            << ' ' << column.type.precision << ' ' << column.type.scale << ' ' << column.nullable << '\n';
}
}

std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id) {
    return encode_plan(plan, query_id, nullptr);
}

std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id, ExecutionPlan *validated) {
    validate_plan(plan);
    require(!query_id.empty(), "empty query identity");
    std::ostringstream out;
    bool composite = false;
    for (const auto &stage : plan.stages) {
        for (const auto &exchange : stage.exchanges) composite |= !exchange.key_fields.empty();
        for (const auto &task : stage.tasks) for (const auto &port : task.output_ports) composite |= !port.key_fields.empty();
    }
    bool ranged = false;
    for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
        ranged |= input.range.has_value();
    bool skew = false;
    for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) for (const auto &port : task.input_ports)
        skew |= port.kind == PartitionReadKind::SkewProbe || port.kind == PartitionReadKind::SkewBuild;
    bool paired = false;
    for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) for (const auto &port : task.input_ports)
        paired |= port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight;
    bool skew_consumers = false;
    for (const auto &stage : plan.stages) {
        bool pair_stage = false;
        for (const auto &task : stage.tasks) for (const auto &port : task.input_ports)
            pair_stage |= port.kind == PartitionReadKind::SkewPairLeft || port.kind == PartitionReadKind::SkewPairRight;
        skew_consumers |= pair_stage && (stage.id != plan.result_stage || !stage.exchanges.empty());
    }
    bool grouped=false;
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)
        grouped|=port.read_group.has_value();
    const bool table_intent = std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &s){ return s.table_output.has_value(); });
    bool range_shuffle=false;for(const auto &s:plan.stages)for(const auto &e:s.exchanges)range_shuffle|=e.kind==ExchangeKind::Range;
    const bool native = composite || std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &s) { return s.native_fragment.has_value(); });
    const bool table_headers=table_intent || range_shuffle || native;
    bool task_fragments=table_headers;
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)task_fragments|=task.local_plan.has_value();
    bool native_variants = false;
    for (const auto &stage : plan.stages) {
        native_variants |= !stage.native_variants.empty();
        for (const auto &task : stage.tasks) native_variants |= task.native_variant || task.partition_id.has_value();
    }
    const bool shuffle_reads = composite || std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return !stage.shuffle_reads.empty();});
    native_variants |= shuffle_reads;
    const bool physical_read = native_variants || std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &s) { return s.physical_read.has_value(); });
    out << "CSPARK_EXECUTION_PLAN " << (composite?17:shuffle_reads?16:native_variants?15:(physical_read?14:(native?13:(range_shuffle?12:(table_intent ? 11 : (task_fragments ? 10 : (grouped ? 9 : (skew_consumers ? 8 : (paired ? 7 : (skew ? 6 : (ranged ? 5 : 3))))))))))) << "\nquery " << std::quoted(query_id)
        << "\npartitions " << plan.partition_count << ' ' << name(plan.partition_rule, rules)
        << "\nresult " << plan.result_stage << ' ' << std::quoted(plan.result_sql)
        << "\nstrategy " << std::quoted(plan.strategy_reason) << "\nsnapshots " << plan.snapshots.size() << '\n';
    out << "result_port " << plan.result_port << '\n';
    for (const auto &s : plan.snapshots)
        out << "snapshot " << std::quoted(s.table_id) << ' ' << s.catalog_revision << ' '
            << s.snapshot_id << ' ' << std::quoted(s.metadata_uri) << '\n';
    out << "stages " << plan.stages.size() << '\n';
    for (const auto &s : plan.stages) {
        out << "stage " << s.id << ' ' << name(s.operation, operations) << ' ' << std::quoted(std::string{})
            << ' ' << std::quoted(std::string{}) << '\n';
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
        if (table_headers) {
            out << "table_output " << bool(s.table_output) << '\n';
            if (s.table_output) { out << "table_port " << s.table_output->port << '\n'; schema(out,s.table_output->schema); }
        }
        // Reserved empty fields preserve current typed-plan wire positions.
        schema(out, {}); schema(out, {}); schema(out, {});
        {
            if (native) out << "native_plan " << std::quoted(s.native_fragment ? encode_native_task_fragment(*s.native_fragment) : std::string{}) << '\n';
            if (native_variants) {
                out << "native_variants " << s.native_variants.size() << '\n';
                for (const auto &variant : s.native_variants)
                    out << "native_variant " << std::quoted(encode_native_task_fragment(variant)) << '\n';
            }
            out << "local_plan " << std::quoted(s.local_plan ? encode_local_plan(*s.local_plan) : std::string{}) << "\nexchanges " << s.exchanges.size() << '\n';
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
            if(task_fragments)out << "task_plan " << std::quoted(t.local_plan ? encode_local_plan(*t.local_plan) : std::string{}) << '\n';
            if (native_variants) out << "native_task_variant " << t.native_variant << ' ' << bool(t.partition_id)
                << ' ' << t.partition_id.value_or(0) << '\n';
            for (const auto &i : t.inputs) {
                if (i.producer) {
                    out << "producer " << i.producer->stage_id << ' ' << i.producer->task_id << ' ' << i.producer->partition;
                    out << ' ' << i.producer->port;
                }
                else if (i.empty) out << "empty";
                else if (!i.uri.empty()) out << "uri " << std::quoted(i.uri);
                else out << "file " << std::quoted(i.file.string());
                if (ranged || skew || paired || grouped || task_fragments) {
                    out << " range " << i.range.has_value();
                    if (i.range) out << ' ' << i.range->begin << ' ' << i.range->end;
                }
                out << '\n';
            }
            {
                out << "input_ports " << t.input_ports.size() << '\n';
                for (const auto &port : t.input_ports) {
                    out << "input_port " << port.port << ' ' << unsigned(port.kind) << ' ' << port.exchange << ' ' << port.inputs.size();
                    for (auto index : port.inputs) out << ' ' << index;
                    if(grouped || task_fragments)out << ' ' << bool(port.read_group) << ' ' << port.read_group.value_or(0);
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
    auto text = out.str();
    // Apply exactly the same size, field and graph constraints to both directions.
    if (validated) *validated = decode_plan(text, query_id);
    else decode_plan(text, query_id);
    return text;
}
ExecutionPlan decode_plan(const std::string &text, const std::string &expected_query_id) {
    require(!text.empty() && text.size() <= max_bytes && text.find('\0') == std::string::npos, "invalid payload size or NUL");
    Reader r(text); r.field("CSPARK_EXECUTION_PLAN"); const auto version = r.number(17); require(version >= 3 && version != 4, "unsupported version");
    r.field("query"); require(!expected_query_id.empty() && r.quoted() == expected_query_id, "query identity mismatch");
    ExecutionPlan plan;
    r.field("partitions"); plan.partition_count = static_cast<uint32_t>(r.number(max_entries)); plan.partition_rule = r.enumeration(rules);
    r.field("result"); plan.result_stage = static_cast<uint32_t>(r.number()); plan.result_sql = r.quoted();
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
        r.field("stage"); PlanStage s; s.id = static_cast<uint32_t>(r.number()); s.operation = r.enumeration(operations);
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
        if (version >= 11) {
            r.field("table_output");
            if (r.number(1)) { r.field("table_port"); TableOutput table; table.port = r.number(); table.schema = r.schema(); s.table_output = std::move(table); }
        }
        for (unsigned reserved = 0; reserved < 3; ++reserved)
            require(r.schema().empty(), "retired SQL-stage schema must be empty");
        if (version >= 13) { r.field("native_plan"); const auto payload = r.quoted();
            if (!payload.empty()) s.native_fragment = decode_native_task_fragment(payload); }
        if (version >= 15) {
            r.field("native_variants"); const auto count = r.number(128);
            for (uint64_t j = 0; j < count; ++j) {
                r.field("native_variant"); s.native_variants.push_back(decode_native_task_fragment(r.quoted()));
            }
        }
        r.field("local_plan"); const auto fragment = r.quoted();
        if (s.native_fragment) require(fragment.empty(), "mixed native/local Stage");
        else s.local_plan = decode_local_plan(fragment);
        r.field("exchanges"); auto count = r.count();
        for (uint64_t j = 0; j < count; ++j) {
            r.field("exchange"); PlanExchange exchange; exchange.id = r.number(); exchange.port = r.number();
            exchange.kind = static_cast<ExchangeKind>(r.number(version>=12?3:2)); exchange.buckets = r.number(max_entries); exchange.key_field = r.number();
            if (version >= 17) { const auto count = r.number(max_entries); for (uint64_t k = 0; k < count; ++k) exchange.key_fields.push_back(r.number()); }
            s.exchanges.push_back(exchange);
        }
        r.field("tasks"); const auto tasks = r.count();
        for (uint64_t j = 0; j < tasks; ++j) {
            r.field("task"); PlanTask t; t.id = static_cast<uint32_t>(r.number());
            require(r.number() == 0 && r.number() == 0, "retired task fields must be zero");
            const auto inputs = r.count();
            if(version>=10){r.field("task_plan");const auto fragment=r.quoted();if(!fragment.empty())t.local_plan=decode_local_plan(fragment);}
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
                else if (kind == "file") input.file = r.quoted();
                else if (kind == "producer") {
                    const auto stage = static_cast<uint32_t>(r.number());
                    const auto task = static_cast<uint32_t>(r.number());
                    input.producer = ProducerPartition{stage, task, static_cast<uint32_t>(r.number())};
                    input.producer->port = r.number();
                } else throw std::runtime_error("saved plan: unknown source");
                if (version >= 5) {
                    r.field("range");
                    if (r.number(1)) {
                        const auto begin = r.number(INT64_MAX), end = r.number(INT64_MAX);
                        input.range = ParquetReadRange{begin, end};
                    }
                }
                t.inputs.push_back(input);
            }
            r.field("input_ports"); auto count = r.count();
            for (uint64_t k = 0; k < count; ++k) {
                r.field("input_port"); PlanInputPort port; port.port = r.number();
                port.kind = static_cast<PartitionReadKind>(r.number(version >= 7 ? 8 : (version >= 6 ? 6 : 4))); port.exchange = r.number();
                auto size = r.count();
                for (uint64_t m = 0; m < size; ++m) port.inputs.push_back(r.number());
                if(version>=9){const bool grouped=r.number(1);const auto group=r.number();if(grouped)port.read_group=group;else require(!group,"group on ungrouped read");}
                t.input_ports.push_back(std::move(port));
            }
            r.field("output_ports"); count = r.count();
            for (uint64_t k = 0; k < count; ++k) {
                r.field("output_port"); TaskOutputPort port; port.port = r.number();
                port.layout = static_cast<OutputLayout>(r.number(version>=12?2:1)); port.buckets = r.number(max_entries);
                port.partition = r.number(); port.key_field = r.number();
                if (version >= 17) { const auto count = r.number(max_entries); for (uint64_t k = 0; k < count; ++k) port.key_fields.push_back(r.number()); }
                t.output_ports.push_back(port);
            }
            s.tasks.push_back(std::move(t));
        }
        plan.stages.push_back(std::move(s));
    }
    r.in >> std::ws; require(r.in.eof(), "trailing data");
    if (version < 8) for (const auto &stage : plan.stages)
        for (const auto &task : stage.tasks) for (const auto &port : task.input_ports)
            require((port.kind != PartitionReadKind::SkewPairLeft && port.kind != PartitionReadKind::SkewPairRight) ||
                    (stage.id == plan.result_stage && stage.exchanges.empty()), "nonterminal skew requires plan v8");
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
ExecutionPlan load_plan(const std::filesystem::path &path, const std::string &expected_query_id) {
    require(std::filesystem::file_size(path) <= max_bytes, "checkpoint too large");
    const auto before = fingerprint_local_file(path);
    require(before.bytes <= max_bytes, "checkpoint too large");
    std::ifstream in(path, std::ios::binary);
    std::string text(static_cast<size_t>(before.bytes), '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(in) && in.peek() == std::char_traits<char>::eof(), "checkpoint size changed");
    const auto after = fingerprint_local_file(path);
    require(before.bytes == after.bytes && before.sha256 == after.sha256, "checkpoint changed while reading");
    return decode_plan(text, expected_query_id);
}
} // namespace cspark
