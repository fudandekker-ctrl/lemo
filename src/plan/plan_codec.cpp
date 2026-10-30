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
const std::vector<std::pair<TaskOperation, std::string>> operations{
    {TaskOperation::PartialSum, "partial_sum"}, {TaskOperation::FinalSum, "final_sum"},
    {TaskOperation::PartitionRows, "partition_rows"}, {TaskOperation::InnerJoin, "inner_join"},
    {TaskOperation::ScanProject, "scan_project"}, {TaskOperation::HashProject, "hash_project"},
    {TaskOperation::JoinProject, "join_project"}, {TaskOperation::WriteTable, "write_table"},
    {TaskOperation::BroadcastRows, "broadcast_rows"}, {TaskOperation::LocalPlan, "local_plan"}};
const std::vector<std::pair<PartitionRule, std::string>> rules{
    {PartitionRule::UserIdModuloNullZero, "user_id_modulo_null_zero"},
    {PartitionRule::DuckDBHash, "duckdb_hash_2_0_0"}, {PartitionRule::FileRoundRobin, "file_round_robin"}};
const std::vector<std::pair<DatasetInputKind, std::string>> dataset_inputs{
    {DatasetInputKind::None, "none"}, {DatasetInputKind::Source, "source"},
    {DatasetInputKind::Narrow, "narrow"}, {DatasetInputKind::HashExchange, "hash_exchange"},
    {DatasetInputKind::Gather, "gather"}};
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
    const bool typed = std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &stage) { return stage.operation == TaskOperation::LocalPlan; });
    const bool table_sink = typed && std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &s){return s.operation==TaskOperation::WriteTable;});
    const bool extended = typed || std::any_of(plan.stages.begin(), plan.stages.end(),
        [](const auto &stage) { return stage.legacy.explicit_read_sets || stage.legacy.dataset_input != DatasetInputKind::None; });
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
    const bool native = std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &s) { return s.native_fragment.has_value(); });
    const bool table_headers=table_intent || range_shuffle || native;
    bool task_fragments=table_headers;
    for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)task_fragments|=task.local_plan.has_value();
    out << "CSPARK_EXECUTION_PLAN " << (native?13:(range_shuffle?12:(table_intent ? 11 : (task_fragments ? 10 : (grouped ? 9 : (skew_consumers ? 8 : (paired ? 7 : (skew ? 6 : (ranged ? 5 : (typed ? (table_sink ? 4 : 3) : (extended ? 2 : 1))))))))))) << "\nquery " << std::quoted(query_id)
        << "\npartitions " << plan.partition_count << ' ' << name(plan.partition_rule, rules)
        << "\nresult " << plan.result_stage << ' ' << std::quoted(plan.result_sql)
        << "\nstrategy " << std::quoted(plan.strategy_reason) << "\nsnapshots " << plan.snapshots.size() << '\n';
    if (typed) out << "result_port " << plan.result_port << '\n';
    for (const auto &s : plan.snapshots)
        out << "snapshot " << std::quoted(s.table_id) << ' ' << s.catalog_revision << ' '
            << s.snapshot_id << ' ' << std::quoted(s.metadata_uri) << '\n';
    out << "stages " << plan.stages.size() << '\n';
    for (const auto &s : plan.stages) {
        out << "stage " << s.id << ' ' << name(s.operation, operations) << ' ' << std::quoted(s.legacy.local_sql)
            << ' ' << std::quoted(s.legacy.partition_key) << '\n';
        if (extended) out << "explicit_read_sets " << s.legacy.explicit_read_sets << " dataset_input " << name(s.legacy.dataset_input, dataset_inputs) << '\n';
        if (table_headers) {
            out << "table_output " << bool(s.table_output) << '\n';
            if (s.table_output) { out << "table_port " << s.table_output->port << '\n'; schema(out,s.table_output->schema); }
        }
        schema(out, s.legacy.input_schema); schema(out, s.legacy.output_schema); schema(out, s.legacy.right_input_schema);
        if (typed) {
            if (native) out << "native_plan " << std::quoted(s.native_fragment ? encode_native_task_fragment(*s.native_fragment) : std::string{}) << '\n';
            out << "local_plan " << std::quoted(s.local_plan ? encode_local_plan(*s.local_plan) : std::string{}) << "\nexchanges " << s.exchanges.size() << '\n';
            for (const auto &exchange : s.exchanges) out << "exchange " << exchange.id << ' ' << exchange.port << ' '
                << unsigned(exchange.kind) << ' ' << exchange.buckets << ' ' << exchange.key_field << '\n';
        }
        out << "tasks " << s.tasks.size() << '\n';
        for (const auto &t : s.tasks) {
            out << "task " << t.id << ' ' << t.legacy.output_partition << ' ' << t.legacy.left_input_count << ' ' << t.inputs.size() << '\n';
            if(task_fragments)out << "task_plan " << std::quoted(t.local_plan ? encode_local_plan(*t.local_plan) : std::string{}) << '\n';
            for (const auto &i : t.inputs) {
                if (i.producer) {
                    out << "producer " << i.producer->stage_id << ' ' << i.producer->task_id << ' ' << i.producer->partition;
                    if (typed) out << ' ' << i.producer->port;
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
            if (typed) {
                out << "input_ports " << t.input_ports.size() << '\n';
                for (const auto &port : t.input_ports) {
                    out << "input_port " << port.port << ' ' << unsigned(port.kind) << ' ' << port.exchange << ' ' << port.inputs.size();
                    for (auto index : port.inputs) out << ' ' << index;
                    if(grouped || task_fragments)out << ' ' << bool(port.read_group) << ' ' << port.read_group.value_or(0);
                    out << '\n';
                }
                out << "output_ports " << t.output_ports.size() << '\n';
                for (const auto &port : t.output_ports) out << "output_port " << port.port << ' ' << unsigned(port.layout)
                    << ' ' << port.buckets << ' ' << port.partition << ' ' << port.key_field << '\n';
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
    Reader r(text); r.field("CSPARK_EXECUTION_PLAN"); const auto version = r.number(13); require(version >= 1, "unsupported version");
    r.field("query"); require(!expected_query_id.empty() && r.quoted() == expected_query_id, "query identity mismatch");
    ExecutionPlan plan;
    r.field("partitions"); plan.partition_count = static_cast<uint32_t>(r.number(max_entries)); plan.partition_rule = r.enumeration(rules);
    r.field("result"); plan.result_stage = static_cast<uint32_t>(r.number()); plan.result_sql = r.quoted();
    r.field("strategy"); plan.strategy_reason = r.quoted();
    r.field("snapshots"); const auto snapshots = r.count();
    if (version >= 3) { r.field("result_port"); plan.result_port = r.number(); }
    for (uint64_t i = 0; i < snapshots; ++i) {
        r.field("snapshot"); SourceSnapshot s; s.table_id = r.quoted();
        s.catalog_revision = static_cast<int64_t>(r.number(INT64_MAX));
        s.snapshot_id = static_cast<int64_t>(r.number(INT64_MAX)); s.metadata_uri = r.quoted(); plan.snapshots.push_back(s);
    }
    r.field("stages"); const auto stages = r.count();
    for (uint64_t i = 0; i < stages; ++i) {
        r.field("stage"); PlanStage s; s.id = static_cast<uint32_t>(r.number()); s.operation = r.enumeration(operations);
        s.legacy.local_sql = r.quoted(); s.legacy.partition_key = r.quoted();
        if (version >= 2) { r.field("explicit_read_sets"); s.legacy.explicit_read_sets = r.number(1); r.field("dataset_input"); s.legacy.dataset_input = r.enumeration(dataset_inputs); }
        if (version >= 11) {
            r.field("table_output");
            if (r.number(1)) { r.field("table_port"); TableOutput table; table.port = r.number(); table.schema = r.schema(); s.table_output = std::move(table); }
        }
        s.legacy.input_schema = r.schema(); s.legacy.output_schema = r.schema(); s.legacy.right_input_schema = r.schema();
        if (version >= 3) {
            if (version >= 13) { r.field("native_plan"); const auto payload = r.quoted();
                if (!payload.empty()) s.native_fragment = decode_native_task_fragment(payload); }
            r.field("local_plan"); const auto fragment = r.quoted();
            if (s.native_fragment) require(fragment.empty(), "mixed native/local Stage");
            else if(version>=4 && s.operation==TaskOperation::WriteTable)require(fragment.empty(),"table sink cannot carry a local fragment");
            else s.local_plan = decode_local_plan(fragment);
            r.field("exchanges"); auto count = r.count();
            for (uint64_t j = 0; j < count; ++j) {
                r.field("exchange"); PlanExchange exchange; exchange.id = r.number(); exchange.port = r.number();
                exchange.kind = static_cast<ExchangeKind>(r.number(version>=12?3:2)); exchange.buckets = r.number(max_entries); exchange.key_field = r.number();
                s.exchanges.push_back(exchange);
            }
        }
        r.field("tasks"); const auto tasks = r.count();
        for (uint64_t j = 0; j < tasks; ++j) {
            r.field("task"); PlanTask t; t.id = static_cast<uint32_t>(r.number());
            t.legacy.output_partition = static_cast<uint32_t>(r.number()); t.legacy.left_input_count = static_cast<uint32_t>(r.number());
            const auto inputs = r.count();
            if(version>=10){r.field("task_plan");const auto fragment=r.quoted();if(!fragment.empty())t.local_plan=decode_local_plan(fragment);}
            for (uint64_t k = 0; k < inputs; ++k) {
                PlanInput input; const auto kind = r.token();
                if (kind == "empty") input.empty = true;
                else if (kind == "uri") input.uri = r.quoted();
                else if (kind == "file") input.file = r.quoted();
                else if (kind == "producer") {
                    const auto stage = static_cast<uint32_t>(r.number());
                    const auto task = static_cast<uint32_t>(r.number());
                    input.producer = ProducerPartition{stage, task, static_cast<uint32_t>(r.number())};
                    if (version >= 3) input.producer->port = r.number();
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
            if (version >= 3) {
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
                    port.partition = r.number(); port.key_field = r.number(); t.output_ports.push_back(port);
                }
            }
            s.tasks.push_back(std::move(t));
        }
        plan.stages.push_back(std::move(s));
    }
    r.in >> std::ws; require(r.in.eof(), "trailing data");
    if(version==4){
        const auto sink=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
        require(sink!=plan.stages.end() && sink->operation==TaskOperation::WriteTable &&
            std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &s){return s.operation==TaskOperation::LocalPlan;}),
            "v4 requires a typed graph with a terminal table sink");
    }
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
