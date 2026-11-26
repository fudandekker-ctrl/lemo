#include "../../distributed/protocol/src/result_wire.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/common/log_record.hpp"
#include "../../foundation/common/src/durable_metadata.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/master/planning.hpp"
#include "cluster.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/cli/sql_execution.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/catalyst/plans/logical/hints.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/table/table.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/transaction/internal.hpp"
#include "lemo/cli/metadata_execution.hpp"
#include "lemo/common/floating_point.hpp"
#include <duckdb/common/types/date.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/common/types/time.hpp>
#include <duckdb/common/types/uuid.hpp>
#include <duckdb/common/types/value.hpp>
#include <set>
#include <any>
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/storage.hpp"
#include <algorithm>
#include <condition_variable>
#include <random>
#include <charconv>
#include <cstdlib>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <sstream>
#include <thread>
#include <tuple>
#include <unistd.h>

namespace {
// Normalize names at the boundary; policy/defaults remain in the existing parser.
class ParameterSpellings {
public:
    explicit ParameterSpellings(std::string role) : role_(std::move(role)) {}
    std::string parse(const std::string &name) {
        for (const auto &entry : lemo::cli_parameter_names) {
            if (role_ != entry.role || (name != entry.name && name != entry.old_name)) continue;
            const std::string old(entry.old_name);
            const bool repeated = old == "--frontend-role" || old == "--shared-table" ||
                old == "--object-table" || old == "--catalog-table" || old == "--internal-table" ||
                old == "--managed-namespace" || old == "--native-optimizer-rule" || old == "--aqe-rule";
            if (!repeated && !seen_.insert(old).second)
                throw std::invalid_argument("duplicate parameter (including deprecated alias): " + std::string(entry.name));
            return old;
        }
        return name;
    }
private:
    std::string role_;
    std::set<std::string> seen_;
};

namespace fs=std::filesystem;
enum class PlanningEngine { DuckDB, Spark };
volatile std::sig_atomic_t stopped=0;
void stop(int) { stopped=1; }
void wait_for_stop() {
    std::signal(SIGINT,stop); std::signal(SIGTERM,stop);
    while (!stopped) std::this_thread::sleep_for(std::chrono::milliseconds(100));
}
void require(bool ok,const std::string &message) { if (!ok) throw std::invalid_argument(message); }
std::optional<int64_t> bigint_literal(lemo::Expression value) {
    using lemo::ExpressionKind;
    using lemo::TypeKind;
    if (value->kind == ExpressionKind::Cast && value->type.kind == TypeKind::BigInt &&
        value->children.size() == 1) value = value->children.front();
    if (value->kind != ExpressionKind::Integer ||
        (value->type.kind != TypeKind::BigInt && value->type.kind != TypeKind::Integer &&
         value->type.kind != TypeKind::SmallInt)) return {};
    return value->integer;
}

std::optional<std::pair<lemo::Expression, int64_t>> bigint_equality(const lemo::Expression &filter) {
    using lemo::ExpressionKind;
    if (!filter || filter->kind != ExpressionKind::Compare || filter->name != "=" ||
        filter->children.size() != 2) return {};
    auto column = filter->children[0];
    auto value = filter->children[1];
    if (value->kind == ExpressionKind::Column) std::swap(column, value);
    if (column->kind != ExpressionKind::Column || column->type.kind != lemo::TypeKind::BigInt) return {};
    if (const auto key = bigint_literal(value)) return std::make_pair(column, *key);
    return {};
}

std::optional<__int128> decimal_unscaled(std::string_view literal, lemo::DataType type) {
    if (literal.empty() || !type.precision || type.precision > 38 || type.scale > type.precision) return {};
    __int128 limit = 1;
    for (uint32_t i = 0; i < type.precision; ++i) limit *= 10;
    const bool negative = literal.front() == '-';
    if (negative) literal.remove_prefix(1);
    bool any_digit = false, fractional = false;
    uint32_t scale = 0;
    __int128 value = 0;
    for (const char ch : literal) {
        if (ch == '.' && !fractional && any_digit) {
            fractional = true;
            continue;
        }
        if (ch < '0' || ch > '9') return {};
        any_digit = true;
        if (fractional && scale == type.scale) {
            if (ch != '0') return {};
            continue;
        }
        if (fractional) ++scale;
        const int digit = ch - '0';
        if (value > (limit - 1 - digit) / 10) return {};
        value = value * 10 + digit;
    }
    if (!any_digit) return {};
    for (; scale < type.scale; ++scale) {
        if (value > (limit - 1) / 10) return {};
        value *= 10;
    }
    return negative ? -value : value;
}

std::optional<__int128> partition_literal(const lemo::Expression &value, lemo::DataType type) {
    using lemo::ExpressionKind;
    using lemo::TypeKind;
    if (type.kind == TypeKind::BigInt) return bigint_literal(value);
    if (type.kind == TypeKind::Integer) {
        const auto key = bigint_literal(value->kind == ExpressionKind::Cast &&
            value->type.kind == TypeKind::Integer && value->children.size() == 1
            ? value->children.front() : value);
        if (key && *key >= INT32_MIN && *key <= INT32_MAX) return key;
        return {};
    }
    if (type.kind == TypeKind::Boolean && value->kind == ExpressionKind::BooleanLiteral)
        return value->integer != 0;
    if (type.kind == TypeKind::Decimal) {
        auto literal = value;
        std::vector<lemo::DataType> casts;
        while (literal->kind == ExpressionKind::Cast && literal->type.kind == TypeKind::Decimal &&
               literal->children.size() == 1) {
            casts.push_back(literal->type);
            literal = literal->children.front();
        }
        if (literal->kind != ExpressionKind::Integer && literal->kind != ExpressionKind::DecimalLiteral &&
            !(literal->kind == ExpressionKind::TextLiteral && !casts.empty())) return {};
        const auto lexeme = literal->kind == ExpressionKind::Integer ? std::to_string(literal->integer) : literal->name;
        if (std::any_of(casts.begin(), casts.end(), [&](const auto &cast) { return !decimal_unscaled(lexeme, cast); }))
            return {};
        return decimal_unscaled(lexeme, type);
    }
    if (type.kind == TypeKind::Uuid && value->kind == ExpressionKind::Cast &&
        value->type.kind == TypeKind::Uuid && value->children.size() == 1 &&
        value->children.front()->kind == ExpressionKind::TextLiteral) {
        duckdb::hugeint_t uuid;
        if (!duckdb::UUID::FromString(value->children.front()->name, uuid, true)) return {};
        // UUID manifest summaries follow Java UUID.compareTo, signed high then signed low.
        const int64_t high = uuid.upper ^ INT64_MIN;
        return static_cast<__int128>(high) * (__int128{1} << 64) + (uuid.lower ^ (uint64_t{1} << 63));
    }
    if (type.kind == TypeKind::Time && value->kind == ExpressionKind::Cast &&
        value->type.kind == TypeKind::Time && value->children.size() == 1 &&
        value->children.front()->kind == ExpressionKind::TextLiteral) {
        const auto &text = value->children.front()->name;
        duckdb::idx_t position = 0;
        duckdb::dtime_t time;
        if (!duckdb::Time::TryConvertTime(text.data(), text.size(), position, time, true) ||
            position != text.size() || time.value < 0 || time.value >= 86400000000LL) return {};
        return time.value;
    }
    if ((type.kind == TypeKind::Float || type.kind == TypeKind::Double) &&
        value->kind == ExpressionKind::DoubleLiteral && value->type.kind == type.kind) {
        const bool single = type.kind == TypeKind::Float;
        const auto key = duckdb::Value(value->name).DefaultTryCastAs(
            single ? duckdb::LogicalType::FLOAT : duckdb::LogicalType::DOUBLE);
        if (!key) return {};
        if (single) return lemo::float_equality_key(key->GetValueUnsafe<float>());
        return lemo::float_equality_key(key->GetValueUnsafe<double>());
    }
    if ((type.kind == TypeKind::Timestamp || type.kind == TypeKind::TimestampTz) &&
        value->kind == ExpressionKind::Cast && value->type.kind == type.kind &&
        value->children.size() == 1 && value->children.front()->kind == ExpressionKind::TextLiteral) {
        const auto &text = value->children.front()->name;
        const bool zoned = type.kind == TypeKind::TimestampTz;
        if (zoned && (text.size() < 3 || text.compare(text.size() - 3, 3, "+00") != 0)) return {};
        duckdb::timestamp_t time;
        if (duckdb::Timestamp::TryConvertTimestamp(text.data(), text.size(), time, zoned) !=
                duckdb::TimestampCastResult::SUCCESS || !time.IsFinite())
            return {};
        return time.value;
    }
    if (type.kind != TypeKind::Date || value->kind != ExpressionKind::Cast ||
        value->type.kind != TypeKind::Date || value->children.size() != 1 ||
        value->children.front()->kind != ExpressionKind::TextLiteral) return {};
    const auto &text = value->children.front()->name;
    duckdb::idx_t position = 0;
    duckdb::date_t date;
    bool special = false;
    if (duckdb::Date::TryConvertDate(text.data(), text.size(), position, date, special, true) !=
            duckdb::DateCastResult::SUCCESS || special || position != text.size()) return {};
    return date.days;
}

using PartitionDomain = lemo::IcebergPartitionDomain;
using ScanDomains = std::map<std::string, lemo::IcebergPartitionDomains>;

PartitionDomain intersect_domains(const PartitionDomain &left, const PartitionDomain &right) {
    PartitionDomain result{{}, left.includes_null && right.includes_null, {}};
    if (left.text_values && right.text_values) {
        auto &values = result.text_values.emplace();
        std::set_intersection(left.text_values->begin(), left.text_values->end(),
            right.text_values->begin(), right.text_values->end(), std::inserter(values, values.end()));
        return result;
    }
    auto a = left.intervals.begin(), b = right.intervals.begin();
    while (a != left.intervals.end() && b != right.intervals.end()) {
        const auto lower = std::max(a->first, b->first);
        const auto upper = std::min(a->second, b->second);
        if (lower <= upper) result.intervals.emplace_back(lower, upper);
        if (a->second < b->second) ++a;
        else ++b;
    }
    return result;
}

PartitionDomain union_domains(const PartitionDomain &left, const PartitionDomain &right) {
    PartitionDomain result{{}, left.includes_null || right.includes_null, {}};
    if (left.text_values && right.text_values) {
        result.text_values = left.text_values;
        result.text_values->insert(right.text_values->begin(), right.text_values->end());
        return result;
    }
    auto a = left.intervals.begin(), b = right.intervals.begin();
    while (a != left.intervals.end() || b != right.intervals.end()) {
        const auto &interval = b == right.intervals.end() ||
            (a != left.intervals.end() && *a < *b) ? *a++ : *b++;
        if (result.intervals.empty() || result.intervals.back().second < interval.first)
            result.intervals.push_back(interval);
        else
            result.intervals.back().second = std::max(result.intervals.back().second, interval.second);
    }
    return result;
}

void intersect_scan_domains(ScanDomains &result, ScanDomains next) {
    for (auto &[source, fields] : next) {
        auto &target = result[source];
        for (auto &[field, domain] : fields) {
            auto [it, inserted] = target.try_emplace(field, domain);
            if (!inserted) it->second = intersect_domains(it->second, domain);
        }
    }
}

ScanDomains union_scan_domains(const ScanDomains &left, const ScanDomains &right) {
    ScanDomains result;
    for (const auto &[source, fields] : left) {
        const auto target = right.find(source);
        if (target == right.end()) continue;
        for (const auto &[field, domain] : fields) {
            const auto other = target->second.find(field);
            if (other != target->second.end()) result[source].emplace(field, union_domains(domain, other->second));
        }
    }
    return result;
}

bool add_byte_literal(PartitionDomain &domain, lemo::Expression literal, lemo::TypeKind type) {
    using lemo::ExpressionKind;
    using lemo::TypeKind;
    const auto typed_cast = literal->kind == ExpressionKind::Cast && literal->type.kind == type &&
        literal->children.size() == 1;
    if (typed_cast) literal = literal->children.front();
    if (literal->kind != ExpressionKind::TextLiteral || literal->type.kind != TypeKind::Varchar) return false;
    if (type == TypeKind::Blob) {
        if (!typed_cast) return false;
        const auto bytes = duckdb::Value(literal->name).DefaultTryCastAs(duckdb::LogicalType::BLOB);
        if (!bytes) return false;
        domain.text_values->insert(bytes->GetValueUnsafe<std::string>());
    } else {
        domain.text_values->insert(literal->name);
    }
    return true;
}

lemo::Expression partition_column(lemo::Expression value) {
    using lemo::ExpressionKind;
    using lemo::TypeKind;
    while (value->kind == ExpressionKind::Cast && value->type.kind == TypeKind::Decimal &&
           value->children.size() == 1) {
        const auto &child = value->children.front();
        if (child->type.kind != TypeKind::Decimal || value->type.scale < child->type.scale ||
            value->type.precision - value->type.scale < child->type.precision - child->type.scale) break;
        value = child;
    }
    return value;
}

std::optional<std::pair<lemo::Expression, PartitionDomain>> partition_domain(const lemo::Expression &filter) {
    using lemo::ExpressionKind;
    using lemo::TypeKind;
    constexpr __int128 wide_max = ((__int128{1} << 126) - 1) * 2 + 1;
    PartitionDomain result;
    if (filter->kind == ExpressionKind::Compare && filter->children.size() == 2) {
        auto column = filter->children[0], value = filter->children[1];
        auto operation = filter->name;
        if (partition_column(value)->kind == ExpressionKind::Column) {
            std::swap(column, value);
            if (operation == "<") operation = ">";
            else if (operation == "<=") operation = ">=";
            else if (operation == ">") operation = "<";
            else if (operation == ">=") operation = "<=";
        }
        column = partition_column(column);
        if (column->kind != ExpressionKind::Column) return {};
        if (column->type.kind == TypeKind::Varchar || column->type.kind == TypeKind::Blob) {
            result.text_values.emplace();
            if (operation != "=" || !add_byte_literal(result, value, column->type.kind)) return {};
            return std::make_pair(column, std::move(result));
        }
        if ((column->type.kind == TypeKind::Float || column->type.kind == TypeKind::Double ||
             column->type.kind == TypeKind::Uuid) && operation != "=")
            return {};
        const auto key = partition_literal(value, column->type);
        if (!key) return {};
        const auto max = (column->type.kind == TypeKind::Decimal || column->type.kind == TypeKind::Uuid) ? wide_max : INT64_MAX;
        const auto min = (column->type.kind == TypeKind::Decimal || column->type.kind == TypeKind::Uuid) ? -wide_max - 1 : INT64_MIN;
        if (operation == "=") result.intervals.emplace_back(*key, *key);
        else if (operation == "<=") result.intervals.emplace_back(min, *key);
        else if (operation == ">=") result.intervals.emplace_back(*key, max);
        else if (operation == "<") {
            if (*key != min) result.intervals.emplace_back(min, *key - 1);
        } else if (operation == ">") {
            if (*key != max) result.intervals.emplace_back(*key + 1, max);
        } else return {};
        return std::make_pair(column, std::move(result));
    }
    if (filter->children.empty()) return {};
    const auto column = partition_column(filter->children.front());
    if (column->kind != ExpressionKind::Column) return {};
    const bool text = column->type.kind == TypeKind::Varchar || column->type.kind == TypeKind::Blob;
    if (text) result.text_values.emplace();
    else if (column->type.kind != TypeKind::BigInt && column->type.kind != TypeKind::Integer &&
             column->type.kind != TypeKind::Date && column->type.kind != TypeKind::Boolean &&
             column->type.kind != TypeKind::Decimal && column->type.kind != TypeKind::Timestamp &&
             column->type.kind != TypeKind::TimestampTz && column->type.kind != TypeKind::Float &&
             column->type.kind != TypeKind::Double && column->type.kind != TypeKind::Time &&
             column->type.kind != TypeKind::Uuid) return {};
    if (filter->kind == ExpressionKind::IsNull && filter->children.size() == 1) {
        result.includes_null = true;
    } else if (!text && filter->kind == ExpressionKind::IsNotNull && filter->children.size() == 1) {
        result.intervals.emplace_back(-wide_max - 1, wide_max);
    } else if (filter->kind == ExpressionKind::Scalar && filter->name == "in" && filter->children.size() > 1) {
        for (auto it = std::next(filter->children.begin()); it != filter->children.end(); ++it) {
            if ((*it)->kind == ExpressionKind::Null) continue;
            if (text) {
                if (!add_byte_literal(result, *it, column->type.kind)) return {};
                continue;
            }
            const auto key = partition_literal(*it, column->type);
            if (!key) return {};
            result.intervals.emplace_back(*key, *key);
        }
        std::sort(result.intervals.begin(), result.intervals.end());
        result.intervals.erase(std::unique(result.intervals.begin(), result.intervals.end()), result.intervals.end());
    } else return {};
    return std::make_pair(column, std::move(result));
}

using ScanColumn = std::pair<std::string, uint32_t>;
using EqualScanColumns = std::map<ScanColumn, std::set<ScanColumn>>;

void propagate_scan_domains(ScanDomains &domains, const EqualScanColumns &equalities) {
    std::set<ScanColumn> visited;
    // Bound the additional interval copies when a large domain has many peers.
    size_t remaining_intervals = 100000;
    for (const auto &entry : equalities) {
        const auto &start = entry.first;
        if (!visited.insert(start).second) continue;
        std::vector<ScanColumn> component{start};
        std::optional<PartitionDomain> inferred;
        for (size_t i = 0; i < component.size(); ++i) {
            const auto &[source, field] = component[i];
            const auto source_domains = domains.find(source);
            if (source_domains != domains.end()) {
                const auto domain = source_domains->second.find(field);
                if (domain != source_domains->second.end())
                    inferred = inferred ? intersect_domains(*inferred, domain->second) : domain->second;
            }
            for (const auto &peer : equalities.at(component[i])) {
                if (visited.insert(peer).second) component.push_back(peer);
            }
        }
        if (!inferred || inferred->intervals.size() > remaining_intervals / component.size()) continue;
        remaining_intervals -= inferred->intervals.size() * component.size();
        // Every qualifying row must match all ordinary equality predicates.
        inferred->includes_null = false;
        for (const auto &[source, field] : component) domains[source].insert_or_assign(field, *inferred);
    }
}

ScanDomains scan_partition_domains(const lemo::NativeQuery &plan, bool propagate_join_keys) {
    using namespace lemo;
    const auto *relations = bound_relations(plan);
    if (!relations || plan.native_blocks.size() != 1 || plan.native_root != 1) return {};
    const auto &block = plan.native_blocks.front();
    if (block.kind != NativeQueryKind::Select || !block.subqueries.empty() ||
        std::any_of(block.joins.begin(), block.joins.end(), [](const auto &join) {
            return join.kind != NativeJoinKind::Inner;
        })) return {};
    std::map<std::string, size_t> occurrences;
    for (const auto &relation : *relations) ++occurrences[relation.table];
    std::map<uint32_t, size_t> inputs;
    for (const auto &input : block.inputs) if (input.source) ++inputs[input.source];
    const auto resolve_column = [&](const Expression &column) -> std::optional<ScanColumn> {
        if (column->kind != ExpressionKind::Column ||
            column->relation_id == 0 || column->relation_id > block.inputs.size()) return {};
        const auto &input = block.inputs[column->relation_id - 1];
        if (input.kind != NativeQueryInputKind::Existing || input.query || input.source == 0 ||
            input.source > relations->size() || inputs.at(input.source) != 1) return {};
        const auto &relation = relations->at(input.source - 1);
        // Fixed descriptors are shared per registered name. An occurrence-local
        // predicate must never narrow another occurrence of the same table.
        if (occurrences.at(relation.table) != 1) return {};
        for (const auto &field : relation.definition.schema)
            if (field.id == column->column_id && field.name == column->name && field.type == column->type)
                return ScanColumn{relation.table, field.id};
        return {};
    };
    EqualScanColumns equalities;
    const auto collect = [&](const auto &self, const Expression &filter, bool conjunctive) -> ScanDomains {
        if (!filter) return {};
        if (filter->kind == ExpressionKind::And) {
            ScanDomains result;
            for (const auto &child : filter->children) intersect_scan_domains(result, self(self, child, conjunctive));
            return result;
        }
        if (filter->kind == ExpressionKind::Or && !filter->children.empty()) {
            auto result = self(self, filter->children.front(), false);
            for (auto it = std::next(filter->children.begin()); it != filter->children.end() && !result.empty(); ++it)
                result = union_scan_domains(result, self(self, *it, false));
            return result;
        }
        if (propagate_join_keys && conjunctive && filter->kind == ExpressionKind::Compare && filter->name == "=" &&
            filter->children.size() == 2 && filter->children[0]->type.kind == TypeKind::BigInt &&
            filter->children[1]->type.kind == TypeKind::BigInt) {
            const auto left = resolve_column(filter->children[0]);
            const auto right = resolve_column(filter->children[1]);
            if (left && right && left->first != right->first) {
                equalities[*left].insert(*right);
                equalities[*right].insert(*left);
                return {};
            }
        }
        auto match = partition_domain(filter);
        if (!match) return {};
        const auto column = resolve_column(match->first);
        if (!column) return {};
        ScanDomains result;
        result[column->first].emplace(column->second, std::move(match->second));
        return result;
    };
    auto result = collect(collect, block.filter, true);
    for (const auto &join : block.joins) intersect_scan_domains(result, collect(collect, join.condition, true));
    if (!result.empty()) propagate_scan_domains(result, equalities);
    return result;
}

lemo::Endpoint bind_endpoint(const std::string &s) {
    if (s.size()>2 && s.substr(s.size()-2)==":0") {
        auto endpoint=lemo::Endpoint::parse(s.substr(0,s.size()-1)+"1"); endpoint.port=0; return endpoint;
    }
    return lemo::Endpoint::parse(s);
}
lemo::StatementPlan preview_statement(const std::string &source, const lemo::MetadataRewritePreview &preview) {
    const auto &base = preview.base;
    lemo::SourceBinding target{source,base.schema,
        lemo::SourceSnapshot{base.table_id,base.revision,base.metadata,base.snapshot}};
    lemo::StatementPlan rewrite{lemo::rewrite_files_query(target),std::move(target)};
    rewrite.rewrite_partition = preview.partition;
    for (const auto &file : preview.files) rewrite.rewrite_files.push_back(file.path);
    return rewrite;
}
struct AutoRewriteConfig {
    std::string source, principal;
    std::optional<int64_t> partition;
    bool enabled = true;
    uint64_t target_bytes = lemo::metadata_rewrite_byte_limit;
    uint64_t bytes_per_second = 8 * 1024 * 1024;
    int interval_ms = 10000;
    size_t min_files = 4;
};
bool terminal_rewrite(const std::string &state) {
    return state == "committed" || state == "conflict" || state == "aborted";
}
class AutoRewriteScheduler {
public:
    using Targets = std::map<std::string,lemo::MetadataTable>;
    using Discover = std::function<Targets(lemo::MetadataClient &)>;
    using Resolve = std::function<lemo::MetadataTable(const std::string &)>;
    AutoRewriteScheduler(AutoRewriteConfig config, Discover discover, Resolve resolve,
        const lemo::Endpoint &metadata, lemo::ClusterQueryService &coordinator, const fs::path &root,
        std::shared_ptr<lemo::MetadataReadManager> reads)
        : config_(std::move(config)), discover_(std::move(discover)), resolve_(std::move(resolve)),
          metadata_(metadata), coordinator_(coordinator),
          journal_(fs::absolute(root / "auto-rewrite.pending").lexically_normal()), reads_(std::move(reads)),
          worker_([this] { run(); }) {}
    ~AutoRewriteScheduler() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        wake_.notify_one();
        worker_.join();
    }

private:
    void report(const char *event, const std::string &operation, const std::string &message) {
        lemo::capture_log([&] {
            lemo::LogRecord record("master","auto_rewrite","INFO",event);
            record.field("operation_id",operation).field("source",active_source_).field("message",message);
            lemo::emit_log(std::clog,std::move(record));
        });
    }
    void step() {
        if (!fs::exists(fs::symlink_status(journal_))) {
            const auto now = std::chrono::steady_clock::now();
            if (!config_.enabled || now < next_rewrite_ || !coordinator_.maintenance_available()) return;
            const auto targets = discover_(metadata_);
            if (targets.empty()) return;
            auto candidate = targets.upper_bound(active_source_);
            if (candidate == targets.end()) candidate = targets.begin();
            const auto &[source, table] = *candidate;
            active_source_ = source;
            const auto preview = config_.partition
                ? metadata_.preview_rewrite(table,config_.partition,5000)
                : metadata_.preview_rewrite(table,std::nullopt,5000,config_.min_files,config_.target_bytes);
            if (preview.files.size() < (config_.partition ? config_.min_files : 2)) return;
            uint64_t bytes = 0;
            for (const auto &file : preview.files) bytes += file.bytes;
            next_rewrite_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(
                (bytes * 1000 + config_.bytes_per_second - 1) / config_.bytes_per_second);
            const auto rewrite = preview_statement(source,preview);
            lemo::validate_statement(rewrite);
            std::random_device random;
            std::ostringstream id;
            id << "auto-rewrite-";
            for (int i = 0; i < 4; ++i) id << std::hex << std::setw(8) << std::setfill('0') << random();
            std::ostringstream payload;
            payload << std::quoted(source) << ' ' << std::quoted(config_.principal) << ' '
                    << std::quoted(id.str()) << '\n';
            lemo::metadata_rewrite_preview(payload,preview);
            lemo::durable_metadata::write(journal_,payload.str());
            query_ = coordinator_.submit_maintenance_rewrite(id.str(),config_.principal,rewrite);
            report("auto_rewrite_submitted",id.str(),query_);
            return;
        }
        std::istringstream input(lemo::durable_metadata::read(journal_));
        std::string source,principal,operation;
        require(bool(input >> std::quoted(source) >> std::quoted(principal) >> std::quoted(operation)),
            "invalid automatic rewrite journal");
        const auto preview = lemo::metadata_rewrite_preview(input);
        input >> std::ws;
        const auto table = resolve_(source);
        require(input.eof() && preview.base.table.catalog == table.catalog &&
            preview.base.table.ns == table.ns && preview.base.table.name == table.name,
            "pending automatic rewrite belongs to a different table mapping");
        active_source_ = source;
        if (!query_.empty()) {
            if (coordinator_.maintenance_query_running(query_)) return;
            query_.clear();
        }
        auto result = metadata_.rewrite_operation(table,operation,false,5000);
        bool no_handoff = false;
        if (result.state == "preparing" || result.state == "unknown") {
            const std::string prefix = "auto-rewrite-";
            require(operation.size() == prefix.size()+32 && operation.rfind(prefix,0)==0 &&
                operation.find_first_not_of("0123456789abcdef",prefix.size())==operation.npos,
                "invalid recovered automatic rewrite identity");
            const auto job = journal_.parent_path() / "metadata-writes" / operation;
            no_handoff = result.state == "unknown" && !fs::exists(fs::symlink_status(job / "metadata-write.txt"));
            if (!no_handoff) {
                const auto write = lemo::read_metadata_write(job);
                std::vector<std::string> paths;
                for (const auto &candidate : preview.files) paths.push_back(candidate.path);
                require(write.operation == operation && write.table.catalog == table.catalog &&
                    write.table.ns == table.ns && write.table.name == table.name &&
                    write.table_id == preview.base.table_id && write.base_metadata == preview.base.metadata &&
                    write.rewrite_partition == preview.partition && write.rewrite_files == paths,
                    "recovered rewrite handoff differs from its pending record");
                if (reads_->query_drained(write.query))
                    result.state = metadata_.abort_unsealed_rewrite(write,5000);
            }
        }
        if (result.state == "ready" || result.state == "committing")
            result = metadata_.rewrite_operation(table,operation,true,10000);
        if (no_handoff || terminal_rewrite(result.state)) {
            lemo::durable_metadata::erase(journal_);
            query_.clear();
            last_message_.clear();
            report("auto_rewrite_finished",operation,no_handoff ? "not_submitted" : result.state);
        } else if (result.state != last_message_) {
            last_message_ = result.state;
            report("auto_rewrite_waiting",operation,result.state);
        }
    }
    void run() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!wake_.wait_for(lock,std::chrono::milliseconds(config_.interval_ms),[&] { return stopping_; })) {
            lock.unlock();
            try {
                step();
                last_error_.clear();
            } catch (const std::exception &error) {
                if (last_error_ != error.what()) {
                    last_error_ = error.what();
                    report("auto_rewrite_retry",{},last_error_);
                }
            }
            lock.lock();
        }
    }

    AutoRewriteConfig config_;
    Discover discover_;
    Resolve resolve_;
    lemo::MetadataClient metadata_;
    lemo::ClusterQueryService &coordinator_;
    fs::path journal_;
    std::shared_ptr<lemo::MetadataReadManager> reads_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stopping_ = false;
    std::string active_source_, query_, last_message_, last_error_;
    std::chrono::steady_clock::time_point next_rewrite_{};
    std::thread worker_;
};
std::string qtext(const std::string &s) { std::ostringstream out; out<<std::quoted(s); return out.str(); }
struct Status { std::string state,detail,key,sha256; uint64_t bytes=0; bool sealed_empty=false; lemo::Schema empty_schema; };
Status status(const lemo::Endpoint &coordinator,const std::string &id) {
    const auto value=lemo::ClusterClient(coordinator,3000).query_artifact(id);
    return {value.state(),value.detail(),value.key(),value.sha256(),value.bytes(),value.sealed_empty(),
        value.sealed_empty()?lemo::protobuf::from_wire(value.empty_result()).schema:lemo::Schema{}};
}
void download(const lemo::Endpoint &coordinator,const Status &s,const fs::path &destination) {
    require(s.state=="succeeded","query is "+s.state+": "+s.detail);
    require(!fs::exists(destination),"result destination already exists");
    if(s.sealed_empty) {
        lemo::validate_schema(s.empty_schema);
        require(lemo::fingerprint_bytes("LEMO_EMPTY_RESULT 1\n"+lemo::describe_schema(s.empty_schema)).sha256==s.sha256,
            "empty result schema receipt mismatch");
        // Explicit final-result export: render the sealed schema, never execute
        // the business query or fabricate a Worker/Attempt payload.
        auto pattern=(fs::temp_directory_path()/"lemo-empty-export-XXXXXX").string();
        require(::mkdtemp(pattern.data())!=nullptr,"cannot create empty-result export workspace");
        struct ExportDirectory {
            fs::path path;
            ~ExportDirectory(){std::error_code error;fs::remove_all(path,error);}
        } workspace{pattern};
        lemo::DuckDBExecutor writer((workspace.path/"spill").string());
        std::string projection;
        for(const auto &field:s.empty_schema) {
            if(!projection.empty())projection+=',';
            projection+="CAST(NULL AS "+lemo::type_sql(field.type)+") AS "+lemo::sql_identifier(field.name);
        }
        writer.query("COPY (SELECT "+projection+" WHERE FALSE) TO "+lemo::sql_string((workspace.path/"result.parquet").string())+" (FORMAT PARQUET)");
        fs::copy_file(workspace.path/"result.parquet",destination);
        std::cout<<"result="<<fs::absolute(destination)<<'\n';return;
    }
    lemo::NetworkClient(coordinator,30000).download(s.key,s.bytes,destination);
    require(lemo::fingerprint_local_file(destination).sha256==s.sha256,"result checksum mismatch");
    std::cout<<"result="<<fs::absolute(destination)<<'\n';
}
}

bool run_cluster_cli(int argc,char **argv) {
    if (argc<2) return false;
    const std::string command=argv[1];
    if (command=="master" || command=="coordinator-serve") {
        (void)lemo::query_result_storage_root();
        require(argc>=6 && (argc-4)%2==0,"master HOST:PORT ROOT --master-shared-table NAME=FILE | --master-object-table NAME=URI | --master-catalog-table NAME=TABLE | --master-internal-table NAME=TABLE --master-legacy-catalog-endpoint ENDPOINT --master-internal-warehouse-directory ROOT [--master-frontend-role ROLE] [--planning-engine spark|duckdb] [--master-managed-namespace PG_SCHEMA=CATALOG.NAMESPACE] [--query-join-strategy auto|shuffle|broadcast-right] [--query-exchange-reuse-enabled on|off] [--query-hash-partition-reuse-enabled on|off] [--query-auto-broadcast-enabled on|off] [--query-broadcast-threshold-bytes N] [--query-non-equi-broadcast-max-rows N] [--query-aqe-enabled on|off] [--query-aqe-rule NAME=on|off] [--query-aqe-non-equi-target-pairs N] [--query-result-retain-concurrency 1..4] [--task-result-metadata-enabled on|off] [--task-definition-reuse-enabled on|off] [--task-broadcast-metadata-reuse-enabled on|off] [--master-auto-rewrite-enabled on|off] [--master-auto-rewrite-target SOURCE,PRINCIPAL] [--master-auto-rewrite-resource-percent N] [--master-auto-rewrite-target-bytes N] [--master-auto-rewrite-bytes-per-second N] [--master-auto-rewrite-min-files N] [--master-auto-rewrite-interval-ms MS]");
        const auto bind=bind_endpoint(argv[2]);std::string advertise=bind.host;
        lemo::NetworkOptions execution_options;int member_lease_ms=60000;
        lemo::NativeOptimizerOptions native_optimizer;
        PlanningEngine planning_engine = PlanningEngine::DuckDB;
        bool planning_engine_set = false;
        lemo::JoinStrategy strategy=lemo::JoinStrategy::Auto;bool strategy_set=false;bool auto_broadcast=true;bool reuse_hash_partitioning=true;bool exchange_reuse=true;bool state_aggregates=true;
        int64_t auto_broadcast_threshold_bytes=10*1024*1024;
        uint64_t non_equi_broadcast_max_rows=lemo::NativePlanningOptions{}.non_equi_broadcast_max_rows;
        lemo::TableCatalog tables;std::map<std::string,std::string> catalog_tables,managed_namespaces;
        std::map<std::string,std::vector<std::string>> object_tables;
        std::optional<lemo::Endpoint> catalog_endpoint;bool iceberg_metadata=false, master_iceberg_scan=false;
        bool iceberg_partition_pruning=true, iceberg_join_partition_pruning=true;
        std::set<std::string> internal_tables;fs::path internal_warehouse;
        fs::path extensions=".deps/duckdb_extensions";lemo::QueryConsumptionOptions consumption;std::set<std::string> roles;
        AutoRewriteConfig auto_rewrite;
        ParameterSpellings spellings("master");
        for(int i=4;i<argc;i+=2) {
            const std::string option=spellings.parse(argv[i]);
            std::string value=argv[i+1];
            if (std::string(argv[i]).find("-enabled") != std::string::npos) {
                if (value == "true" || value == "1") value = "on";
                else if (value == "false" || value == "0") value = "off";
            }
            if(option=="--advertise-host")advertise=value;
            else if (option == "--planning-engine") {
                require(!planning_engine_set && (value == "spark" || value == "duckdb"),
                    "--planning-engine requires spark|duckdb and may occur once");
                planning_engine_set = true;
                planning_engine = value == "spark" ? PlanningEngine::Spark : PlanningEngine::DuckDB;
            }
            else if (option == "--auto-rewrite-enabled") {
                require(value == "on" || value == "off","--auto-rewrite-enabled requires on|off");
                auto_rewrite.enabled = value == "on";
            } else if (option == "--auto-rewrite") {
                const auto first = value.find(',');
                const auto last = value.rfind(',');
                require(auto_rewrite.source.empty() && first != value.npos && first > 0 && last + 1 < value.size(),
                    "--auto-rewrite requires SOURCE,PRINCIPAL");
                if (first != last) {
                    const auto key = std::string_view(value).substr(first + 1,last - first - 1);
                    const auto parsed = std::from_chars(key.data(),key.data()+key.size(),auto_rewrite.partition.emplace());
                    require(parsed.ec == std::errc{} && parsed.ptr == key.data()+key.size(),"invalid legacy automatic rewrite partition");
                }
                auto_rewrite.source = value.substr(0,first);
                auto_rewrite.principal = value.substr(last+1);
            } else if (option == "--auto-rewrite-resource-percent" || option == "--auto-rewrite-target-bytes" ||
                       option == "--auto-rewrite-bytes-per-second") {
                uint64_t number = 0;
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid automatic rewrite budget");
                if (option == "--auto-rewrite-resource-percent") {
                    require(number <= 100, "automatic rewrite percentage must be 0..100");
                    execution_options.automatic_rewrite_percent = static_cast<uint32_t>(number);
                } else if (option == "--auto-rewrite-target-bytes") {
                    require(number >= 4 && number <= lemo::metadata_rewrite_byte_limit, "invalid automatic rewrite target size");
                    auto_rewrite.target_bytes = number;
                } else {
                    require(number > 0 && number <= INT64_MAX, "invalid automatic rewrite bytes per second");
                    auto_rewrite.bytes_per_second = number;
                }
            } else if (option == "--auto-rewrite-interval-ms" || option == "--auto-rewrite-min-files") {
                int number = 0;
                const auto parsed = std::from_chars(value.data(),value.data()+value.size(),number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data()+value.size(),"invalid automatic rewrite limit");
                if (option == "--auto-rewrite-interval-ms") {
                    require(number >= 1000 && number <= 3600000,"automatic rewrite interval must be 1000..3600000 ms");
                    auto_rewrite.interval_ms = number;
                } else {
                    require(number >= 2 && number <= 32,"automatic rewrite minimum must be 2..32 files");
                    auto_rewrite.min_files = number;
                }
            }
            else if(option=="--exchange-reuse") {
                require(value=="on" || value=="off","--exchange-reuse requires on|off");
                exchange_reuse=value=="on";
            }
            else if(option=="--reuse-hash-partitioning") {
                require(value=="on" || value=="off","--reuse-hash-partitioning requires on|off");
                reuse_hash_partitioning=value=="on";
            }
            else if(option=="--state-aggregates") {
                require(value=="on" || value=="off","--state-aggregates requires on|off");
                state_aggregates=value=="on";
            }
            else if(option=="--auto-broadcast") {
                require(value=="on" || value=="off","--auto-broadcast requires on|off");
                auto_broadcast=value=="on";
            }
            else if(option=="--auto-broadcast-threshold-bytes") {
                size_t parsed=0;
                auto_broadcast_threshold_bytes=std::stoll(value,&parsed);
                require(parsed==value.size(),"--auto-broadcast-threshold-bytes requires an integer byte count");
            }
            else if(option=="--non-equi-broadcast-max-rows") {
                const auto end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, non_equi_broadcast_max_rows);
                require(parsed.ec == std::errc{} && parsed.ptr == end,
                    "--non-equi-broadcast-max-rows requires a nonnegative integer");
            }
            else if(option=="--native-optimizer-rule") {
                const auto equal=value.find('=');require(equal!=std::string::npos,"--native-optimizer-rule requires NAME=on|off");
                const auto state=value.substr(equal+1);require(state=="on" || state=="off","--native-optimizer-rule requires NAME=on|off");
                lemo::set_native_optimizer_rule(native_optimizer,value.substr(0,equal),state=="on");
            }
            else if(option=="--join-strategy") {
                require(!strategy_set && (value=="auto" || value=="shuffle" || value=="broadcast-right"),"--join-strategy requires auto|shuffle|broadcast-right and may occur once");
                strategy_set=true;strategy=value=="shuffle"?lemo::JoinStrategy::Shuffle:value=="broadcast-right"?lemo::JoinStrategy::BroadcastRight:lemo::JoinStrategy::Auto;
            }
        else if (option == "--aqe-rule") {
            const auto equal = value.find('=');
            if (equal == std::string::npos || (value.substr(equal+1) != "on" && value.substr(equal+1) != "off"))
                throw std::invalid_argument("--aqe-rule requires NAME=on|off");
            lemo::set_adaptive_rule(execution_options.aqe_rules, value.substr(0,equal), value.substr(equal+1)=="on");
        }
            else if(option=="--aqe-non-equi-target-pairs") {
                auto &target = execution_options.aqe_rules.non_equi_target_pairs;
                const auto end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, target);
                require(parsed.ec == std::errc{} && parsed.ptr == end && target,
                    "--aqe-non-equi-target-pairs requires a positive integer");
            }
            else if(option=="--aqe"){require(value=="on" || value=="off","--aqe requires on or off");execution_options.aqe_enabled=value=="on";}
            else if(option=="--catalog" || option=="--metadata") {
                require(!catalog_endpoint, "choose exactly one --catalog or --metadata endpoint");
                catalog_endpoint=lemo::Endpoint::parse(value);iceberg_metadata=option=="--metadata";
            }
            else if(option=="--managed-iceberg-scan") {
                require(value=="master" || value=="metadata","--managed-iceberg-scan requires master|metadata");
                master_iceberg_scan=value=="master";
            }
            else if(option=="--iceberg-partition-pruning") {
                require(value=="on" || value=="off","--iceberg-partition-pruning requires on|off");
                iceberg_partition_pruning=value=="on";
            }
            else if(option=="--iceberg-join-partition-pruning") {
                require(value=="on" || value=="off","--iceberg-join-partition-pruning requires on|off");
                iceberg_join_partition_pruning=value=="on";
            }
            else if(option=="--internal-warehouse")internal_warehouse=fs::absolute(value).lexically_normal();
            else if(option=="--extensions")extensions=fs::absolute(value);
            else if(option=="--broadcast-metadata-reuse") {
                require(value=="on" || value=="off","broadcast metadata reuse must be on|off");execution_options.broadcast_metadata_reuse=value=="on";
            }
            else if(option=="--task-definition-reuse") {
                require(value=="on" || value=="off","task definition reuse must be on|off");execution_options.task_definition_reuse=value=="on";
            }
            else if(option=="--task-result-metadata") {
                require(value=="on" || value=="off","task result metadata must be on|off");execution_options.task_result_metadata=value=="on";
            }
            else if(option=="--result-retain-concurrency") {
                uint32_t count=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),count);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && count>=1 && count<=4,
                    "result retain concurrency must be 1..4");execution_options.result_retention_concurrency=count;
            }
            else if(option=="--task-timeout-ms" || option=="--admission-timeout-ms"){
                int timeout=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),timeout);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && timeout>=0 && timeout<=3600000,"Coordinator timeout must be 0..3600000 ms (0 disables the fixed bound)");
                if(option=="--task-timeout-ms")execution_options.task_timeout_ms=timeout;else execution_options.admission_timeout_ms=timeout;
            }
            else if(option=="--member-lease-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),member_lease_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && member_lease_ms>=500 && member_lease_ms<=3600000,"member lease must be 500..3600000 ms");
            }
            else if(option=="--consumer-lease-ms"){int lease=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),lease);require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && lease>=2000,"consumer lease must be at least 2000 ms");consumption.lease_ms=lease;}
            else if(option=="--managed-namespace"){
                const auto equal=value.find('=');
                require(equal!=std::string::npos && equal>0,"expected PG_SCHEMA=CATALOG.NAMESPACE");
                auto schema=value.substr(0,equal),target=value.substr(equal+1);
                require(schema.size()<64 && schema.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_")==schema.npos &&
                        std::count(target.begin(),target.end(),'.')==1,"invalid managed namespace mapping");
                lemo::resolve_metadata_table(target+".probe");
                for(const auto &entry:managed_namespaces)require(entry.second!=target,"managed namespace already mapped");
                require(managed_namespaces.emplace(schema,target).second,"duplicate PG schema mapping");
            }
            else if(option=="--frontend-role"){require(!value.empty(),"empty frontend role");roles.insert(value);}
            else {
                require(option=="--shared-table" || option=="--object-table" || option=="--catalog-table" || option=="--internal-table","unknown Coordinator option; use --shared-table for local files or --object-table for exact remote URIs");
                const auto equal=value.find('=');require(equal!=std::string::npos && equal>0 && equal+1<value.size(),"expected NAME=SOURCE");
                const auto name=value.substr(0,equal),source=value.substr(equal+1);
                require(name.rfind("managed:",0)!=0,"reserved managed source prefix");
                if(option=="--shared-table"){
                    require(!catalog_tables.count(name) && !object_tables.count(name),"duplicate source");
                    tables[name].files.push_back(fs::absolute(source));
                }
                else if(option=="--object-table") {
                    require(!tables.count(name) && !catalog_tables.count(name),"duplicate source");
                    require(source.rfind("s3://",0)==0 || source.rfind("hdfs://",0)==0,"object table requires s3:// or hdfs:// URI");
                    object_tables[name].push_back(source);
                }
                else {require(!tables.count(name) && !object_tables.count(name) && catalog_tables.emplace(name,source).second,"duplicate source");if(option=="--internal-table")internal_tables.insert(name);}
            }
        }
        if(roles.empty())roles.insert("postgres");
        require(!tables.empty() || !catalog_tables.empty() || !object_tables.empty() || !managed_namespaces.empty(),"missing registered sources");
        require(catalog_tables.empty() || bool(catalog_endpoint),"Catalog tables require --catalog");
        if (master_iceberg_scan) {
            require(iceberg_metadata, "--managed-iceberg-scan master requires --metadata");
            require(fs::is_regular_file(extensions / "avro.duckdb_extension"),
                    "--managed-iceberg-scan master requires the Avro extension");
        }
        require(internal_tables.empty() || iceberg_metadata || !internal_warehouse.empty(),"legacy internal tables require --catalog and --internal-warehouse");
        std::shared_ptr<lemo::InternalTransactionCleanup> transaction_cleanup;
        if (!internal_tables.empty() && !iceberg_metadata) transaction_cleanup = std::make_shared<lemo::InternalTransactionCleanup>(*catalog_endpoint, internal_warehouse);
        const auto metadata_writes = fs::absolute(fs::path(argv[3]) / "metadata-writes").lexically_normal();
        for(auto &entry:tables)entry.second=lemo::discover_shared_parquet_table(entry.second.files,entry.first);
        for(const auto &entry:object_tables) {
            const auto &uris=entry.second;
            const bool s3=uris.front().rfind("s3://",0)==0;
            for(const auto &uri:uris)require((uri.rfind("s3://",0)==0)==s3,"mixed storage schemes within object table");
            std::unique_ptr<lemo::FileIO> io;
            if(s3)io=std::make_unique<lemo::S3FileIO>();
            else {
                const auto env=[](const char *key){const auto value=lemo::get_environment(key);return std::string(value?value:"");};
                io=std::make_unique<lemo::HdfsFileIO>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),env("LEMO_STORAGE_HDFS_AUTHORITY"),env("LEMO_STORAGE_HDFS_USER"));
            }
            tables.emplace(entry.first,lemo::discover_object_parquet_table(uris,*io,10000,entry.first));
        }
        const auto authorize=[roles](const std::string &principal){require(roles.count(principal),"frontend role not authorized");};
        std::shared_ptr<lemo::MetadataReadManager> read_manager;
        if(iceberg_metadata)read_manager=std::make_shared<lemo::MetadataReadManager>(*catalog_endpoint,fs::path(argv[3])/"metadata-reads");
        require(managed_namespaces.empty() || (iceberg_metadata && catalog_endpoint),"managed namespaces require --metadata");
        const auto managed_target=[managed_namespaces](const std::string &source)->std::optional<std::string> {
            if(source.rfind("managed:",0)!=0)return std::nullopt;
            const auto colon=source.find(':',8);
            require(colon!=source.npos && colon+1<source.size(),"invalid managed source");
            auto scope=managed_namespaces.find(source.substr(8,colon-8));
            if(scope==managed_namespaces.end())throw lemo::ClusterQueryError("0A000","PG schema has no managed namespace");
            const auto table=source.substr(colon+1);
            require(table.size()<64 && table.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_")==table.npos,
                    "invalid managed table name");
            return scope->second+"."+table;
        };
        const auto internal_target=[internal_tables,catalog_tables,managed_target](const std::string &source) {
            if(auto dynamic=managed_target(source))return lemo::resolve_metadata_table(*dynamic);
            if(!internal_tables.count(source))throw lemo::ClusterQueryError("0A000","target is not a registered internal table");
            return lemo::resolve_metadata_table(catalog_tables.at(source));
        };
        AutoRewriteScheduler::Targets registered_rewrite_tables;
        if (iceberg_metadata) {
            if (auto_rewrite.source.empty()) {
                auto_rewrite.principal = *roles.begin();
                for (const auto &source : internal_tables)
                    registered_rewrite_tables.emplace(source,internal_target(source));
            } else {
                authorize(auto_rewrite.principal);
                registered_rewrite_tables.emplace(auto_rewrite.source,internal_target(auto_rewrite.source));
            }
        } else {
            require(auto_rewrite.source.empty(),"automatic rewrite requires --metadata");
        }
        const bool discover_rewrite_namespaces = auto_rewrite.source.empty();
        const auto discover_rewrites =
            [registered_rewrite_tables, managed_namespaces, discover_rewrite_namespaces](lemo::MetadataClient &metadata) {
            auto targets = registered_rewrite_tables;
            if (discover_rewrite_namespaces) {
                for (const auto &mapping : managed_namespaces) {
                    const auto &name = mapping.second;
                    const auto separator = name.find('.');
                    try {
                        for (auto &table : metadata.list_tables(name.substr(0,separator),name.substr(separator+1),5000)) {
                            if (table.name.size() < 64 && !table.name.empty() &&
                                table.name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == table.name.npos) {
                                auto source = "managed:"+mapping.first+":"+table.name;
                                targets.emplace(std::move(source),std::move(table));
                            }
                        }
                    } catch (const lemo::MetadataError &error) {
                        if (error.code != lemo::MetadataErrorCode::NotFound) lemo::capture_log([&] {
                            lemo::LogRecord record("master","auto_rewrite","WARN","auto_rewrite_discovery_failed");
                            record.field("namespace",name).field("message",error.what());
                            lemo::emit_log(std::clog,std::move(record));
                        });
                    }
                }
            }
            return targets;
        };
        enum class SourceAccess { Describe, Read };
        const auto resolve=[tables,catalog_tables,catalog_endpoint,extensions,iceberg_metadata,internal_tables,managed_target](const std::string &name,const std::optional<lemo::SourceSnapshot> &snapshot,SourceAccess access,const std::shared_ptr<lemo::MetadataReadScope> &scope = {},
            std::optional<lemo::MetadataIntegerEquality> equality = {}, bool snapshot_only = false,
            const lemo::IcebergPartitionDomains &partitions = {}, lemo::PartitionFileSelectors *selectors = nullptr,
            const lemo::PlanningCheck &check_cancelled = {}) {
            const auto revision=snapshot?std::optional<int64_t>(snapshot->catalog_revision):std::nullopt;
            const auto local=tables.find(name);
            if(local!=tables.end()){require(!revision,"local source cannot have Catalog revision");return local->second;}
            const auto remote=catalog_tables.find(name);const auto dynamic=managed_target(name);
            require(remote!=catalog_tables.end() || dynamic,"unregistered source");
            if(internal_tables.count(name) && !iceberg_metadata){lemo::CatalogClient catalog(*catalog_endpoint);return lemo::InternalTableFormat{}.plan(catalog.load(remote->second,revision),lemo::LocalFileIO{}).table;}
            if(iceberg_metadata){
                lemo::MetadataClient client(*catalog_endpoint);
                const auto id=lemo::resolve_metadata_table(dynamic?*dynamic:remote->second);
                if(access==SourceAccess::Describe){
                    const auto description=snapshot?client.describe_table_version(id,snapshot->metadata_uri).table:client.describe_table(id);lemo::TableDefinition result;result.schema=description.schema;
                    if(dynamic)require(description.ownership=="managed","dynamic source is not managed");
                    result.snapshot=lemo::SourceSnapshot{description.table_id,description.revision,description.metadata,description.snapshot};return result;
                }
                require(bool(scope),"missing execution read scope");
                auto read=scope->acquire(id,revision.value_or(0),snapshot?snapshot->table_id:client.describe_table(id,check_cancelled).table_id,
                                              equality,snapshot_only,check_cancelled);
                const lemo::SourceSnapshot fixed{read.table_id,read.revision,read.metadata,read.snapshot};
                if (!read.pinned_iceberg_uuid.empty()) {
                    lemo::StartupTrace timing("master","query.managed_manifest");
                    require(snapshot_only && read.files.empty(),"unexpected snapshot-only metadata reply");
                    const lemo::CatalogSnapshot manifest{read.pinned_iceberg_uuid,name,read.revision,read.metadata,read.schema};
                    const lemo::IcebergTableFormat format(extensions);
                    std::unique_ptr<lemo::FileIO> io;
                    if (read.metadata.rfind("hdfs://",0)==0) {
                        const auto env=[](const char *key){const auto value=lemo::get_environment(key);return std::string(value?value:"");};
                        io=std::make_unique<lemo::HdfsFileIO>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),env("LEMO_STORAGE_HDFS_AUTHORITY"),env("LEMO_STORAGE_HDFS_USER"));
                    } else io=std::make_unique<lemo::LocalFileIO>();
                    try {
                        auto scan=format.plan_pinned(manifest,read.snapshot,*io,partitions,bool(selectors));
                        if (selectors && scan.integer_identity_partition && !scan.file_partition_values.empty()) {
                            using PartitionValues = decltype(scan.file_partition_values);
                            auto values = std::make_shared<const PartitionValues>(std::move(scan.file_partition_values));
                            const auto file_count = scan.table.files.size() + scan.table.object_uris.size();
                            selectors->insert_or_assign(std::make_pair(read.table_id,read.metadata),
                                lemo::PartitionFileSelector{*scan.integer_identity_partition,
                                [name,values=std::move(values),file_count](const std::set<int64_t> &keys) {
                                    std::set<std::string> excluded;
                                    for (const auto &[file,value] : *values)
                                        if (!value || !keys.count(*value)) excluded.insert(file);
                                    lemo::log_planning_decision("planning","iceberg_partition_pruning",[&](auto &record) {
                                        record.field("source",name).field("phase","dispatch").field("applied",uint64_t(1))
                                            .field("manifests_read",uint64_t(0)).field("files_selected",file_count-excluded.size());
                                    });
                                    return excluded;
                                }});
                        }
                        auto result=std::move(scan.table);
                        result.snapshot=fixed;
                        return result;
                    } catch (const lemo::IcebergManifestScanLimit &limit) {
                        // Replay the original transaction. A new acquisition
                        // could be denied after a concurrent drop or expiry.
                        auto fallback = client.begin_read_transaction(id,read.transaction_id,read.revision,read.table_id,{},false,check_cancelled);
                        require(fallback.transaction_id == read.transaction_id && fallback.table_id == read.table_id &&
                            fallback.revision == read.revision && fallback.metadata == read.metadata &&
                            fallback.snapshot == read.snapshot && fallback.schema_id == read.schema_id &&
                            fallback.schema == read.schema && fallback.pinned_iceberg_uuid.empty(),
                            "metadata scan fallback differs from pinned read");
                        lemo::log_planning_decision("planning","iceberg_manifest_scan_fallback",[&](auto &record) {
                            record.field("source",name).field("reason",limit.what());
                        });
                        read = std::move(fallback);
                    }
                }
                lemo::TableDefinition result;result.schema=read.schema;result.parquet_read_schema=read.schema;result.empty_source=read.files.empty();
                for(const auto &file:read.files) {
                    if (file.rfind("hdfs://",0)==0) result.object_uris.push_back(file);
                    else result.files.emplace_back(file);
                }
                result.snapshot=fixed;return result;
            }
            lemo::CatalogClient catalog(*catalog_endpoint);lemo::LocalFileIO io;lemo::IcebergTableFormat format(extensions);
            return lemo::ScanPlanner(catalog,format,io).plan(remote->second,revision).table;
        };
        std::vector<lemo::ClusterCatalogSource> source_catalogs;
        if(iceberg_metadata)for(const auto &entry:catalog_tables)
            source_catalogs.push_back({entry.first,catalog_endpoint->str(),entry.second});
        const auto fixed_sources = [resolve,authorize,iceberg_partition_pruning,iceberg_join_partition_pruning](const lemo::NativeQuery &plan,const std::string &principal,SourceAccess access,const lemo::PlanningCheck &check_cancelled = {},const std::shared_ptr<lemo::MetadataReadScope> &scope = {},
            std::optional<lemo::MetadataIntegerEquality> delete_equality = {}, bool master_scan = false, lemo::PartitionFileSelectors *selectors = nullptr) {
                if(check_cancelled)check_cancelled();
                authorize(principal);
                auto equality = delete_equality;
                const auto per_source = master_scan && iceberg_partition_pruning ? scan_partition_domains(plan,iceberg_join_partition_pruning) :
                    ScanDomains{};
                const lemo::IcebergPartitionDomains no_partitions;
                const auto *relations = lemo::bound_relations(plan);
                if (!master_scan && !equality && access == SourceAccess::Read && relations && relations->size() == 1 &&
                    plan.native_blocks.size() == 1 && plan.native_root == 1) {
                    const auto &block = plan.native_blocks.front();
                    const auto &filter = block.filter;
                    if (block.kind == lemo::NativeQueryKind::Select && block.inputs.size() == 1 &&
                        block.inputs.front().kind == lemo::NativeQueryInputKind::Existing &&
                        block.inputs.front().source == 1 && !block.inputs.front().query &&
                        block.joins.size() == 1 && block.join_root == 1 &&
                        block.joins.front().source == 1 && block.subqueries.empty()) {
                        if (const auto match = bigint_equality(filter); match && match->first->relation_id == 1) {
                            const auto &[column, value] = *match;
                            const auto &schema = relations->front().definition.schema;
                            for (const auto &field : schema) {
                                if (field.id == column->column_id && field.name == column->name &&
                                    field.type == column->type)
                                    equality = lemo::MetadataIntegerEquality{field.id, value};
                            }
                        }
                    }
                }
                return lemo::resolve_native_sources(plan,[&](const auto &name,const auto &snapshot) {
                    const auto pruning = per_source.find(name);
                    return resolve(name,snapshot,access,scope,snapshot ? equality : std::nullopt,master_scan,
                                   pruning == per_source.end() ? no_partitions : pruning->second,
                                   iceberg_partition_pruning ? selectors : nullptr,check_cancelled);
                },check_cancelled);
            };
        auto planning_runtime=lemo::NativePlanningRuntime::create_native_safe(native_optimizer);
        std::shared_ptr<lemo::NativeReadPlanningApplication> spark_read_application;
        if (planning_engine == PlanningEngine::Spark) {
            auto context = lemo::NativeSparkContext::create_native_safe(lemo::native_read_stack_call_site_capture(),
                lemo::NativeShuffleHostOptions(false, lemo::NoExternalDriverRegistration{}, {}));
            spark_read_application = std::make_shared<lemo::NativeReadPlanningApplication>(planning_runtime, context);
        }
        const bool adaptive_coalesce = execution_options.aqe_enabled && execution_options.aqe_rules.coalesce;
        const bool source_aqe_enabled = execution_options.aqe_enabled;
        const bool source_coalesce_enabled = execution_options.aqe_rules.coalesce;
        const auto lower_with_scope = [read_manager,catalog_tables,managed_target,planning_runtime,spark_read_application,fixed_sources,strategy,native_optimizer,auto_broadcast,auto_broadcast_threshold_bytes,non_equi_broadcast_max_rows,adaptive_coalesce,source_aqe_enabled,source_coalesce_enabled,reuse_hash_partitioning,exchange_reuse,state_aggregates](const lemo::NativeQuery &plan,uint32_t partitions,const std::string &principal,const lemo::PlanningCheck &check_cancelled,
            std::optional<lemo::MetadataIntegerEquality> delete_equality,
            const std::vector<std::string> &rewrite_files, bool master_scan, PlanningEngine engine, lemo::PlanningJobExecutor *jobs=nullptr) {
                const auto scope=read_manager?read_manager->create():std::shared_ptr<lemo::MetadataReadScope>{};
                try {
                lemo::PartitionFileSelectors selectors;
                auto fixed=[&] { lemo::StartupTrace timing("master","query.fixed_sources");
                    return fixed_sources(plan,principal,SourceAccess::Read,check_cancelled,scope,delete_equality,master_scan,
                        engine == PlanningEngine::Spark ? nullptr : &selectors); }();
                if (!rewrite_files.empty()) {
                    auto &input = fixed.begin()->second;
                    const std::set<std::string> paths(rewrite_files.begin(), rewrite_files.end());
                    auto &uris = input.object_uris;
                    uris.erase(std::remove_if(uris.begin(), uris.end(), [&](const auto &uri) { return !paths.count(uri); }), uris.end());
                    auto &files = input.files;
                    files.erase(std::remove_if(files.begin(), files.end(), [&](const auto &file) {
                        return !paths.count(file.string());
                    }), files.end());
                    require(uris.size() + files.size() == paths.size(), "rewrite inputs differ from the pinned snapshot");
                }
                auto native_options=lemo::native_entry_options(strategy,native_optimizer);
                if (rewrite_files.empty()) native_options.partition_files = std::move(selectors);
                native_options.single_source_partition = !rewrite_files.empty();
                native_options.runtime=planning_runtime;
                native_options.auto_broadcast=auto_broadcast;
                native_options.state_aggregates=state_aggregates;
                native_options.reuse_hash_partitioning=reuse_hash_partitioning;
                native_options.exchange_reuse=exchange_reuse;
                native_options.adaptive_coalesce=adaptive_coalesce;
                native_options.auto_broadcast_threshold_bytes=auto_broadcast_threshold_bytes;
                native_options.non_equi_broadcast_max_rows=non_equi_broadcast_max_rows;
                check_cancelled();
                auto compiled = [&]() -> lemo::CompiledQuery {
                    if (engine == PlanningEngine::DuckDB)
                        return lemo::compile_native_query(plan, fixed, partitions, native_options);
                    if (!spark_read_application)
                        throw lemo::ClusterQueryError("0A000", "Spark read planning application is unavailable");
                    if (delete_equality || !rewrite_files.empty())
                        throw lemo::ClusterQueryError("0A000", "Spark planning engine is limited to read SELECT requests");
                    if (native_options.source_layout)
                        throw lemo::ClusterQueryError("0A000", "Spark read planning does not accept a source layout callback");
                    lemo::validate_native_query(plan);
                    require(partitions > 0 && partitions <= 4096,
                        "Spark read partition count must be 1..4096");
                    auto query_conf = lemo::sql::internal::SQLConf::create_native_safe();
                    query_conf->set_conf_string("spark.sql.adaptive.enabled",source_aqe_enabled ? "true" : "false");
                    query_conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",source_coalesce_enabled ? "true" : "false");
                    const auto count = static_cast<int32_t>(partitions);
                    const auto row_groups = native_options.source_row_group_splitting;
                    const auto packing = native_options.source_small_file_packing;
                    const auto target_bytes = native_options.source_partition_bytes;
                    const auto open_cost = native_options.source_file_open_cost_bytes;
                    lemo::NativeReadPlanningApplication::Configure configure =
                        [count, row_groups, packing, target_bytes, open_cost, partitions](lemo::execution::PlanningOwnerAccess &access) {
                            lemo::NativeReadPlanningConfiguration configuration;
                            configuration.source_single_hash_aqe = true;
                            auto &options = configuration.session;
                            // This query's explicit native partition budget also
                            // supplies the Session-owned Range/LocalTable leaf policy.
                            options.planner.leaf_node_default_parallelism = count;
                            options.planner.join_selection.join_selection.num_shuffle_partitions = count;
                            options.preparations.requirements.num_shuffle_partitions = count;
                            options.preparations.requirements.default_num_shuffle_partitions = count;
                            options.preparations.adaptive_execution = false;
                            options.preparations.exchange_reuse = false;
                            options.preparations.subquery_reuse = false;
                            using Captures = std::tuple<bool, bool, uint64_t, uint64_t, uint32_t>;
                            configuration.split = lemo::NativeFixedSplitProvider::make(access,
                                Captures(row_groups, packing, target_bytes, open_cost, partitions),
                                +[](lemo::execution::PlanningOwnerAccess &, const Captures &captures,
                                        lemo::physical::SourcePartitionDomain domain) {
                                    auto result = std::get<0>(captures) ?
                                        lemo::physical::parquet_source_domain_partitions(domain, std::get<2>(captures)) :
                                        lemo::physical::fixed_source_domain_partitions(domain);
                                    if (std::get<1>(captures)) result = lemo::physical::pack_source_domain_partitions(domain, std::move(result),
                                        std::get<2>(captures), std::get<3>(captures), std::get<4>(captures));
                                    return result;
                                });
                            return configuration;
                        };
                    const lemo::physical::PlanIdentity identity{
                        lemo::physical::PlanId(lemo::native_physical::compilation_identity()), 0};
                    const lemo::physical::SessionId session{lemo::native_physical::compilation_identity()};
                    // Keep each fixed TableDefinition, including parquet_read_schema,
                    // intact. Input layout validation remains owned by the native adapter.
                    std::vector<lemo::MetadataReadJobVersion> read_versions;
                    if(read_manager && jobs)for(const auto &entry:fixed)if(entry.second.snapshot) {
                        const auto dynamic=managed_target(entry.first);
                        const auto named=catalog_tables.find(entry.first);
                        require(dynamic || named!=catalog_tables.end(),"fixed read has no registered metadata table binding");
                        read_versions.push_back({lemo::resolve_metadata_table(dynamic?*dynamic:named->second),
                            *entry.second.snapshot,entry.second.schema});
                    }
                    std::optional<lemo::MetadataReadPlanningJobs> fixed_jobs;
                    if(jobs)fixed_jobs.emplace(*jobs,read_manager.get(),std::move(read_versions));
                    auto lowered = spark_read_application->compile(plan, std::move(fixed), std::move(query_conf),
                        std::move(configure), identity, session, check_cancelled,
                        plan.native_blocks.at(plan.native_root - 1).output_schema,fixed_jobs?&*fixed_jobs:nullptr);
                    return std::move(lowered.query);
                }();
                compiled.lifecycle=scope;return compiled;
                } catch(...) {if(scope)try {scope->finish(false);}catch(...) {}throw;}
            };
        const auto lower_duckdb = [lower_with_scope,master_iceberg_scan](const auto &query, uint32_t partitions, const std::string &principal,
            const lemo::PlanningCheck &check_cancelled) {
            return lower_with_scope(query, partitions, principal, check_cancelled, std::nullopt, {},master_iceberg_scan,PlanningEngine::DuckDB);
        };
        const auto lower = [lower_with_scope,master_iceberg_scan,planning_engine](const auto &query, uint32_t partitions, const std::string &principal,
            const lemo::PlanningCheck &check_cancelled) {
            return lower_with_scope(query, partitions, principal, check_cancelled, std::nullopt, {},master_iceberg_scan,planning_engine);
        };
        lemo::ClusterQueryService service(bind,advertise,argv[3],execution_options,member_lease_ms,
            lower,consumption,[resolve,authorize](const std::vector<std::string> &names,const std::string &principal) {
                authorize(principal);std::vector<lemo::SourceBinding> bindings;
                for(const auto &name:names)bindings.push_back(lemo::source_binding(name,resolve(name,{},SourceAccess::Describe)));
                return bindings;
            },std::move(source_catalogs),
            [lower_duckdb,lower_with_scope,planning_runtime,authorize,internal_tables,catalog_tables,catalog_endpoint,internal_warehouse,transaction_cleanup,iceberg_metadata,metadata_writes,internal_target]
            (const lemo::StatementPlan &statement,uint32_t partitions,const std::string &principal,const std::string &operation,bool pg_receipt,const lemo::PlanningCheck &check_cancelled) {
                check_cancelled();authorize(principal);lemo::validate_statement(statement);
                const auto &target=*statement.insert_target;
                if (!iceberg_metadata && (pg_receipt || statement.cow_delete || !statement.rewrite_files.empty()))
                    throw lemo::ClusterQueryError("0A000", "client write operation requires managed Iceberg");
                if(!iceberg_metadata && (!statement.overwrite_partitions.empty() || statement.overwrite_scope))
                    throw lemo::ClusterQueryError("0A000","partition overwrite requires a managed Iceberg table");
                if(!iceberg_metadata && !internal_tables.count(target.source_name))throw lemo::ClusterQueryError("0A000","INSERT target is not a registered internal table");
                if (iceberg_metadata) {
                    lemo::MetadataClient client(*catalog_endpoint);
                    if (pg_receipt) {
                        lemo::wire::WriteReceiptResponse receipt;
                        require(receipt.ParseFromString(client.lookup_write_receipt(operation)),
                            "invalid metadata write receipt response");
                        if (receipt.state() != "unknown")
                            throw lemo::ClusterQueryError("23505", "write operation already registered");
                    }
                    const auto table = internal_target(target.source_name);
                    const auto catalog = client.describe_catalog_v2(table.catalog);
                    if (catalog.kind != "internal" || !catalog.catalog.managed)
                        throw lemo::ClusterQueryError("0A000", "INSERT target is not a managed internal catalog");
                    const auto description = client.describe_table_version(table, target.snapshot->metadata_uri);
                    const auto &base = description.table;
                    require(base.table_id == target.snapshot->table_id && base.revision == target.snapshot->catalog_revision &&
                            base.snapshot == target.snapshot->snapshot_id && base.schema == target.source_schema,
                            "fixed Iceberg INSERT target changed");
                    require(base.format == "iceberg" && base.ownership == "managed" &&
                            description.layout.specs.size() == 1 &&
                            description.layout.specs.front().spec_id == description.layout.default_spec_id,
                            "Iceberg INSERT requires a managed table with one partition specification");
                    uint32_t partition_source=0;
                    const auto &partition_fields=description.layout.specs.front().fields;
                    if(!partition_fields.empty()) {
                        require(partition_fields.size()==1 && partition_fields.front().transform=="identity" &&
                                partition_fields.front().source_id>0,"unsupported Iceberg INSERT partition layout");
                        partition_source=static_cast<uint32_t>(partition_fields.front().source_id);
                    }
                    if (!statement.overwrite_partitions.empty() &&
                        (!partition_source || std::none_of(base.schema.begin(), base.schema.end(), [&](const auto &field) {
                            return field.id == partition_source && field.type.kind == lemo::TypeKind::BigInt;
                        })))
                        throw lemo::ClusterQueryError("0A000","partition overwrite requires a BIGINT identity partition");
                    std::optional<lemo::MetadataPartitionValues> overwrite_values;
                    if (statement.overwrite_scope) {
                        const auto field = std::find_if(base.schema.begin(), base.schema.end(),
                            [&](const auto &column) { return column.id == partition_source; });
                        if (!partition_source || field == base.schema.end())
                            throw lemo::ClusterQueryError("0A000", "partition overwrite requires an identity partition");
                        overwrite_values = lemo::MetadataPartitionValues{partition_source,
                            lemo::bind_identity_partition_values(*statement.overwrite_scope, field->type, *planning_runtime)};
                        lemo::normalize_overwrite_values(*overwrite_values);
                    }
                    std::optional<lemo::MetadataIntegerEquality> delete_equality;
                    if (statement.cow_delete) {
                        if (partition_source) throw lemo::ClusterQueryError("0A000", "COW DELETE requires an unpartitioned table");
                        const auto *sources = lemo::bound_relations(statement.query);
                        require(sources && sources->size() == 1 &&
                            sources->front().definition.snapshot &&
                            sources->front().definition.snapshot->table_id == target.snapshot->table_id &&
                            sources->front().definition.snapshot->metadata_uri == target.snapshot->metadata_uri &&
                            sources->front().definition.snapshot->catalog_revision == target.snapshot->catalog_revision &&
                            sources->front().table == target.source_name, "DELETE source differs from the fixed target");
                        delete_equality = lemo::MetadataIntegerEquality{statement.cow_delete->field_id,statement.cow_delete->value};
                    }
                    if (statement.rewrite_partition && !partition_source)
                        throw lemo::ClusterQueryError("0A000", "file rewrite partition value must match the table layout");
                    const auto make_write = [table, base, operation, keys=statement.overwrite_partitions,overwrite_values,pg_receipt,delete_equality,
                        update=statement.cow_update,rewrite_files=statement.rewrite_files,rewrite_partition=statement.rewrite_partition](const std::string &query) {
                        lemo::MetadataWrite write{table,operation,query,base.table_id,base.metadata,!keys.empty() || overwrite_values.has_value(),base.schema_id,base.schema};
                        write.overwrite_values = overwrite_values;
                        write.pg_receipt = pg_receipt;
                        write.cow_delete = delete_equality;
                        write.cow_update = update;
                        write.rewrite_files = rewrite_files;
                        write.rewrite_partition = rewrite_partition;
                        if (!keys.empty()) write.overwrite_partitions = keys;
                        return write;
                    };
                    check_cancelled();
                    auto plan = lower_with_scope(statement.query, statement.rewrite_files.empty() ? partitions : 1,
                        principal, check_cancelled, delete_equality, statement.rewrite_files,false,PlanningEngine::DuckDB);
                    const auto lifecycle=plan.lifecycle;
                    try {
                    lemo::plan_table_output(plan, base.schema, statement.cow_update);
                    for(auto &stage:plan.stages)if(stage.table_output) {
                        stage.table_output->destination=base.location + "/data/" + operation;
                        stage.table_output->identity_partition_source=partition_source;
                        const auto *table_write_backend = lemo::get_environment("LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND");
                        const bool native_table_write = table_write_backend &&
                            std::string_view(table_write_backend) == "native";
                        if ((partition_source || native_table_write) && base.location.rfind("hdfs://", 0) == 0)
                            stage.table_output->upload_registry = catalog_endpoint->str();
                    }
                    check_cancelled();
                    return lemo::PreparedClusterWrite{std::move(plan),
                        [make_write,operation,catalog_endpoint,metadata_writes]
                        (const std::vector<lemo::ResultManifest> &selected,const std::string &query) {
                            const auto write = make_write(query);
                            uint64_t rows = 0;
                            for (const auto &manifest : selected) for(const auto &file:manifest.outputs) {
                                require(file.rows <= UINT64_MAX - rows, "INSERT row count overflow");
                                rows += file.rows;
                            }
                            try {
                                const auto committed = lemo::commit_metadata_output(*catalog_endpoint,metadata_writes,write,selected);
                                require(!write.cow_delete || committed.deleted_rows.has_value(), "missing DELETE row count");
                                return lemo::WriteResult{operation,committed.table_id,committed.metadata,
                                    committed.deleted_rows.value_or(rows),committed.revision};
                            } catch (const lemo::MetadataError &error) {
                                const auto state = error.code == lemo::MetadataErrorCode::Conflict ? "40001" :
                                    error.code == lemo::MetadataErrorCode::Unsupported ? "0A000" :
                                    write.is_partition_overwrite() && error.code == lemo::MetadataErrorCode::Validation ? "22023" : "08007";
                                throw lemo::ClusterQueryError(state, std::string(error.what()) + "; operation=" + operation +
                                    "; recovery=" + (metadata_writes / operation).string());
                            } catch (const std::exception &error) {
                                throw lemo::ClusterQueryError("08007", std::string(error.what()) + "; operation=" + operation +
                                    "; recovery=" + (metadata_writes / operation).string());
                            }
                        }, [make_write,operation,catalog_endpoint,metadata_writes](const std::string &query) {
                            const auto write = make_write(query);
                            try { lemo::prepare_metadata_output(*catalog_endpoint,metadata_writes,write); }
                            catch (const lemo::MetadataError &e) {
                                const auto state = !write.rewrite_files.empty() && e.code == lemo::MetadataErrorCode::Conflict
                                    ? "40001" : "08007";
                                throw lemo::ClusterQueryError(state,std::string(e.what()) +
                                    "; operation=" + operation + "; recovery=" + (metadata_writes/operation).string());
                            }
                            catch(const std::exception &e) {throw lemo::ClusterQueryError("08007",std::string(e.what()) +
                                "; operation=" + operation + "; recovery=" + (metadata_writes/operation).string());}
                        }, [make_write,catalog_endpoint](const lemo::TaskSpec &task,
                            const lemo::SchedulingWorker &worker, const lemo::ResultManifest *result,
                            const std::optional<lemo::SchedulingWorker> &previous, int timeout_ms,
                            const lemo::CancellationContext &cancelled) {
                            const auto &id = task.identity;
                            const auto write = make_write(id.query_id);
                            lemo::MetadataFile file{id.query_id,id.stage_id,id.task_id,id.attempt_id,
                                lemo::table_candidate_uri(*task.table_output,id),0,0,{}};
                            const auto identity = [](const lemo::SchedulingWorker &value) {
                                std::ostringstream encoded;
                                encoded << std::quoted(value.endpoint.str()) << ' '
                                        << std::quoted(value.incarnation) << ' ' << std::quoted(value.registration);
                                return encoded.str();
                            };
                            try {
                                const auto registered=identity(worker);
                                lemo::MetadataClient client(*catalog_endpoint);
                                if(task.table_output->identity_partition_source) {
                                    std::vector<lemo::MetadataFile> files;
                                    if(result)for(const auto &output:result->outputs)
                                        files.push_back({id.query_id,id.stage_id,id.task_id,id.attempt_id,
                                                         output.uri,output.rows,output.bytes,output.sha256});
                                    client.record_partition_attempt(write,file,registered,
                                        previous ? identity(*previous) : std::string{},files,timeout_ms,cancelled);
                                } else {
                                    if(result) {
                                        const auto &output=result->outputs.at(0);
                                        file.rows=output.rows;file.bytes=output.bytes;file.sha256=output.sha256;file.matched_rows=output.matched_rows;
                                    }
                                    client.record_write_attempt(write,file,registered,result!=nullptr,
                                        previous ? identity(*previous) : std::string{},timeout_ms,cancelled);
                                }
                            } catch (const lemo::MetadataError &error) {
                                if (error.code == lemo::MetadataErrorCode::Unknown ||
                                    error.code == lemo::MetadataErrorCode::IO)
                                    throw lemo::NetworkError(error.what());
                                throw;
                            }
                        }, [make_write,catalog_endpoint](const std::string &query) {
                            const auto write = make_write(query);
                            lemo::MetadataClient client(*catalog_endpoint);
                            try {
                                client.abort(write, 1000);
                                return;
                            } catch (const lemo::NetworkError &) {
                                // Retry the original immutable operation after an unknown response.
                            } catch (const lemo::MetadataError &error) {
                                if (error.code != lemo::MetadataErrorCode::Unknown) throw;
                            }
                            client.abort(write, 1000);
                        }};
                    } catch(...) {if(lifecycle)try {lifecycle->finish(false);}catch(...) {}throw;}
                }
                lemo::CatalogClient catalog(*catalog_endpoint);
                check_cancelled();
                const auto base=catalog.load(catalog_tables.at(target.source_name),target.snapshot->catalog_revision);
                require(base.table_id==target.snapshot->table_id && base.metadata_uri==target.snapshot->metadata_uri &&
                        base.schema==target.source_schema && base.revision==target.snapshot->snapshot_id,"fixed INSERT target changed");
                check_cancelled();
                lemo::InternalTableFormat{}.plan(base,lemo::LocalFileIO{});
                check_cancelled();
                auto plan=lower_duckdb(statement.query,partitions,principal,check_cancelled);
                check_cancelled();
                lemo::plan_table_output(plan,base.schema);
                return lemo::PreparedClusterWrite{std::move(plan),
                    [base,operation,catalog_endpoint,internal_warehouse,transaction_cleanup](const std::vector<lemo::ResultManifest> &selected,const std::string &query) {
                        lemo::CatalogClient client(*catalog_endpoint);lemo::InternalTransaction tx(client,internal_warehouse);
                        lemo::InternalWrite write{operation,query,lemo::InternalWriteMode::Append,base,{}};
                        uint64_t rows=0;
                        for(const auto &m:selected){
                            require(m.outputs.size()==1,"internal INSERT requires one terminal file per Task");const auto &f=m.outputs.front();
                            require(f.rows<=UINT64_MAX-rows,"INSERT row count overflow");rows+=f.rows;
                            const auto digest=lemo::fingerprint_local_file(f.path);require(digest.bytes==f.bytes,"INSERT output changed");
                            write.selected.push_back({m.identity,{f.path.string(),f.rows,digest}});
                        }
                        try {
                            tx.prepare_for_commit(write);
                            lemo::CatalogSnapshot committed;
                            try {committed=tx.commit(operation);}
                            catch(const lemo::NetworkError &){committed=tx.commit(operation);}
                            return lemo::WriteResult{operation,committed.table_id,committed.metadata_uri,rows,committed.revision};
                        } catch(const lemo::CatalogConflict &e){transaction_cleanup->wake();throw lemo::ClusterQueryError("40001",std::string(e.what())+"; operation="+operation);}
                        catch(const std::exception &e){transaction_cleanup->wake();throw lemo::ClusterQueryError("08007",std::string("internal INSERT not confirmed; operation=")+operation+"; "+e.what());}
                    }};
            },[planning_runtime,fixed_sources](const lemo::NativeAnalysisRequest &request,const std::string &principal) {
                return lemo::analyze_native_query(request,fixed_sources(request.query,principal,SourceAccess::Describe),planning_runtime);
            },[authorize,internal_target,managed_target,catalog_endpoint,iceberg_metadata](const std::string &bytes) {
                lemo::wire::SchemaControlRequest request;require(request.ParseFromString(bytes),"invalid DDL request");authorize(request.principal());
                if(!iceberg_metadata || !catalog_endpoint)throw lemo::ClusterQueryError("0A000","DDL requires Iceberg metadata service");
                const bool drop_recovery=request.drop_table() && (request.action()=="recover" || request.action()=="ack");
                if(request.action()!="list" && !drop_recovery) {
                    if(request.has_create() && !managed_target(request.source()))
                        throw lemo::ClusterQueryError("0A000","CREATE requires a configured managed namespace");
                    auto table=internal_target(request.source());
                    request.mutable_table()->set_catalog(table.catalog);request.mutable_table()->set_ns(table.ns);request.mutable_table()->set_name(table.name);
                }
                try {
                    auto bytes=lemo::MetadataClient(*catalog_endpoint).schema_control(request.SerializeAsString());
                    lemo::wire::SchemaControlResponse response;require(response.ParseFromString(bytes),"invalid metadata DDL response");
                    for(const auto &item:response.items()) {
                        if(request.action()=="list" || (item.has_drop() && drop_recovery))continue;
                        auto table=internal_target(item.source());const auto &fixed=item.base().table();
                        if(table.catalog!=fixed.catalog() || table.ns!=fixed.ns() || table.name!=fixed.name())throw lemo::ClusterQueryError("40001","DDL source target changed");
                    }
                    return bytes;
                }catch(const lemo::MetadataError &error) {
                    const auto state=error.code==lemo::MetadataErrorCode::Conflict?"40001":error.code==lemo::MetadataErrorCode::Unsupported?"0A000":error.code==lemo::MetadataErrorCode::Validation?"22023":"08007";
                    throw lemo::ClusterQueryError(state,std::string(error.what())+"; operation="+request.operation());
                }
            },[authorize,catalog_endpoint,iceberg_metadata](const std::string &operation,const std::string &principal) {
                authorize(principal);
                if (!iceberg_metadata || !catalog_endpoint)
                    throw lemo::ClusterQueryError("0A000", "write receipt lookup requires managed Iceberg");
                return lemo::MetadataClient(*catalog_endpoint).lookup_write_receipt(operation);
            },[lower_with_scope,master_iceberg_scan,planning_engine](const lemo::NativeQuery &query,uint32_t partitions,
                    const std::string &principal,const lemo::PlanningCheck &check,lemo::PlanningJobExecutor &jobs) {
                return lower_with_scope(query,partitions,principal,check,std::nullopt,{},master_iceberg_scan,planning_engine,&jobs);
            });
        struct StopReads {std::shared_ptr<lemo::MetadataReadManager> manager;~StopReads(){if(manager)manager->stop();}} stop_reads{read_manager};
        if(read_manager)read_manager->activate([&service](const lemo::SchedulingWorker &worker,const std::string &query,std::function<void()> closed) {
            service.watch_query_drain(worker,query,std::move(closed));
        });
        std::optional<AutoRewriteScheduler> rewrite_scheduler;
        if (iceberg_metadata)
            rewrite_scheduler.emplace(std::move(auto_rewrite),discover_rewrites,internal_target,
                *catalog_endpoint,service,argv[3],read_manager);
        lemo::write_log_line(std::cout,"coordinator="+service.endpoint().str(),true);
        wait_for_stop(); return true;
    }
    if (command=="worker" || command=="join-worker") {
        require(argc>=5 && (argc-5)%2==0,"worker MASTER HOST:PORT ROOT [--worker-advertise-host HOST] [--worker-heartbeat-interval-ms MS]");
        const auto bind=bind_endpoint(argv[3]);std::string advertise=bind.host;int heartbeat_ms=10000;
        ParameterSpellings spellings("worker");
        for (int i=5;i<argc;i+=2) {
            const std::string option=spellings.parse(argv[i]),value=argv[i+1];
            if (option=="--advertise-host") advertise=value;
            else if (option=="--heartbeat-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),heartbeat_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && heartbeat_ms>=50 && heartbeat_ms<=60000,"heartbeat must be 50..60000 ms");
            } else throw std::invalid_argument("unknown Worker membership option");
        }
        auto worker = std::make_unique<lemo::WorkerServer>(bind,advertise,argv[4]);
        worker->set_upload_registrar([](const auto &table,const auto &worker_identity,const auto &manifest, const std::string &path, uint64_t file_id) {
            const auto &id=manifest.identity;
            try {
                lemo::MetadataClient client(lemo::Endpoint::parse(table.upload_registry));
                const auto root=lemo::table_candidate_uri(table,id);
                if(file_id) {
                    client.bind_attempt_upload_inode(root,worker_identity,path,file_id);
                    return;
                }
                std::vector<lemo::MetadataFile> files;
                for(const auto &file:manifest.outputs)
                    files.push_back({id.query_id,id.stage_id,id.task_id,id.attempt_id,file.uri,file.rows,file.bytes,file.sha256});
                client.register_attempt_uploads(root,worker_identity,files);
            } catch(const lemo::MetadataError &error) {
                if(error.code==lemo::MetadataErrorCode::Unknown || error.code==lemo::MetadataErrorCode::IO)
                    throw lemo::NetworkError(error.what());
                throw;
            }
        });

        worker->set_cluster_registration(""); worker->start();
        lemo::WorkerRegistration registration(lemo::Endpoint::parse(argv[2]),*worker,heartbeat_ms);
        lemo::write_log_line(std::cout,"worker="+worker->endpoint().str()+" id="+worker->worker_id()+" incarnation="+worker->incarnation(),true);
        wait_for_stop(); return true;
    }
    if (command.rfind("cluster-",0)!=0) return false;
    require(argc>=3,"missing Coordinator endpoint"); const auto coordinator=lemo::Endpoint::parse(argv[2]);
    if (command=="cluster-diagnostics") {
        require(argc==3,"cluster-diagnostics COORDINATOR"); std::cout<<lemo::ClusterClient(coordinator,3000).diagnostics()<<'\n';
    } else if (command=="cluster-members") {
        require(argc==3,"cluster-members COORDINATOR");
        auto value=lemo::ClusterClient(coordinator,3000).call<lemo::wire::MembersResponse>(lemo::wire::Empty{},&lemo::wire::Cluster::Stub::Members);
        std::cout<<"LEMO_MEMBERS 1 "<<value.members_size();
        for(const auto &m:value.members())std::cout<<'\n'<<qtext(m.worker_id())<<' '<<qtext(m.incarnation())<<' '<<qtext(m.registration())<<' '
            <<qtext(m.endpoint().host()+":"+std::to_string(m.endpoint().port()))<<' '<<m.state()<<' '<<m.slots()<<' '<<m.threads()<<' '<<m.memory_bytes()<<' '<<m.reserved()<<' '<<m.occupied();
        std::cout<<'\n';
    } else if (command=="cluster-drain" || command=="cluster-resume" || command=="cluster-cancel" || command=="cluster-release") {
        require(argc==4,"expected endpoint and ID");
        lemo::ClusterClient client(coordinator,3000);
        if(command=="cluster-drain" || command=="cluster-resume") {
            lemo::wire::DrainWorkerRequest request;request.set_worker_id(argv[3]);request.set_enabled(command=="cluster-drain");
            std::cout<<client.call<lemo::wire::Ack>(request,&lemo::wire::Cluster::Stub::DrainWorker).state()<<'\n';
        } else if(command=="cluster-release"){client.release_query(argv[3]);std::cout<<"released\n";}
        else std::cout<<(client.cancel_query(argv[3])?"accepted":"terminal")<<'\n';
    } else if (command=="cluster-status") {
        require(argc==4,"cluster-status COORDINATOR QUERY_ID"); auto value=status(coordinator,argv[3]);std::cout<<"LEMO_QUERY 1 "<<value.state<<' '<<qtext(value.detail)<<' '<<qtext(value.key)<<' '<<value.bytes<<' '<<qtext(value.sha256)<<'\n';
    } else if (command=="cluster-result") {
        require(argc==5,"cluster-result COORDINATOR QUERY_ID NEW_FILE"); download(coordinator,status(coordinator,argv[3]),argv[4]);
    } else if (command=="cluster-rewrite-files") {
        require(argc >= 8, "cluster-rewrite-files MASTER PRINCIPAL SOURCE OPERATION --preview FILE or [--partition BIGINT] FILE FILE [FILE ...]");
        lemo::ClusterClient client(coordinator, 3000);
        lemo::StatementPlan rewrite;
        const std::string mode = argv[6];
        if (mode == "--preview") {
            require(argc == 8 && fs::is_regular_file(argv[7]) && fs::file_size(argv[7]) <= 512 * 1024,
                "rewrite requires one bounded preview file");
            std::ifstream in(argv[7]);
            const auto preview = lemo::metadata_rewrite_preview(in);
            in >> std::ws;
            require(in.eof() && !preview.files.empty(), "preview has no eligible group or contains trailing data");
            rewrite = preview_statement(argv[4],preview);
        } else {
            const int first_file = mode == "--partition" ? 8 : 6;
            require(argc >= first_file + 2 && argc <= first_file + 32, "rewrite requires 2 to 32 files");
            if (mode == "--partition") {
                const std::string value = argv[7];
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), rewrite.rewrite_partition.emplace());
                require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid BIGINT partition value");
            }
            rewrite.insert_target = client.read_context(argv[3], {argv[4]}).at(0);
            rewrite.rewrite_files.assign(argv + first_file, argv + argc);
            rewrite.query = lemo::rewrite_files_query(*rewrite.insert_target);
        }
        const auto id = client.submit_write(argv[5], 1, argv[3], rewrite);
        std::cout << "accepted query_id=" << id << std::endl;
        try {
            while (true) {
                const auto status = client.wait_query(id, 1000);
                if (status.state == "succeeded") break;
                if (status.state == "failed" || status.state == "cancelled")
                    throw std::runtime_error(status.sqlstate + ": " + status.message);
            }
            const auto result = client.write_result(id);
            std::cout << "committed metadata=" << result.metadata << " rows=" << result.rows << '\n';
        } catch (...) {
            try { client.release_query(id); } catch (...) {}
            throw;
        }
        client.release_query(id);
    } else if (command=="cluster-submit" || command=="cluster-sql") {
        const int first_option=command=="cluster-sql"?4:3;
        require(argc>=first_option+4 && (argc-first_option)%2==0,"cluster-submit COORDINATOR --query-native-plan-file FILE --query-principal ROLE [--query-partitions N]; cluster-sql COORDINATOR NEW_JOB --query-native-plan-file FILE --query-principal ROLE");
        std::string principal; fs::path bound_path; uint32_t partitions=2;
        ParameterSpellings spellings("submit");
        for (int i=first_option;i<argc;i+=2) {
            const std::string key=spellings.parse(argv[i]),value=argv[i+1];
            if(key=="--native-query" && bound_path.empty()) bound_path=value;
            else if(key=="--principal" && principal.empty()) principal=value;
            else if (key=="--partitions") {
                const auto p=std::from_chars(value.data(),value.data()+value.size(),partitions);
                require(p.ec==std::errc{} && p.ptr==value.data()+value.size() && partitions>0 && partitions<=10000,"invalid partitions");
            } else throw std::invalid_argument("unknown query option");
        }
        require(!bound_path.empty() && !principal.empty(),"native query and principal required");
        const auto query=lemo::read_native_query(bound_path);
        fs::path destination;
        if (command=="cluster-sql") {
            const auto job=fs::absolute(argv[3]); require(fs::create_directory(job),"job directory already exists");
            destination=job/"result.parquet";
        }
        lemo::ClusterClient client(coordinator,3000);
        const auto id=client.submit_plan(partitions,principal,query);
        std::cout<<"accepted query_id="<<id<<std::endl;
        if (command=="cluster-sql") {
            while (true) {
                const auto current=client.wait_query(id,1000);
                if (current.state=="succeeded") { download(coordinator,status(coordinator,id),destination); break; }
                if (current.state=="failed" || current.state=="cancelled") throw std::runtime_error(current.state+": "+current.message);
            }
        }
    } else return false;
    return true;
}
