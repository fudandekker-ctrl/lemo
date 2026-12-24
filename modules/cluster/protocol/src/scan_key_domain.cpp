#include "lemo/protocol/remote_task.hpp"
#include "lemo/common/wire_text.hpp"
#include <set>
#include <sstream>

namespace lemo {
namespace {
using wire_text::require;
bool integer_key(StorageTypeId kind) {
    return kind == StorageTypeId::TinyInt || kind == StorageTypeId::SmallInt ||
        kind == StorageTypeId::Integer || kind == StorageTypeId::BigInt;
}
void validate(const std::vector<ScanKeyDomain> &domains) {
    require(domains.size() <= 16, "too many scan key domains");
    for (const auto &domain : domains) {
        require(!domain.schema.empty() && domain.schema.size() <= 256 && domain.key_column < domain.schema.size(),
            "invalid scan key schema/column");
        validate_table_storage_schema(domain.schema);
        require(integer_key(domain.schema[domain.key_column].type.kind), "unsupported scan key type");
        require(!domain.blocks.empty() && domain.blocks.size() <= 64, "invalid scan key domain coverage");
        uint64_t bytes = 0;
        std::set<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>> coordinates;
        std::optional<uint32_t> stage, port;
        for (const auto &block : domain.blocks) {
            (void)remote_task_key(block.producer);
            require(!block.incarnation.empty() && block.incarnation.size() <= 256, "invalid scan key incarnation");
            require(block.sha256.size() == 64 && block.sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
                "invalid scan key digest");
            if (!stage) { stage = block.producer.stage_id; port = block.port; }
            require(*stage == block.producer.stage_id && *port == block.port, "mixed scan key producer domain");
            require(coordinates.emplace(block.producer.stage_id,block.producer.task_id,block.port,block.partition).second,
                "duplicate scan key block");
            if (block.empty) {
                require(!block.file.bytes && block.file.key.empty() && !block.file.owner.port &&
                    !block.file.fallback.port && block.file.fallback_key.empty() && block.file.origin==InputOrigin::Unknown,
                    "empty scan key block has payload");
            } else {
                require(block.file.origin == InputOrigin::ExchangeOutput && block.file.owner.port &&
                    wire_text::valid_key(block.file.key) && block.file.bytes, "invalid scan key file");
                require(block.file.fallback_key.empty() ||
                    (block.file.fallback.port && wire_text::valid_key(block.file.fallback_key)), "invalid scan key fallback");
                require(block.file.bytes <= 1024*1024 - bytes, "scan key domain exceeds preparation budget");
                bytes += block.file.bytes;
            }
        }
    }
}
}
void validate_scan_key_domains(const std::vector<ScanKeyDomain> &domains, const TaskSpec &spec) {
    validate(domains);
    const auto *fragment = task_native_fragment(spec);
    for (const auto &domain : domains) {
        require(fragment && !spec.table_output, "scan key preparation requires a read-only native Task");
        const auto source = std::find_if(fragment->sources.begin(),fragment->sources.end(),
            [&](const auto &value) { return value.port == domain.target_port; });
        require(source != fragment->sources.end() && domain.target_column < source->schema.size(), "unknown scan key target");
        require(source->schema[domain.target_column].type == domain.schema[domain.key_column].type,
            "scan key comparison type mismatch");
        for (const auto &block : domain.blocks) require(block.producer.query_id == spec.identity.query_id &&
            block.producer.stage_id != spec.identity.stage_id, "scan key producer identity mismatch");
    }
}
std::string encode_scan_key_domains(const std::vector<ScanKeyDomain> &domains) {
    if (domains.empty()) return {};
    validate(domains);
    std::ostringstream out;
    out << "SCAN_KEYS 1 " << domains.size() << '\n';
    for (const auto &domain : domains) {
        out << domain.target_port << ' ' << domain.target_column << ' ' << domain.key_column << ' ' << domain.schema.size() << '\n';
        for (const auto &field : domain.schema) out << field.id << ' ' << std::quoted(field.name) << ' '
            << unsigned(field.type.kind) << ' ' << field.type.precision << ' ' << field.type.scale
            << storage_type_suffix(field.type) << ' ' << field.nullable << '\n';
        out << domain.blocks.size() << '\n';
        for (const auto &b : domain.blocks) out << std::quoted(b.producer.query_id) << ' ' << b.producer.stage_id << ' '
            << b.producer.task_id << ' ' << b.producer.attempt_id << ' ' << std::quoted(b.incarnation) << ' '
            << b.port << ' ' << b.partition << ' ' << b.empty << ' ' << std::quoted(b.file.owner.str()) << ' '
            << std::quoted(b.file.key) << ' ' << b.file.bytes << ' ' << std::quoted(b.file.fallback_key.empty()?"":b.file.fallback.str()) << ' '
            << std::quoted(b.file.fallback_key) << ' ' << std::quoted(b.sha256) << '\n';
    }
    const auto result = out.str();
    require(result.size() <= 1024*1024, "scan key envelope exceeds budget");
    return result;
}
std::vector<ScanKeyDomain> decode_scan_key_domains(const std::string &text) {
    using namespace wire_text;
    if (text.empty()) return {};
    require(text.size() <= 1024*1024, "scan key envelope exceeds budget");
    std::istringstream in(text);
    std::string magic, version;
    require(bool(in >> magic >> version) && magic == "SCAN_KEYS" && version == "1", "unsupported scan key envelope");
    const auto number = [&](uint64_t max) { std::string value; require(bool(in >> value), "missing scan key field"); return integer(value,max); };
    std::vector<ScanKeyDomain> result;
    for (uint64_t n = number(16); n; --n) {
        ScanKeyDomain domain;
        domain.target_port=number(UINT32_MAX);domain.target_column=number(UINT32_MAX);domain.key_column=number(UINT32_MAX);
        for (uint64_t c=number(256);c;--c) {
            StorageField f;f.id=number(UINT32_MAX);f.name=quoted(in);f.type.kind=static_cast<StorageTypeId>(number(unsigned(StorageTypeId::InternalList)));
            f.type.precision=number(38);f.type.scale=number(38);read_storage_type_suffix(in,f.type);f.nullable=number(1);domain.schema.push_back(std::move(f));
        }
        for (uint64_t b=number(64);b;--b) {
            ScanKeyBlock block;block.producer.query_id=quoted(in);block.producer.stage_id=number(UINT32_MAX);
            block.producer.task_id=number(UINT32_MAX);block.producer.attempt_id=number(UINT32_MAX);block.incarnation=quoted(in);
            block.port=number(UINT32_MAX);block.partition=number(UINT32_MAX);block.empty=number(1);
            const auto owner=quoted(in);block.file.key=quoted(in);block.file.bytes=number(UINT64_MAX);
            const auto fallback=quoted(in);block.file.fallback_key=quoted(in);block.sha256=quoted(in);
            if (!block.empty) { block.file.owner=Endpoint::parse(owner);block.file.origin=InputOrigin::ExchangeOutput; }
            if (!fallback.empty()) block.file.fallback=Endpoint::parse(fallback);
            domain.blocks.push_back(std::move(block));
        }
        result.push_back(std::move(domain));
    }
    finish(in);validate(result);return result;
}
} // namespace lemo
