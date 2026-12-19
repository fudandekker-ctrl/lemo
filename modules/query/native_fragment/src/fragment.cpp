#include "fragment_internal.hpp"
#include "task_internal.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/binder.hpp>
#include <stdexcept>

namespace lemo {
namespace d = duckdb;
using namespace native_fragment_detail;
namespace native_fragment_detail {
void PayloadSource::Serialize(d::Serializer &s) const {
        s.WriteProperty(100,"port",value.port);s.WriteProperty(101,"identity",value.identity);
        s.WriteProperty(102,"names",d::vector<d::string>(value.names.begin(),value.names.end()));
        s.WriteProperty(103,"types",d::vector<d::LogicalType>(value.types.begin(),value.types.end()));
    }

PayloadSource PayloadSource::Deserialize(d::Deserializer &s) {
        PayloadSource result;auto &v=result.value;v.port=s.ReadProperty<uint32_t>(100,"port");
        v.identity=s.ReadProperty<d::string>(101,"identity");
        auto names=s.ReadProperty<d::vector<d::string>>(102,"names");v.names.assign(names.begin(),names.end());
        auto types=s.ReadProperty<d::vector<d::LogicalType>>(103,"types");v.types.assign(types.begin(),types.end());
        validate_source(v);return result;
    }

void Payload::Serialize(d::Serializer &s) const {
        s.WriteProperty(100,"version",uint32_t(2));s.WriteProperty(101,"sources",sources);
        s.WriteProperty(102,"outputs",outputs);s.WriteProperty(103,"plan",plan);
        s.WriteProperty(104,"environment",environment);
    }

Payload Payload::Deserialize(d::Deserializer &s) {
        require(s.ReadProperty<uint32_t>(100,"version")==2,"native I/O layout version mismatch");
        Payload result;result.sources=s.ReadProperty<d::vector<PayloadSource>>(101,"sources");
        result.outputs=s.ReadProperty<d::vector<d::LogicalType>>(102,"outputs");
        result.plan=s.ReadProperty<d::string>(103,"plan");
        result.environment=s.ReadProperty<d::string>(104,"environment");return result;
    }
}
namespace native_fragment_detail {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
}

namespace native_fragment_detail {
void check_version() {
    require(std::string(d::DuckDB::LibraryVersion()) == "v2.0.0", "native planning requires DuckDB v2.0.0");
}
}

namespace native_fragment_detail {
void validate_source(const NativeFragmentSource &source) {
    require(source.port && !source.identity.empty(), "native source requires port and fixed identity");
    require(!source.types.empty() && source.types.size() == source.names.size() && source.types.size() <= 10000,
        "native source schema width mismatch");
    std::set<std::string> names;
    for (const auto &name : source.names)
        require(!name.empty() && names.insert(name).second, "native source names must be unique and nonempty");
}
}

namespace native_fragment_detail {
bool same_types(const std::vector<d::LogicalType> &left, const std::vector<d::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
}

namespace native_fragment_detail {
void check_source(const NativeFragmentSource &actual, const NativeFragmentSource &expected) {
    require(actual.port == expected.port && actual.identity == expected.identity,
        ("native fragment source identity mismatch: "+std::to_string(actual.port)+":"+actual.identity+" versus "+std::to_string(expected.port)+":"+expected.identity).c_str());
    require(actual.names == expected.names && same_types(actual.types, expected.types),
        "native fragment source schema mismatch");
}
}

static NativeFragmentLayout decode_layout(d::Connection &connection, const std::string &bytes,
        std::optional<std::string> *reusable_environment) {
    require(!bytes.empty() && bytes.size()<=max_payload,"native I/O payload size limit");
    d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(bytes.data())),bytes.size());
    d::BinaryDeserializer decoder(stream);decoder.Begin();auto payload=Payload::Deserialize(decoder);decoder.End();
    require(stream.GetPosition()==bytes.size(),"trailing native fragment payload");
    require(payload.sources.size()<=128 && !payload.outputs.empty() && payload.outputs.size()<=10000 && !payload.plan.empty(),"invalid native I/O layout");
    adopt_native_binding_environment(connection,payload.environment);
    NativeFragmentLayout result;result.outputs.assign(payload.outputs.begin(),payload.outputs.end());result.plan=std::move(payload.plan);
    // DuckDB 2.0 BindLogicalType only resolves UNBOUND, including nested types.
    // Such types may depend on the catalog at each binding point. Keep the
    // original decode and binding path for the entire layout in that case.
    auto binder = d::Binder::CreateBinder(*connection.context);
    const auto bind = [&](d::LogicalType &type) {
        if (!d::TypeVisitor::Contains(type, d::LogicalTypeId::UNBOUND)) return;
        reusable_environment = nullptr;
        binder->BindLogicalType(type);
    };
    for (auto &source : payload.sources) {
        for (auto &type : source.value.types) bind(type);
        result.sources.push_back(std::move(source.value));
    }
    for (auto &type : result.outputs) bind(type);
    if (reusable_environment) reusable_environment->emplace(std::move(payload.environment));
    return result;
}

NativeFragmentLayout native_fragment_layout(d::Connection &connection, const std::string &bytes) {
    return decode_layout(connection, bytes, nullptr);
}

NativeFragmentLayout &native_task_detail::TaskFragmentReader::read_layout() {
    if (environment_) {
        adopt_native_binding_environment(connection_, *environment_);
        // Binder construction also enforces the current expression depth limit.
        (void)d::Binder::CreateBinder(*connection_.context);
    } else {
        layout_ = decode_layout(connection_, task_.payload, &environment_);
    }
    return layout_;
}

namespace native_fragment_detail {
void require_engine_version() { check_version(); }
}

} // namespace lemo
