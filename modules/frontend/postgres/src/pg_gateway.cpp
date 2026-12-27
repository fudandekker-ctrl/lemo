#include "lemo/common/query_partitions.h"
#include "pg_session.hpp"
#include "pg_projection.hpp"

namespace lemo {
namespace {
using namespace pg_detail;
struct Context {std::vector<std::string> bindings;};

}
} // namespace lemo
extern "C" {
int lemo_pg_new_identity(char *out,uint32_t capacity,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{auto id=lemo::token();lemo::require(out && id.size()<capacity,"identity buffer too small");std::memcpy(out,id.c_str(),id.size()+1);return out;})?1:0;
}
void *lemo_pg_projection(const char *endpoint,const char *key,const char *previous,const char *revision,
                         const char *snapshot,LemoPgError *error) {
    return lemo::guard(error,[&]() -> void * {
        using Projection = lemo::wire::FrontendProjection;
        Projection request;
        request.set_previous(previous);
        request.set_revision(revision);
        if (snapshot) {
            request.set_action(Projection::STAGE);
            request.set_sealed_catalog(lemo::pg_detail::ProjectionEnvelope(key).seal(revision, snapshot));
        } else if (*revision) request.set_action(Projection::PUBLISH);
        return new lemo::RpcHandle(endpoint,[request=std::move(request),path=std::string(key)](lemo::ClusterClient &client) {
            Projection result;
            for (int attempt = 0; ; ++attempt) {
                try {
                    result = client.call<Projection>(request, &lemo::wire::Cluster::Stub::ProjectFrontend);
                    break;
                } catch (const lemo::NetworkError &) {
                    // Reconnect after a Catalog restart. Never change version,
                    // repeat the original SQL or retry a revision conflict.
                    if (attempt >= 2) throw;
                    std::this_thread::sleep_for(std::chrono::milliseconds(100 << attempt));
                }
            }
            if (request.action()!=Projection::LOAD || result.revision().empty()) return std::string{};
            return result.revision() + lemo::pg_detail::ProjectionEnvelope(path.c_str()).open(
                result.revision(),result.sealed_catalog());
        });
    });
}
void *lemo_pg_ddl_start(const char *endpoint,const char *principal,const char *source,const char *action,
    const char *origin,const char *mapping,const char *operation,const char *table_id,
    const char *column,uint32_t type,uint32_t precision,uint32_t scale,int drop_table,uint32_t namespace_identity,uint32_t owner_identity,const LemoPgField *columns,uint32_t count,uint32_t partition_source,int partition_day,const LemoPgPartitionField *partition_fields,uint32_t partition_count,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::wire::SchemaControlRequest request;
        lemo::require(endpoint && principal && source && action && origin && mapping && operation && table_id && column,"invalid DDL arguments");
        for(const auto *value:{principal,source,action,origin,mapping,operation,table_id,column})lemo::require(std::strlen(value)<=16384,"DDL argument too large");
        request.set_principal(principal);request.set_source(source);request.set_action(action);request.set_origin(origin);request.set_mapping(mapping);request.set_operation(operation);request.set_table_id(table_id);request.set_column_name(column);request.set_drop_table(drop_table!=0);
        request.mutable_column_type()->set_kind(static_cast<lemo::wire::TypeKindValue>(type));
        request.mutable_column_type()->set_precision(precision);request.mutable_column_type()->set_scale(scale);
        if(namespace_identity) {
            lemo::require(count<=1000 && (!count || columns),"invalid CREATE columns");
            request.mutable_create()->set_namespace_identity(namespace_identity);
            request.mutable_create()->set_owner_identity(owner_identity);
            if (partition_count) {
                lemo::require(partition_fields && partition_count <= count, "invalid CREATE partition fields");
                for (size_t i = 0; i < partition_count; ++i) {
                    auto *field = request.mutable_create()->add_partition_fields();
                    field->set_source_id(partition_fields[i].source_id);
                    field->set_day(partition_fields[i].day != 0);
                }
            } else if (partition_day)
                request.mutable_create()->set_day_partition_source(partition_source);
            else
                request.mutable_create()->set_identity_partition_source(partition_source);
            for(uint32_t i=0;i<count;++i) {
                const auto &column=columns[i];
                auto *field=request.mutable_create()->add_columns();
                field->set_id(column.id);
                field->set_name(column.name);
                field->set_nullable(column.nullable!=0);
                field->mutable_type()->set_kind(static_cast<lemo::wire::TypeKindValue>(column.type));
                field->mutable_type()->set_precision(column.precision);
                field->mutable_type()->set_scale(column.scale);
            }
        }
        return new lemo::RpcHandle(endpoint,[request=std::move(request)](lemo::ClusterClient &client){
            lemo::wire::SchemaControlResponse result;
            try {result=client.call<lemo::wire::SchemaControlResponse>(request,&lemo::wire::Cluster::Stub::SchemaControl);}
            catch(const lemo::RpcStatusError &e){if(e.status.error_code()==grpc::StatusCode::UNIMPLEMENTED)throw lemo::GatewayError("0A000","SQL Schema control unavailable");throw;}
            if(result.has_error())throw lemo::GatewayError(result.error().sqlstate(),result.error().message());
            lemo::require(result.ByteSizeLong()<=1024*1024 && result.items_size()<=1000,"DDL response too large");return result.SerializeAsString();
        });
    });
}
void *lemo_pg_ddl_reply(void *rpc,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{auto reply=std::make_unique<lemo::wire::SchemaControlResponse>();lemo::require(rpc && reply->ParseFromString(static_cast<lemo::RpcHandle *>(rpc)->response),"invalid DDL reply");return reply.release();});
}
uint32_t lemo_pg_ddl_count(const void *reply) {return reply?static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items_size():0;}
const char *lemo_pg_ddl_text(const void *reply,uint32_t index,uint32_t field) {
    if(!reply || index>=lemo_pg_ddl_count(reply))return "";
    const auto &item=static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index);
    if(field==5)return item.create_owner().c_str();
    if(field==4)return item.has_drop()?item.drop().table_id().c_str():item.create_namespace_identity()?item.base().table_id().c_str():"";
    return field==0?item.operation().c_str():field==1?item.mapping().c_str():field==2?item.source().c_str():item.state().c_str();
}
uint32_t lemo_pg_ddl_create_namespace(const void *reply,uint32_t index) {
    if(!reply || index>=lemo_pg_ddl_count(reply))return 0;
    return static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index).create_namespace_identity();
}
uint32_t lemo_pg_ddl_create_owner(const void *reply,uint32_t index) {
    if(!reply || index>=lemo_pg_ddl_count(reply))return 0;
    return static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index).create_owner_identity();
}
int lemo_pg_ddl_create_superseded(const void *reply,uint32_t index) {
    return reply && index<lemo_pg_ddl_count(reply) &&
        static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index).create_superseded();
}
void *lemo_pg_ddl_binding(const void *reply,uint32_t index,int result,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(reply && index<lemo_pg_ddl_count(reply),"missing DDL binding");const auto &item=static_cast<const lemo::wire::SchemaControlResponse *>(reply)->items(index);const auto &read=result?item.result():item.base();
        lemo::wire::SourceBinding binding;binding.set_source_name(item.source());for(const auto &field:read.schema())*binding.add_source_schema()=field;
        auto *snapshot=binding.mutable_snapshot();snapshot->set_table_id(read.table_id());snapshot->set_catalog_revision(read.revision());snapshot->set_metadata_uri(read.metadata());snapshot->set_snapshot_id(read.snapshot());
        auto owned=std::make_unique<lemo::PlanHandle>();owned->binding=lemo::protobuf::from_wire(binding);owned->schema=owned->binding->source_schema;return owned.release();
    });
}
void lemo_pg_ddl_free(void *reply) {delete static_cast<lemo::wire::SchemaControlResponse *>(reply);}
void *lemo_pg_read_context_start(const char *endpoint,const char *principal,
                                   const char *const *sources,uint32_t count,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && principal && *principal && std::strlen(principal)<=256 &&
                        sources && count>=1 && count<=129,"invalid read context input");
        std::vector<std::string> names;
        for(uint32_t i=0;i<count;++i){
            lemo::require(sources[i] && *sources[i] && std::strlen(sources[i])<=256,"invalid read context source");
            names.emplace_back(sources[i]);
        }
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),names=std::move(names)](lemo::ClusterClient &client) {
            std::vector<std::string> bindings;
            for(const auto &binding:client.read_context(principal,names))bindings.push_back(lemo::encode_source_binding(binding));
            return lemo::encode_read_context(bindings); // Local C ABI, never an RPC payload.
        });
    });
}
void *lemo_pg_explain_start(const char *endpoint,const char *wire,const char *principal,
                              uint32_t partitions,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && wire && principal && *principal && std::strlen(principal)<=256 &&
            std::strlen(wire)<=512*1024 && lemo::valid_query_partitions(partitions),"invalid plan explanation input");
        const auto statement=lemo::decode_statement(wire);
        const auto query=lemo::encode_native_query(statement.query);
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),wire=query,partitions](lemo::ClusterClient &client) {
            return client.explain_plan(principal,partitions,wire);
        },true);
    });
}
uint64_t lemo_pg_startup_clock_ns(void) {
    if(!lemo_query_trace_enabled())return 0;
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}
LemoPgStartupCost lemo_pg_startup_cost_begin(void) {
    LemoPgStartupCost result{};result.wall_ns=lemo_pg_startup_clock_ns();
    if(result.wall_ns){rusage u{};if(getrusage(RUSAGE_SELF,&u)==0)result.cpu_ns=
        uint64_t(u.ru_utime.tv_sec+u.ru_stime.tv_sec)*1000000000ULL+uint64_t(u.ru_utime.tv_usec+u.ru_stime.tv_usec)*1000ULL;}
    return result;
}
void lemo_pg_startup_cost_end(const char *phase,LemoPgStartupCost begin,uint64_t bytes,uint32_t slots,uint32_t used) {
    if(!begin.wall_ns)return;const auto end=lemo_pg_startup_cost_begin();
    lemo::capture_log([&] {lemo::LogRecord record("frontend","startup","DEBUG","startup_cost");
        record.field("phase",phase).field("begin_steady_ns",begin.wall_ns).field("duration_ns",end.wall_ns-begin.wall_ns)
            .field("cpu_ns",end.cpu_ns>=begin.cpu_ns?end.cpu_ns-begin.cpu_ns:0).field("requested_bytes",bytes)
            .field("slots",uint64_t(slots)).field("used",uint64_t(used)).field("pid",uint64_t(getpid()));
        lemo::emit_log(std::cerr,std::move(record));});
}
void lemo_pg_startup_phase(const char *phase,uint64_t begin,uint32_t sources,uint32_t blocks) {
    if(!begin)return;
    const auto end=lemo_pg_startup_clock_ns();
    if(!end || end<begin)return;
    lemo::capture_log([&] {
        lemo::LogRecord record("frontend","startup","DEBUG","startup_timing");
        record.field("phase",phase).field("begin_steady_ns",begin).field("duration_ns",end-begin)
            .field("pid",uint64_t(getpid())).field("sources",uint64_t(sources)).field("blocks",uint64_t(blocks))
            .field("completed",uint64_t(1));
        lemo::emit_log(std::cerr,std::move(record));
    });
}
void *lemo_pg_describe_native_start(const char *endpoint,const char *principal,const char *wire,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && principal && *principal && std::strlen(principal)<=256 && wire &&
            std::strlen(wire)<=512*1024,"invalid native description input");
        const auto empty=lemo_pg_startup_cost_begin();
        lemo_pg_startup_cost_end("frontend.cost_probe_empty",empty,0,0,0);
        const auto cost=lemo_pg_startup_cost_begin();
        lemo::decode_native_analysis(wire);
        lemo_pg_startup_cost_end("frontend.analysis_request_decode",cost,0,0,0);
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),wire=std::string(wire)](lemo::ClusterClient &client) {
            return client.describe_native(principal,wire);
        },false,true);
    });
}
// Only an owned analysis handle produced by the validated adapter can use
// this path. Raw string callers retain full decoding in the entry above.
void *lemo_pg_describe_native_plan_start(const char *endpoint,const char *principal,const void *request,LemoPgError *error) {
    return lemo::guard(error,[&]()->void *{
        lemo::require(endpoint && principal && *principal && std::strlen(principal)<=256 && request,"invalid owned native description input");
        const auto &plan=*static_cast<const lemo::PlanHandle *>(request);
        lemo::require(plan.plan.native_analysis_only && !plan.binding && !plan.wire.empty() && plan.wire.size()<=512*1024,"expected owned native analysis handle");
        const auto empty=lemo_pg_startup_cost_begin();
        lemo_pg_startup_cost_end("frontend.cost_probe_empty",empty,0,0,0);
        return new lemo::RpcHandle(endpoint,[principal=std::string(principal),wire=plan.wire](lemo::ClusterClient &client) {
            return client.describe_native(principal,wire);
        },false,true);
    });
}
int lemo_pg_rpc_poll(void *p,const char **response,LemoPgError *error){if(!p)return -1;return static_cast<lemo::RpcHandle *>(p)->poll(error,response);}
int lemo_pg_rpc_wait_fd(const void *p){return p?static_cast<const lemo::RpcHandle *>(p)->completion->descriptors[0]:-1;}
void lemo_pg_rpc_free(void *p){delete static_cast<lemo::RpcHandle *>(p);}
void *lemo_pg_context(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{lemo::require(wire,"missing read context");auto result=std::make_unique<lemo::Context>();result->bindings=lemo::decode_read_context(wire);for(const auto &s:result->bindings)lemo::decode_source_binding(s);return result.release();});}
uint32_t lemo_pg_context_count(const void *p){return p?static_cast<const lemo::Context *>(p)->bindings.size():0;}
const char *lemo_pg_context_binding(const void *p,uint32_t i){if(!p)return nullptr;const auto &v=static_cast<const lemo::Context *>(p)->bindings;return i<v.size()?v[i].c_str():nullptr;}
void lemo_pg_context_free(void *p){delete static_cast<lemo::Context *>(p);}
void *lemo_pg_read_session_start(const char *endpoint,const char *wire,const char *principal,uint32_t partitions,
                                 uint32_t rows,uint32_t bytes,uint32_t retain_ms,LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::require(endpoint && wire && principal,"missing session input");
        return new lemo::Session(endpoint,wire,principal,partitions,{rows,bytes},{},retain_ms);
    });
}
void *lemo_pg_session_start(const char *endpoint,const char *wire,const char *principal,uint32_t partitions,uint32_t rows,uint32_t bytes,LemoPgError *error){return lemo_pg_read_session_start(endpoint,wire,principal,partitions,rows,bytes,0,error);}
void *lemo_pg_write_session_start(const char *endpoint, const char *wire, const char *principal,
    const char *scope, const char *operation, uint32_t partitions, uint32_t rows, uint32_t bytes, LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::require(endpoint && wire && principal, "missing write session input");
        return new lemo::Session(endpoint, wire, principal, partitions, {rows,bytes},
            lemo::scoped_write_operation(scope, operation));
    });
}
void *lemo_pg_write_receipt_start(const char *endpoint, const char *principal,
    const char *scope, const char *operation, LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::require(endpoint && *endpoint && principal, "missing write receipt input");
        lemo::wire::WriteReceiptRequest request;
        request.set_operation(lemo::scoped_write_operation(scope, operation));
        request.set_principal(principal);
        return new lemo::RpcHandle(endpoint,[request=std::move(request), operation=std::string(operation)](lemo::ClusterClient &client) {
            auto result = client.call<lemo::wire::WriteReceiptResponse>(request, &lemo::wire::Cluster::Stub::LookupWriteReceipt);
            if (result.has_error())
                throw lemo::GatewayError(result.error().sqlstate(), result.error().message());
            lemo::require(result.state() == "committed" ? result.has_receipt() &&
                result.receipt().operation() == request.operation() : !result.has_receipt() &&
                (result.state() == "unknown" || result.state() == "preparing" || result.state() == "ready" ||
                 result.state() == "committing" || result.state() == "aborted"), "invalid write receipt");
            if (result.has_receipt()) result.mutable_receipt()->set_operation(operation);
            std::string json;
            google::protobuf::json::PrintOptions options;
            options.preserve_proto_field_names = true;
            options.always_print_fields_with_no_presence = true;
            lemo::require(google::protobuf::json::MessageToJsonString(result, &json, options).ok(), "write receipt encoding failed");
            return json;
        });
    });
}
int lemo_pg_session_wait_fd(const void *p){return p?static_cast<const lemo::Session *>(p)->completion.descriptors[0]:-1;}
int lemo_pg_session_poll(void *p,LemoPgError *error){return p?static_cast<lemo::Session *>(p)->poll(error):-1;}
uint64_t lemo_pg_session_affected(const void *p){return p?static_cast<const lemo::Session *>(p)->affected:0;}
const char *lemo_pg_session_query_id(void *p){if(!p)return nullptr;auto &s=*static_cast<lemo::Session *>(p);std::lock_guard<std::mutex> lock(s.mutex);return s.id.empty()?nullptr:s.id.c_str();}
const char *lemo_pg_session_operation(const void *p){return p?static_cast<const lemo::Session *>(p)->operation.c_str():nullptr;}
uint32_t lemo_pg_session_rows(const void *p){return p?static_cast<const lemo::Session *>(p)->batch.rows.size():0;}
int lemo_pg_session_end(const void *p){return p && static_cast<const lemo::Session *>(p)->batch.end;}
int lemo_pg_session_cell(const void *p,uint32_t row,uint32_t col,const char **value,uint32_t *bytes){
    return p?static_cast<const lemo::Session *>(p)->cell(row,col,value,bytes):-1;
}
void lemo_pg_session_next(void *p){if(p)static_cast<lemo::Session *>(p)->next();}
void lemo_pg_session_free(void *p){delete static_cast<lemo::Session *>(p);}
}
