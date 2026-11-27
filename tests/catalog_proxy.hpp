#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/transport/client.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
namespace lemo {
// Test-only loss injection at typed operation boundaries.
class CatalogFaultProxy : public wire::Catalog::CallbackService {
    NetworkServer &server_;
    Endpoint upstream_;
    std::function<void(const std::string &,bool)> observe_;
public:
    CatalogFaultProxy(NetworkServer &server,Endpoint upstream,std::function<void(const std::string &,bool)> observe)
        :server_(server),upstream_(std::move(upstream)),observe_(std::move(observe)){server.add_service(this);}
    ~CatalogFaultProxy(){server_.stop();server_.join();}
#define FORWARD(Name,Request,Response) \
    grpc::ServerUnaryReactor *Name(grpc::CallbackServerContext *context,const wire::Request *request,wire::Response *response) override { \
        return server_.dispatch(context,[=]{observe_(#Name,false); \
            *response=invoke_rpc<wire::Response,wire::Catalog::Stub>(upstream_,10000,*request,&wire::Catalog::Stub::Name);observe_(#Name,true);}); \
    }
    FORWARD(BeginWrite,CatalogCommit,CatalogState)
    FORWARD(RebaseWrite,RebaseWriteRequest,CatalogState)
    FORWARD(WriteRequest,CatalogId,CatalogWriteRequestResponse)
    FORWARD(AbortWrite,CatalogId,CatalogState)
    FORWARD(AbortWriteRequest,CatalogCommit,CatalogState)
    FORWARD(WriteState,CatalogId,CatalogState)
    FORWARD(ReserveFiles,CatalogFileList,Empty)
    FORWARD(OwnedFiles,CatalogId,StringListResponse)
    FORWARD(RecordPublishedFile,CatalogPublishedFile,Empty)
    FORWARD(PublishedFiles,CatalogId,PublishedFilesResponse)
    FORWARD(SealReferences,CatalogFileList,Empty)
    FORWARD(RegisterReferenceGroup,RegisterReferenceGroupRequest,Empty)
    FORWARD(ReferenceGroupRegistered,ReferenceGroupRequest,BoolResponse)
    FORWARD(SealReferenceGroups,SealReferenceGroupsRequest,Empty)
    FORWARD(ReferenceIndex,CatalogId,ReferenceIndexResponse)
    FORWARD(SnapshotReferenceIndex,CatalogRevisionRequest,ReferenceIndexResponse)
    FORWARD(BackfillReferences,BackfillReferencesRequest,Empty)
    FORWARD(FenceOrphanFiles,CatalogId,PublishedFilesResponse)
    FORWARD(Commit,CatalogCommit,CatalogSnapshotResponse)
    FORWARD(Load,CatalogLoadRequest,CatalogSnapshotResponse)
    FORWARD(Committed,CatalogId,CatalogSnapshotResponse)
#undef FORWARD
};
}
