#include "worker_host.hpp"
#include "cspark/catalog/metadata_client.hpp"

std::unique_ptr<cspark::WorkerServer> make_registered_worker(cspark::Endpoint bind, std::string advertise,
                                                         std::filesystem::path root) {
    auto worker=std::make_unique<cspark::WorkerServer>(std::move(bind),std::move(advertise),std::move(root));
    worker->set_upload_registrar([](const auto &table,const auto &worker_identity,const auto &manifest) {
        const auto &id=manifest.identity;
        std::vector<cspark::MetadataFile> files;
        for(const auto &file:manifest.outputs)
            files.push_back({id.query_id,id.stage_id,id.task_id,id.attempt_id,file.uri,file.rows,file.bytes,file.sha256});
        try {
            cspark::MetadataClient(cspark::Endpoint::parse(table.upload_registry)).register_attempt_uploads(
                cspark::table_candidate_uri(table,id),worker_identity,files);
        } catch(const cspark::MetadataError &error) {
            if(error.code==cspark::MetadataErrorCode::Unknown || error.code==cspark::MetadataErrorCode::IO)
                throw cspark::NetworkError(error.what());
            throw;
        }
    });
    return worker;
}
