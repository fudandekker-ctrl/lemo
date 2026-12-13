#pragma once
#include "lemo/common/environment.hpp"
#include "validated_files.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <iceberg/arrow/arrow_io_internal.h>
#include <iceberg/inheritable_metadata.h>
#include <iceberg/manifest/manifest_reader.h>
#include <iceberg/manifest/manifest_writer.h>
#include <iceberg/partition_spec.h>
#include <iceberg/util/uuid.h>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <sstream>
namespace lemo::metadata::validation_files_detail {
namespace fs = std::filesystem;
namespace ice = iceberg;
inline void require(bool value, const char *message) {
    if(!value)throw MetadataError(MetadataErrorCode::IO,message);
}
template<class T> T take(ice::Result<T> result) {
    if(!result)throw MetadataError(MetadataErrorCode::IO,result.error().message);
    return std::move(*result);
}
inline void take(ice::Status result) {
    if(!result)throw MetadataError(MetadataErrorCode::IO,result.error().message);
}
struct NativeManifestCodec {
    static std::vector<ice::ManifestEntry> read(const fs::path &manifest, uint64_t bytes,
        std::shared_ptr<ice::Schema> schema, const std::shared_ptr<ice::PartitionSpec> &spec) {
        auto io=ice::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
        auto reader=take(ice::ManifestReader::Make(manifest.string(),bytes,std::move(io),std::move(schema),
            spec,take(ice::InheritableMetadataFactory::Empty()),std::nullopt,false));
        return take(reader->Entries());
    }
    static void write(const fs::path &temporary, const std::vector<std::shared_ptr<ice::DataFile>> &files,
        std::shared_ptr<ice::Schema> schema, const std::shared_ptr<ice::PartitionSpec> &spec) {
        auto io=ice::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
        // Private descriptor artifact uses explicit snapshot 0; its entries are never
        // appended as table manifests. Commit passes only the DataFiles to Iceberg.
        auto writer=take(ice::ManifestWriter::MakeWriter(2,int64_t{0},temporary.string(),std::move(io),
            spec,std::move(schema)));
        for(const auto &file:files)take(writer->WriteAddedEntry(file));
        take(writer->Close());
    }
};
template<class Storage, class Codec = NativeManifestCodec>
class Operations {
public:
    Operations(std::filesystem::path root, std::shared_ptr<Storage> warehouse)
        : root_(std::move(root)), warehouse_(std::move(warehouse)) {}
    std::optional<ValidatedFileSet> load(const MetadataWrite &, const std::vector<MetadataFile> &,
                                        std::shared_ptr<iceberg::Schema>, const std::shared_ptr<iceberg::PartitionSpec> &) const;
    void remove(const MetadataWrite &, const std::vector<MetadataFile> &) const;
    void save(const MetadataWrite &, const std::vector<MetadataFile> &,
              const ValidatedFileSet &, std::shared_ptr<iceberg::Schema>, const std::shared_ptr<iceberg::PartitionSpec> &) const;
private:
    bool enabled() const;
    std::string key(const MetadataWrite &, const std::vector<MetadataFile> &) const;
    std::filesystem::path root_;
    std::shared_ptr<Storage> warehouse_;
};
template<class Storage, class Codec>
bool Operations<Storage, Codec>::enabled() const {
    const auto flag=lemo::get_environment("LEMO_METADATA_VALIDATION_REUSE_ENABLED");
    return warehouse_->remote() && (!flag || std::string_view(flag)!="0");
}
template<class Storage, class Codec>
std::string Operations<Storage, Codec>::key(const MetadataWrite &write,const std::vector<MetadataFile> &files) const {
    std::ostringstream out;metadata_write(out,write);out << '\n';metadata_files(out,files);
    return fingerprint_bytes(out.str()).sha256;
}
template<class Storage, class Codec>
std::optional<ValidatedFileSet> Operations<Storage, Codec>::load(const MetadataWrite &write,
    const std::vector<MetadataFile> &selected,std::shared_ptr<ice::Schema> schema, const std::shared_ptr<ice::PartitionSpec> &spec) const {
    if(!enabled())return std::nullopt;
    const auto digest=key(write,selected);
    const auto directory=root_/"validated-writes";
    const auto record=directory/(digest+".txt");
    if(!fs::exists(record))return std::nullopt; // Old/missing material: full verification remains legal.
    require(fs::is_regular_file(fs::symlink_status(record)) && fs::file_size(record)<=16*1024*1024,
            "invalid validation record");
    std::ifstream in(record);std::string tag,request,name,sha;int version=0;uint64_t bytes=0,count=0;
    require(bool(in>>tag>>version>>std::quoted(request)>>std::quoted(name)>>bytes>>std::quoted(sha)>>count) &&
        tag=="LEMO_VALIDATED_FILES" && version==1 && request==digest && count==selected.size() && bytes>0,
        "validation record does not match operation/selection");
    require(fs::path(name).filename()==name && name.rfind(digest+"-",0)==0 && fs::path(name).extension()==".avro",
            "validation manifest outside private namespace");
    ValidatedFileSet result;
    for(size_t i=0;i<selected.size();++i) {
        std::string uri,identity;
        require(bool(in>>std::quoted(uri)>>std::quoted(identity)) && uri==selected[i].path && !identity.empty(),
                "validation file identity mismatch");
        require(warehouse_->identity(uri)==identity,"sealed immutable file changed");
        result.identities.push_back(std::move(identity));
    }
    in>>std::ws;require(in.eof(),"trailing validation record data");
    const auto manifest=directory/name;const auto actual=fingerprint_local_file(manifest);
    require(actual.bytes==bytes && actual.sha256==sha,"validation manifest content changed");
    auto entries=Codec::read(manifest,bytes,std::move(schema),spec);require(entries.size()==selected.size(),"validation manifest count changed");
    for(size_t i=0;i<entries.size();++i) {
        auto file=entries[i].data_file;
        require(entries[i].status==ice::ManifestStatus::kAdded && file &&
            file->content==ice::DataFile::Content::kData && file->file_format==ice::FileFormatType::kParquet &&
            file->partition.num_fields()==spec->fields().size() && file->file_path==selected[i].path &&
            file->record_count==static_cast<int64_t>(selected[i].rows) &&
            file->file_size_in_bytes==static_cast<int64_t>(selected[i].bytes),"validation DataFile changed");
        file->partition_spec_id=spec->spec_id();result.files.push_back(std::move(file));
    }
    return result;
}
template<class Storage, class Codec>
void Operations<Storage, Codec>::remove(const MetadataWrite &write,const std::vector<MetadataFile> &selected) const {
    const auto directory=root_/"validated-writes";
    if(!fs::exists(directory))return;
    require(fs::is_directory(fs::symlink_status(directory)),"invalid validation directory");
    const auto digest=key(write,selected);
    bool removed=false;
    try {
        for(const auto &entry:fs::directory_iterator(directory)) {
            const auto name=entry.path().filename().string();
            bool owned=name==digest+".txt";
            if(name.rfind(digest+"-",0)==0) {
                auto suffix=name.substr(digest.size()+1);
                if(suffix.ends_with(".tmp"))suffix.resize(suffix.size()-4);
                if(suffix.size()==41 && suffix.ends_with(".avro")) {
                    const auto uuid=suffix.substr(0,36);
                    owned=true;
                    for(size_t i=0;i<uuid.size();++i) {
                        if(i==8 || i==13 || i==18 || i==23)owned=owned && uuid[i]=='-';
                        else owned=owned && std::string_view("0123456789abcdef").find(uuid[i])!=std::string_view::npos;
                    }
                }
            }
            if(!owned)continue;
            require(fs::is_regular_file(entry.symlink_status()),"unsafe private validation cleanup object");
            removed=fs::remove(entry.path()) || removed;
        }
    } catch(...) {
        if(removed)durable_metadata::sync_directory(directory);
        throw;
    }
    // An earlier cleanup may have unlinked the entries without syncing the
    // directory. Make their absence durable before discarding the seal log.
    durable_metadata::sync_directory(directory);
}
template<class Storage, class Codec>
void Operations<Storage, Codec>::save(const MetadataWrite &write,const std::vector<MetadataFile> &selected,
    const ValidatedFileSet &validated,std::shared_ptr<ice::Schema> schema, const std::shared_ptr<ice::PartitionSpec> &spec) const {
    if(!enabled())return;
    require(selected.size()==validated.files.size() && selected.size()==validated.identities.size(),
            "incomplete validation result");
    const auto digest=key(write,selected);
    const auto directory=root_/"validated-writes";
    if(fs::exists(directory/(digest+".txt"))) {
        (void)load(write,selected,std::move(schema),spec);return;
    }
    fs::create_directories(directory);durable_metadata::sync_directory(directory);durable_metadata::sync_directory(root_);
    const auto name=digest+"-"+ice::Uuid::GenerateV4().ToString()+".avro";
    const auto temporary=directory/(name+".tmp"), manifest=directory/name;
    Codec::write(temporary,validated.files,std::move(schema),spec);
    publish_local_file(temporary,manifest);fs::remove(temporary);
    const auto receipt=fingerprint_local_file(manifest);
    std::ostringstream out;
    out<<"LEMO_VALIDATED_FILES 1 "<<std::quoted(digest)<<' '<<std::quoted(name)<<' '<<receipt.bytes<<' '
       <<std::quoted(receipt.sha256)<<' '<<selected.size()<<'\n';
    for(size_t i=0;i<selected.size();++i)out<<std::quoted(selected[i].path)<<' '<<std::quoted(validated.identities[i])<<'\n';
    // Artifact and identity binding are durable before the original ready transition.
    // A crash before this record leaves an unreferenced private artifact, never a table file.
    publish_local_bytes(out.str(),directory/(digest+".txt"));
}
} // namespace lemo::metadata::validation_files_detail
