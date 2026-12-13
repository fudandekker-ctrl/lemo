#pragma once
#include "lemo/executor/executor.hpp"
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/file_opener.hpp>
#include <cstring>
#include <duckdb/common/exception/http_exception.hpp>
namespace lemo::storage_test {
namespace d=duckdb;
struct StorageState {
    std::string bytes="metadata",uploaded,headers;
    enum class Failure { None, Write, Sync, Conflict, SecondaryConflict } failure=Failure::None;
    unsigned opened=0,reads=0,writes=0,synced=0,closed=0,aborted=0;
    uint64_t retries=99;
    std::function<void()> during;
};
class StorageFileSystem final : public d::FileSystem {
    struct Handle final : d::FileHandle {
        std::shared_ptr<StorageState> state;
        uint64_t cursor=0;
        Handle(d::FileSystem &fs,const std::string &path,d::FileOpenFlags flags,std::shared_ptr<StorageState> s)
            : FileHandle(fs,path,flags),state(std::move(s)) {}
        void Close() override {++state->closed;}
    };
    std::shared_ptr<StorageState> state_;
public:
    explicit StorageFileSystem(std::shared_ptr<StorageState> state):state_(std::move(state)) {}
    std::string GetName() const override {return "storage-unit-object";}
    bool CanHandleFile(const std::string &path) override {return path.rfind("s3://",0)==0;}
    bool IsManuallySet() override {return true;}
    bool CanSeek() override {return true;}
    bool OnDiskFile(d::FileHandle &) override {return false;}
    d::unique_ptr<d::FileHandle> OpenFile(const std::string &path,d::FileOpenFlags flags,d::optional_ptr<d::FileOpener> opener=nullptr) override {
        ++state_->opened;
        if(flags.OpenForWriting()) {
            if(!opener) throw std::runtime_error("publication omitted opener");
            d::Value headers,retries;
            opener->TryGetCurrentSetting("extra_http_headers",headers);
            opener->TryGetCurrentSetting("http_retries",retries);
            state_->headers=headers.ToString();state_->retries=retries.GetValue<uint64_t>();
        }
        return d::make_uniq<Handle>(*this,path,flags,state_);
    }
    int64_t GetFileSize(d::FileHandle &) override {return state_->bytes.size();}
    d::FileType GetFileType(d::FileHandle &) override {return d::FileType::FILE_TYPE_REGULAR;}
    d::timestamp_t GetLastModifiedTime(d::FileHandle &) override {return d::timestamp_t(0);}
    void Read(d::FileHandle &,void *out,int64_t bytes,d::idx_t offset) override {
        if(bytes<0 || offset>state_->bytes.size() || uint64_t(bytes)>state_->bytes.size()-offset) throw std::runtime_error("fixture read bounds");
        ++state_->reads;std::memcpy(out,state_->bytes.data()+offset,bytes);
    }
    int64_t Read(d::FileHandle &file,void *out,int64_t bytes) override {
        auto &handle=static_cast<Handle &>(file);
        if(bytes<0) throw std::runtime_error("fixture negative read");
        const auto count=std::min<uint64_t>(bytes,state_->bytes.size()-handle.cursor);
        Read(file,out,count,handle.cursor);handle.cursor+=count;return count;
    }
    void Seek(d::FileHandle &file,d::idx_t offset) override {
        if(offset>state_->bytes.size()) throw std::runtime_error("fixture seek bounds");
        static_cast<Handle &>(file).cursor=offset;
    }
    d::idx_t SeekPosition(d::FileHandle &file) override {return static_cast<Handle &>(file).cursor;}
    void Write(d::FileHandle &,void *data,int64_t bytes,d::idx_t offset) override {
        ++state_->writes;
        if(state_->during) state_->during();
        if(state_->failure==StorageState::Failure::Conflict || state_->failure==StorageState::Failure::SecondaryConflict)
            throw d::HTTPException(d::unordered_map<d::string,d::string>{{"status_code","412"}},
                state_->failure==StorageState::Failure::Conflict?"conditional conflict":"conditional conflict\n\nAdditionally, abort failed");
        if(state_->failure==StorageState::Failure::Write) throw std::runtime_error("fixture write failed");
        if(offset!=state_->uploaded.size()) throw std::runtime_error("fixture out of order");
        state_->uploaded.append(static_cast<char *>(data),bytes);
    }
    void FileSync(d::FileHandle &) override {
        ++state_->synced;
        if(state_->failure==StorageState::Failure::Sync) throw std::runtime_error("fixture sync failed");
    }
    void AbortFileWrite(d::FileHandle &) override {++state_->aborted;}
    d::vector<d::OpenFileInfo> Glob(const std::string &path,d::FileOpener *) override {return {d::OpenFileInfo(path)};}
    bool FileExists(const std::string &,d::optional_ptr<d::FileOpener>) override {return true;}
    d::optional<d::FileMetadata> GetStatsIfExists(const d::OpenFileInfo &,d::optional_ptr<d::FileOpener>) override {
        d::FileMetadata result;result.file_size=state_->bytes.size();result.file_type=d::FileType::FILE_TYPE_REGULAR;return result;
    }
};
}
