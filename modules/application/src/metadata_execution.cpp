#include "lemo/cli/metadata_execution.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "../../foundation/common/src/durable_metadata.hpp"
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#include <set>
#include <charconv>
#include <iomanip>
#include <fstream>
#include <sstream>
#include <iostream>
#include <filesystem>
namespace lemo {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const std::string &s) {
    if (!ok)
        throw std::invalid_argument(s);
}
MetadataTable parse_table(const std::string &s) {
    return resolve_metadata_table(s);
}
class WriteLock {
  public:
    explicit WriteLock(const fs::path &directory) {
        fd_ = ::open((directory / "lock").c_str(), O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (fd_ < 0) throw std::runtime_error("cannot open metadata write lock");
        if (::flock(fd_, LOCK_EX)) { ::close(fd_); throw std::runtime_error("cannot lock metadata write"); }
    }
    ~WriteLock() { ::close(fd_); }
    WriteLock(const WriteLock &) = delete;
    WriteLock &operator=(const WriteLock &) = delete;
  private:
    int fd_;
};
void immutable_record(const fs::path &path, const std::string &text) {
    if (fs::exists(path)) {
        require(fs::is_regular_file(fs::symlink_status(path)) && fs::file_size(path) == text.size(),
                "metadata handoff record changed");
        std::ifstream in(path, std::ios::binary);
        const std::string previous((std::istreambuf_iterator<char>(in)), {});
        require(!in.bad() && previous == text, "metadata handoff operation reused with different content");
    } else {
        publish_local_bytes(text, path);
    }
}
MetadataRead resume_write(MetadataClient &client, const MetadataWrite &write, const fs::path &job) {
    std::ifstream selected(job / "metadata-selected.txt");
    auto files = metadata_files(selected);
    selected >> std::ws;
    require(selected.eof(), "selected handoff unavailable; computation is never implicitly restarted");
    // Begin is idempotent, including after a successful publication. A status
    // NotFound alone must not be mistaken for another missing dependency.
    client.begin(write);
    auto state = client.status(write);
    if (state == "preparing") {
        client.seal(write, files);
    }
    try { return client.commit(write); }
    catch (const NetworkError &) { return client.commit(write); }
    catch (const MetadataError &error) {
        if (error.code != MetadataErrorCode::Unknown) throw;
        // Same identity: the server checks its atomic receipt before any retry.
        return client.commit(write);
    }
}
} // namespace
MetadataWrite read_metadata_write(const fs::path &job) {
    std::ifstream in(job / "metadata-write.txt");
    auto write = metadata_write(in);
    in >> std::ws;
    require(in.eof(), "invalid recovery write");
    return write;
}
void prepare_metadata_output(const Endpoint &endpoint,const fs::path &root,const MetadataWrite &write) {
    require(!write.operation.empty() && write.operation.size()<=128 &&
        write.operation.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")==std::string::npos,
        "invalid metadata operation");
    const auto job=fs::absolute(root/write.operation).lexically_normal();
    fs::create_directories(job);
    for(auto p=job;p!=p.root_path();p=p.parent_path())durable_metadata::sync_directory(p);
    WriteLock lock(job);
    std::ostringstream request;metadata_write(request,write);request << '\n';
    immutable_record(job/"metadata-write.txt",request.str());
    MetadataClient(endpoint).begin(write);
}
MetadataRead commit_metadata_output(const Endpoint &endpoint, const fs::path &root,
    const MetadataWrite &write, const std::vector<ResultManifest> &selected) {
    require(!write.operation.empty() && write.operation.size() <= 128 &&
            write.operation.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == std::string::npos,
            "invalid metadata write operation");
    require(!selected.empty(), "missing selected metadata output");
    std::vector<MetadataFile> files;
    std::set<uint32_t> tasks;
    std::set<fs::path> paths;
    const auto stage = selected.front().identity.stage_id;
    for (const auto &manifest : selected) {
        const auto &id = manifest.identity;
        require(id.query_id == write.query && id.stage_id == stage && tasks.insert(id.task_id).second &&
                manifest.table_output && !manifest.outputs.empty(), "mixed or duplicate selected metadata Task/Attempt");
        for(const auto &file:manifest.outputs) {
            require(paths.insert(file.path).second, "duplicate selected metadata path");
            require(!file.uri.empty() && file.sha256.size()==64, "missing closed table candidate");
            files.push_back({write.query,id.stage_id,id.task_id,id.attempt_id,file.uri,
                             file.rows,file.bytes,file.sha256,file.matched_rows});
        }
    }
    const auto job = fs::absolute(root / write.operation).lexically_normal();
    fs::create_directories(job);
    for (auto path = job; path != path.root_path(); path = path.parent_path())
        durable_metadata::sync_directory(path);
    WriteLock lock(job);
    std::ostringstream request;
    metadata_write(request, write); request << '\n';
    const auto selection = encode_metadata_seal_selection(files);
    // Persist both before the first remote mutation. A failed/unknown call never
    // authorizes deleting data or starting a new logical operation.
    immutable_record(job / "metadata-write.txt", request.str());
    immutable_record(job / "metadata-selected.txt", selection + '\n');
    MetadataClient client(endpoint);
    return resume_write(client, write, job);
}
bool run_metadata_cli(int argc, char **argv) {
    if (argc < 2 || std::string(argv[1]).rfind("metadata-", 0) != 0)
        return false;
    const std::string command = argv[1];
    if (command == "metadata-resume" || command == "metadata-abort" || command == "metadata-reclaim")
        throw std::invalid_argument("retired file-based metadata recovery command; preserve historical job files and use the original transaction identity");
    require(argc >= 4, "metadata command requires endpoint and arguments");
    MetadataClient client(Endpoint::parse(argv[2]));
    if (command == "metadata-catalog") {
        const std::string action = argv[3];
        if (action == "list") {
            require(argc == 4, "metadata-catalog ENDPOINT list");
            for (const auto &c : client.list_catalogs()) {
                metadata_catalog(std::cout, c); std::cout << '\n';
            }
        } else if (action == "describe" || action == "describe-v2") {
            require(argc == 5, "metadata-catalog ENDPOINT describe|describe-v2 NAME");
            if (action == "describe-v2") metadata_catalog_description(std::cout, client.describe_catalog_v2(argv[4]));
            else metadata_catalog(std::cout, client.describe_catalog(argv[4]));
            std::cout << '\n';
        } else if (action == "attach") {
            require(argc == 8, "metadata-catalog ENDPOINT attach NAME CONNECTOR WAREHOUSE OPERATION");
            client.attach_catalog(argv[4], argv[5], argv[6], argv[7]); std::cout << "ok\n";
        } else if (action == "detach") {
            require(argc == 6, "metadata-catalog ENDPOINT detach NAME OPERATION");
            client.detach_catalog(argv[4], argv[5]); std::cout << "ok\n";
        } else if (action == "refresh") {
            require(argc == 5, "metadata-catalog ENDPOINT refresh NAME");
            client.refresh_catalog(argv[4]); std::cout << "ok\n";
        } else {
            require(action == "create" || action == "rename" || action == "drop", "unknown catalog action");
            require(argc == (action == "rename" ? 7 : 6),
                    "metadata-catalog ENDPOINT create|drop NAME OPERATION; rename NAME NEW_NAME OPERATION");
            if (action == "create") client.create_catalog(argv[4], argv[5]);
            else if (action == "drop") client.drop_catalog(argv[4], argv[5]);
            else client.rename_catalog(argv[4], argv[5], argv[6]);
            std::cout << "ok\n";
        }
        return true;
    }
    if (command == "metadata-namespace") {
        const std::string action = argv[3];
        require(argc >= 5, "metadata-namespace ENDPOINT ACTION CATALOG [NAMESPACE OPERATION key=value...]");
        if (action == "list") {
            require(argc == 5, "namespace list requires CATALOG");
            for (const auto &n : client.list_namespaces(argv[4])) {
                metadata_namespace(std::cout, n); std::cout << '\n';
            }
        } else if (action == "describe") {
            require(argc == 6, "namespace describe requires CATALOG NAMESPACE");
            metadata_namespace(std::cout, client.describe_namespace(argv[4], argv[5])); std::cout << '\n';
        } else {
            require(action == "create" || action == "replace" || action == "drop", "unknown namespace action");
            require(argc >= 7 && (action != "drop" || argc == 7), "namespace mutation requires CATALOG NAMESPACE OPERATION");
            MetadataProperties properties;
            for (int n = 7; n < argc; ++n) {
                std::string pair = argv[n]; auto equal = pair.find('=');
                require(equal != pair.npos && properties.emplace(pair.substr(0, equal), pair.substr(equal + 1)).second,
                        "expected unique key=value properties");
            }
            if (action == "create") client.create_namespace(argv[4], argv[5], argv[6], properties);
            else if (action == "replace") client.replace_namespace_properties(argv[4], argv[5], argv[6], properties);
            else client.drop_namespace(argv[4], argv[5], argv[6]);
            std::cout << "ok\n";
        }
        return true;
    }
    if (command == "metadata-tables") {
        require(argc == 5, "metadata-tables ENDPOINT CATALOG NAMESPACE");
        for (const auto &t : client.list_tables(argv[3], argv[4])) {
            metadata_table(std::cout, t); std::cout << '\n';
        }
        return true;
    }
    if (command == "metadata-describe" || command == "metadata-describe-v2" || command == "metadata-exists") {
        require(argc == 4, "metadata-describe|metadata-describe-v2|metadata-exists ENDPOINT [CATALOG.][NAMESPACE.]TABLE");
        auto t = parse_table(argv[3]);
        if (command == "metadata-exists") std::cout << client.table_exists(t) << '\n';
        else if (command == "metadata-describe-v2") {
            metadata_table_description(std::cout, client.describe_table_v2(t)); std::cout << '\n';
        }
        else { metadata_table_info(std::cout, client.describe_table(t)); std::cout << '\n'; }
        return true;
    }
    if(command=="metadata-add-column" || command=="metadata-schema-status" || command=="metadata-schema-abort") {
        require(argc==9,"metadata-add-column|metadata-schema-status|metadata-schema-abort ENDPOINT TABLE OPERATION TABLE_ID METADATA SCHEMA_ID COLUMN_SCHEMA_FILE");
        MetadataAddColumn request;request.table=parse_table(argv[3]);request.operation=argv[4];request.table_id=argv[5];request.metadata=argv[6];request.schema_id=std::stoi(argv[7]);
        std::ifstream file(argv[8]);auto column=metadata_schema(file);file>>std::ws;
        require(file.eof() && column.size()==1 && column[0].nullable,"one nullable column required; ID is allocated by Iceberg");
        request.name=column[0].name;request.type=column[0].type;
        if(command=="metadata-add-column")metadata_read(std::cout,client.add_nullable_column(request));
        else if(command=="metadata-schema-status")std::cout<<client.schema_change_status(request);
        else {client.abort_schema_change(request);std::cout<<"aborted";}
        std::cout<<'\n';return true;
    }
    if(command=="metadata-drop" || command=="metadata-drop-status") {
        MetadataDropResult result;
        if(command=="metadata-drop") {
            require(argc==8,"metadata-drop ENDPOINT TABLE OPERATION EXPECTED_TABLE_ID EXPECTED_METADATA retain|purge");
            result=client.drop_table(parse_table(argv[3]),argv[4],argv[5],argv[6],argv[7]);
        } else {require(argc==4,"metadata-drop-status ENDPOINT OPERATION");result=client.drop_table_status(argv[3]);}
        std::cout<<std::quoted(result.operation)<<' '<<std::quoted(result.table_id)<<' '<<std::quoted(result.metadata)<<' '
            <<std::quoted(result.mode)<<' '<<std::quoted(result.state)<<' '<<std::quoted(result.error)<<'\n';return true;
    }
    if(command=="metadata-rpc") {
        require(argc==4,"metadata-rpc ENDPOINT LOCAL_COMMAND");
        std::istringstream in(argv[3]);std::string verb;in>>verb;
        const auto text=[&]{std::string value;require(bool(in>>std::quoted(value)),"missing local command value");return value;};
        const auto end=[&]{in>>std::ws;require(in.eof(),"trailing local command data");};
        if(verb=="create") {auto table=metadata_table(in);auto op=text();auto schema=metadata_schema(in);end();metadata_read(std::cout,client.create(table,op,schema));}
        else if(verb=="preview-expiration") {
            auto table=metadata_table(in);int64_t older;int32_t retain;require(bool(in>>older>>retain),"missing preview policy");end();
            auto preview=client.preview_expiration(table,older,retain);std::cout<<std::quoted(preview.metadata)<<' '<<preview.expired_snapshots.size();
            for(auto snapshot:preview.expired_snapshots)std::cout<<' '<<snapshot;
        }
        else if(verb=="expire" || verb=="maintenance-status") {
            auto table=metadata_table(in);auto id=text();MetadataMaintenance result;
            if(verb=="expire") {auto expected=text();int64_t older;int32_t retain,metadata;
                require(bool(in>>older>>retain>>metadata),"missing expiration policy");end();
                result=client.expire_snapshots(table,id,expected,older,retain,metadata);
            } else {end();result=client.maintenance_status(table,id);}
            std::cout<<std::quoted(result.state)<<' '<<std::quoted(result.metadata)<<' '<<std::quoted(result.error);
        }
        else if(verb=="begin-read" || verb=="commit-read" || verb=="abort-read" || verb=="cancel-read") {
            auto table=metadata_table(in);auto id=text();int64_t revision=0;
            if(verb=="begin-read"){require(bool(in>>revision),"missing revision");in>>std::ws;std::string expected;
                if(!in.eof())expected=text();end();metadata_read(std::cout,client.begin_read_transaction(table,id,revision,expected));}
            else {end();if(verb=="commit-read")client.commit_read_transaction(table,id);else if(verb=="cancel-read")client.cancel_read_acquisition(table,id);else client.abort_read_transaction(table,id);std::cout<<"ok";}
        } else {
            auto write=metadata_write(in);
            if(verb=="seal"){auto files=metadata_files(in);end();client.seal(write,files);std::cout<<"ok";}
            else {end();
                if(verb=="begin"){client.begin(write);std::cout<<"ok";}
                else if(verb=="commit")metadata_read(std::cout,client.commit(write));
                else if(verb=="status")std::cout<<client.status(write);
                else if(verb=="abort"){client.abort(write);std::cout<<"aborted";}
                else if(verb=="reclaim"){client.reclaim(write);std::cout<<"aborted";}
                else throw std::invalid_argument("unknown local metadata command");
            }
        }
        std::cout<<'\n';return true;
    }
    if (command == "metadata-rewrite-status" || command == "metadata-resume-rewrite") {
        require(argc == 5, "metadata-rewrite-status|metadata-resume-rewrite ENDPOINT TABLE OPERATION");
        const auto result = client.rewrite_operation(parse_table(argv[3]),argv[4],command == "metadata-resume-rewrite");
        std::cout << "state=" << result.state;
        if (result.state == "committed")
            std::cout << " operation=" << argv[4] << " table_id=" << std::quoted(result.table_id)
                << " metadata=" << std::quoted(result.metadata) << " rows=" << result.rows << " revision=" << result.revision;
        if (!result.conflict.empty()) std::cout << " conflict=" << std::quoted(result.conflict);
        std::cout << '\n';
        return true;
    }
    if (command == "metadata-preview-rewrite") {
        require(argc == 5, "metadata-preview-rewrite ENDPOINT TABLE BIGINT|--automatic");
        if (std::string(argv[4]) == "--automatic") {
            metadata_rewrite_preview(std::cout,client.preview_rewrite(parse_table(argv[3]),
                std::nullopt,300000,2,metadata_rewrite_byte_limit));
            return true;
        }
        const std::string value = argv[4];
        int64_t partition = 0;
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), partition);
        require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid BIGINT partition value");
        metadata_rewrite_preview(std::cout, client.preview_rewrite(parse_table(argv[3]), partition));
        return true;
    }
    if (command == "metadata-create") {
        require(argc == 6, "metadata-create ENDPOINT CATALOG.NS.TABLE OPERATION SCHEMA_FILE");
        std::ifstream in(argv[5]);
        auto schema = metadata_schema(in);
        in >> std::ws;
        require(in.eof(), "trailing schema data");
        auto r = client.create(parse_table(argv[3]), argv[4], schema);
        std::cout << "committed table=" << r.table_id << " metadata=" << r.metadata << '\n';
        return true;
    }
    const auto job = fs::absolute(argv[3]).lexically_normal();
    if (command == "metadata-resume-job" || command == "metadata-abort-job" || command == "metadata-reclaim-job") {
        require(argc == 4, "recovery requires original job directory");
        require(fs::is_directory(job), "metadata recovery directory missing");
        WriteLock lock(job);
        auto write = read_metadata_write(job);
        if (command == "metadata-abort-job") {
            client.abort(write);
            std::cout << "aborted\n";
            return true;
        }
        if (command == "metadata-reclaim-job") {
            client.reclaim(write);
            std::cout << "reclaimed acknowledged aborted objects\n";
            return true;
        }
        auto result = resume_write(client, write, job);
        std::cout << "committed metadata=" << result.metadata << '\n';
        return true;
    }
    throw std::invalid_argument("unknown administrative command; submit SQL through the master");
}
} // namespace lemo
