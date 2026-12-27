#include "lemo/catalog/metadata_client.hpp"
#include "admin_commands.hpp"
#include "lemo/cli/metadata_execution.hpp"
#include <charconv>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>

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
} // namespace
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
    if (command == "metadata-resume-job" || command == "metadata-abort-job" || command == "metadata-reclaim-job") {
        require(argc == 4, "recovery requires catalog:OPERATION");
        const std::string target = argv[3];
        require(target.rfind("catalog:", 0) == 0 && target.size() > 8, "recovery requires catalog:OPERATION");
        const auto job = target.substr(8);
        if (command == "metadata-abort-job") {
            recover_metadata_output(client, job, MetadataRecoveryAction::Abort);
            std::cout << "aborted\n";
            return true;
        }
        if (command == "metadata-reclaim-job") {
            recover_metadata_output(client, job, MetadataRecoveryAction::Reclaim);
            std::cout << "reclaimed acknowledged aborted objects\n";
            return true;
        }
        const auto result = recover_metadata_output(client, job, MetadataRecoveryAction::Resume).value();
        std::cout << "committed metadata=" << result.metadata << '\n';
        return true;
    }
    throw std::invalid_argument("unknown administrative command; submit SQL through the master");
}
} // namespace lemo
