#include "../registered_cluster_fixture.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/catalog/catalog.hpp"
#include "cspark/cli/insert_execution.hpp"
#include <iostream>
#include <fstream>
#include <iomanip>
#include "cspark/transaction/append.hpp"
#include "cspark/transaction/file_publication.hpp"
#include "cspark/table/scan.hpp"
int main(int argc, char **argv) {
    try {
        // Explicit test-only physical write fixture. It does not compile SQL.
        if (argc >= 3 && std::string(argv[1]) == "write-fixture") {
            std::map<std::string,std::string> options;
            std::vector<cspark::Endpoint> workers;
            for (int i=3;i+1<argc;i+=2) {
                if (std::string(argv[i])=="--worker") workers.push_back(cspark::Endpoint::parse(argv[i+1]));
                else options[argv[i]]=argv[i+1];
            }
            const auto endpoint=cspark::Endpoint::parse(options.at("--catalog"));
            cspark::CatalogClient catalog(endpoint);
            if (catalog.write_state(options.at("--request-id")))
                throw std::runtime_error("write request already exists; use resume-write");
            const auto target=catalog.load("orders");
            cspark::S3FileIO io(options.at("--extensions"));
            cspark::IcebergTableFormat format(options.at("--extensions"));
            const auto source=format.plan(target,io).table;
            cspark::ExecutionPlan plan;
            cspark::PlanStage stage; stage.operation=cspark::TaskOperation::WriteTable;
            stage.legacy.input_schema=source.schema; stage.legacy.output_schema=target.schema;
            const auto selection=options.at("--fixture");
            if (selection!="copy" && selection!="empty") throw std::runtime_error("invalid fixture");
            stage.legacy.local_sql=selection=="copy" ? "SELECT * FROM input" : "SELECT * FROM input WHERE user_id > 999999";
            uint32_t id=0;
            for (const auto &uri:source.object_uris) {
                stage.tasks.push_back({id,{{{},{},uri,false}},{id,0}}); ++id;
            }
            if (source.empty_source) stage.tasks.push_back({0,{{{},{},{},true}}, {0, 0}});
            plan.partition_count=std::max<uint32_t>(2,id);
            plan.stages={stage};
            cspark::test::RegisteredCoordinator coordinator(argv[2],workers);
            cspark::LocalAppendRequest request{"orders",target.revision,options.at("--request-id"),
                std::stoll(options.at("--snapshot-id")),std::stoll(options.at("--timestamp-ms")),"",
                std::filesystem::absolute(options.at("--write-directory")).lexically_normal(),
                std::filesystem::absolute(options.at("--extensions")).lexically_normal()};
            cspark::InsertRecoveryContext context{coordinator.query_id(),endpoint,target.table_id,request,"s3",options.at("--s3-prefix")};
            cspark::save_insert_context(argv[2],context,plan);
            auto callbacks=cspark::insert_publication_callbacks(context,plan,false);
            coordinator.execute_table_remote(plan,callbacks.prepare,callbacks.confirm);
            const auto selected=cspark::read_remote_table_outputs(std::filesystem::path(argv[2])/"table-output",target.schema,
                coordinator.query_id(),endpoint,request.request_id,callbacks.confirm);
            std::vector<cspark::PublishedTableInputFile> files;
            for (const auto &file:selected) files.push_back({file.target.uri,static_cast<int64_t>(file.rows),{file.bytes,file.sha256}});
            const auto result=cspark::append_published_s3(catalog,request,files,context.s3_prefix);
            for (const auto &file:selected) {
                cspark::NetworkClient worker(file.worker,300000);
                if (!worker.close_query(file.incarnation,file.identity.query_id)) throw std::runtime_error("Worker draining");
                worker.release_publication(file.incarnation,file.identity);
            }
            std::cout << "committed revision=" << result.revision << '\n';
            return 0;
        }
        // Native commit replay starts from a completed, validated table handoff;
        // it does not restore a master query, TaskSet, or Attempt checkpoint.
        if (argc == 4 && std::string(argv[1]) == "commit-published-fixture") {
            const std::filesystem::path job=argv[2];const std::string query=argv[3];
            const auto plan=cspark::load_plan(job/"execution.plan",query);
            const auto context=cspark::read_insert_context(job,query,plan);
            auto callbacks=cspark::insert_publication_callbacks(context,plan,true,true);
            const auto selected=cspark::read_remote_table_outputs(job/"table-output",plan.stages.back().legacy.output_schema,
                query,context.catalog,context.request.request_id,callbacks.confirm);
            std::vector<cspark::PublishedTableInputFile> files;
            for(const auto &file:selected)files.push_back({file.target.uri,static_cast<int64_t>(file.rows),{file.bytes,file.sha256}});
            cspark::CatalogClient catalog(context.catalog);
            const auto result=cspark::append_published_s3(catalog,context.request,files,context.s3_prefix);
            for(const auto &file:selected)try {
                cspark::NetworkClient worker(file.worker,500);
                if(!worker.close_query(file.incarnation,file.identity.query_id))throw std::runtime_error("Worker draining");
                worker.release_publication(file.incarnation,file.identity);
            }catch(const std::exception &e){std::cerr<<"committed; Worker publication cleanup pending: "<<e.what()<<'\n';}
            std::cout<<"committed revision="<<result.revision<<'\n';return 0;
        }
        if (argc == 8 && std::string(argv[1]) == "handoff-fixture") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto target = catalog.load("orders");
            cspark::ExecutionPlan plan;
            cspark::PlanStage stage; stage.operation = cspark::TaskOperation::WriteTable;
            stage.legacy.input_schema = cspark::raw_schema(); stage.legacy.output_schema = target.schema;
            stage.legacy.local_sql = "SELECT user_id, CAST(SUM(sin(i)) AS BIGINT) AS amount FROM input, range(100000000) r(i) WHERE i < amount GROUP BY user_id";
            stage.tasks = {{0, {{{}, {}, "s3://cspark-test/resume-fast.parquet", false}}, {0, 0}},
                           {1, {{{}, {}, "s3://cspark-test/resume-slow.parquet", false}}, {1, 0}}};
            plan.stages = {stage};
            cspark::test::RegisteredCoordinator coordinator(argv[3], {cspark::Endpoint::parse(argv[4])});
            cspark::InsertRecoveryContext context{coordinator.query_id(), cspark::Endpoint::parse(argv[2]), target.table_id,
                {"orders", target.revision, "remote-resume", 117, std::stoll(argv[7]), "",
                 std::filesystem::absolute(argv[5]).lexically_normal(), std::filesystem::absolute(argv[6]).lexically_normal()},
                 "s3", "s3://cspark-test/remote-resume"};
            cspark::save_insert_context(argv[3], context, plan);
            auto callbacks = cspark::insert_publication_callbacks(context, plan, false);
            coordinator.execute_table_remote(plan, callbacks.prepare, callbacks.confirm);
            return 0;
        }
        if (argc == 12 && (std::string(argv[1]) == "files" || std::string(argv[1]) == "published" || std::string(argv[1]) == "published-early")) {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            cspark::LocalAppendRequest request{"orders", std::stoll(argv[3]), argv[4], std::stoll(argv[5]),
                std::stoll(argv[6]), "", argv[7], argv[8]};
            std::ifstream input(argv[10]);
            if (!input) throw std::runtime_error("missing selected descriptors");
            std::vector<cspark::TableInputFile> files;
            std::string source, digest; int64_t rows; uint64_t bytes;
            while (input >> std::quoted(source) >> rows >> bytes >> std::quoted(digest))
                files.push_back({source, rows, {bytes, digest}});
            if (!input.eof()) throw std::runtime_error("invalid selected descriptors");
            if (std::string(argv[1]) == "published" || std::string(argv[1]) == "published-early") {
                const auto old = catalog.load(request.table, request.expected_revision);
                const std::string prefix = argv[9];
                const bool fresh = !catalog.write_state(request.request_id).has_value();
                if (fresh) catalog.begin_write({request.request_id, old.table_id, old.name, old.revision,
                    prefix + "/table.metadata.json", old.schema});
                std::vector<cspark::PublishedTableInputFile> remote;
                for (size_t i = 0; i < files.size(); ++i) {
                    const auto uri = prefix + "/worker-" + std::to_string(i) + ".parquet";
                    if (fresh) {
                        catalog.reserve_files(request.request_id, {uri});
                        cspark::publish_reserved_s3_file(catalog, request.request_id, files[i].source, uri, files[i].fingerprint);
                    }
                    remote.push_back({uri, files[i].rows, files[i].fingerprint});
                }
                if (fresh && request.request_id == "published-orphan") {
                    // Model an acknowledged losing Attempt and an uncertain upload.
                    const auto unused = prefix + "/unselected.parquet";
                    catalog.reserve_files(request.request_id, {unused, prefix + "/unconfirmed.parquet"});
                    cspark::publish_reserved_s3_file(catalog, request.request_id, files.front().source,
                        unused, files.front().fingerprint);
                }
                if (std::string(argv[1]) == "published-early") {
                    catalog.reserve_files(request.request_id, {prefix + "/unconfirmed.parquet"});
                    return 0; // Simulate loss before Coordinator creates operation.txt.
                }
                const auto result = std::string(argv[11]) == "overwrite" ?
                    cspark::overwrite_published_s3(catalog, request, remote, prefix) :
                    cspark::append_published_s3(catalog, request, remote, prefix);
                std::cout << "committed revision=" << result.revision << '\n';
                return 0;
            }
            const auto result = std::string(argv[11]) == "overwrite" ?
                cspark::overwrite_files_s3(catalog, request, files, argv[9]) : cspark::append_files_s3(catalog, request, files, argv[9]);
            std::cout << "committed revision=" << result.revision << '\n';
            return 0;
        }
        if (argc != 4) throw std::runtime_error("expected database UUID metadata URI");
        cspark::CatalogStore store(argv[1]);
        store.commit({"seed", argv[2], "orders", 0, argv[3], cspark::raw_schema()});
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
