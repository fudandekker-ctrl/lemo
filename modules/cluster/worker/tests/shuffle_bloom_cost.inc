// Included only by the timing target in the native network fixture.
void finish_cost_worker(Worker &worker, const std::string &case_id, const char *role) {
    rusage usage{};
    require(kill(worker.pid,SIGKILL)==0,"timing Worker exited early");
    int status = 0;
    pid_t done;
    do { done = wait4(worker.pid,&status,0,&usage); } while (done<0 && errno==EINTR);
    require(done==worker.pid,"cannot collect Worker usage");
    worker.pid = -1;
    require(WIFSIGNALED(status) && WTERMSIG(status)==SIGKILL,"unexpected Worker exit");
    const auto micros = [](timeval value) {return value.tv_sec*1000000LL+value.tv_usec;};
    std::cout << "BLOOM_USAGE " << case_id << ' ' << role << ' '
              << micros(usage.ru_utime)+micros(usage.ru_stime) << ' ' << usage.ru_maxrss << '\n';
}

void shuffle_bloom_cost(const fs::path &executable, const fs::path &root) {
    DuckDBExecutor oracle((root/"oracle-spill").string());
    const StorageSchema input{{1,"k",{},true},{2,"g",{},true},{3,"v",{},true}};
    struct Layout {
        std::string name, keys;
        unsigned groups;
    };
    const std::string repeated = "(i%256)*2 AS k, (i%32768)//256 AS g";
    const Layout layouts[] = {
        {"2048", repeated, 2048}, {"32768", repeated, 32768},
        {"null", "NULL::BIGINT AS k, i%32768 AS g", 32768},
        {"unique", "(i%32768)*2 AS k, 0::BIGINT AS g", 32768}
    };
    for (const auto &layout : layouts) {
        const bool control = layout.keys!=repeated;
        const auto source_path = root / ((control ? layout.name : "shared")+".parquet");
        const std::string values = "SELECT "+layout.keys+
            ", CASE WHEN i%17<>0 THEN (i*7919)%100003 END AS v FROM range(131072) t(i)";
        if (!fs::exists(source_path))
            oracle.query("COPY ("+values+") TO "+sql_string(source_path.string())+" (FORMAT PARQUET)");
        const auto modulus = std::to_string(control ? 32768 : layout.groups/256);
        for (const bool wide : {false,true}) {
            if (control && wide) continue;
            StorageSchema partial{{1,"k",{},true},{2,"g",{},true},{3,"n",{},true}};
            StorageSchema output{{1,"k",{},true},{2,"n",{},true}};
            if (wide) for (const auto *name : {"nn","lo","hi"}) {
                partial.push_back({uint32_t(partial.size()+1),name,{},true});
                output.push_back({uint32_t(output.size()+1),name,{},true});
            }
            const std::string extra = wide ? ", count(v) AS nn, min(v) AS lo, max(v) AS hi" : "";
            const std::string merge = wide ? ", sum(nn)::BIGINT AS nn, min(lo) AS lo, max(hi) AS hi" : "";
            const auto producer = compile("SELECT k,g%"+modulus+" AS g,count(*) AS n"+extra+
                " FROM lemo_fragment_input_1() GROUP BY 1,2 ORDER BY 1,2",{{1,"raw@1",input}},partial);
            for (const std::string condition : {"full","absent","present","outside"}) {
                const std::string filter = condition=="full" ? "" : condition=="absent" ? " WHERE k=201" :
                                           condition=="present" ? " WHERE k=200" : " WHERE k=65536";
                const auto consumer = compile("SELECT k,sum(n)::BIGINT AS n"+merge+
                    " FROM lemo_fragment_input_1()"+filter+" GROUP BY k",{{1,"map@1",partial}},output);
                const std::string expected = "SELECT k,count(*) AS n"+extra+" FROM ("+values+") src"+filter+" GROUP BY k";
                for (int order : {0,1}) for (int position : {0,1}) {
                    const std::string mode = order==position ? "baseline" : "no-bloom";
                    const std::string id = layout.name+"-"+(wide?"wide":"narrow")+"-"+
                                           condition+"-"+std::to_string(order)+"-"+mode;
                    const auto dir = root / id;
                    Worker writer(executable,dir/"writer",8*1024*1024,true,mode);
                    Worker reader(executable,dir/"reader",8*1024*1024,false,"baseline");
                    NetworkClient left(writer.endpoint,5000), right(reader.endpoint,5000);
                    uint64_t warm_bytes = 0;
                    for (unsigned round=0;round<=4;++round) {
                        const auto query = "timing-"+std::to_string(round);
                        const auto output_path = dir / (query+".parquet");
                        auto map = task(dir,query,0,producer,{{{},0,"file://"+source_path.string()}},{{}});
                        map.spec.output_ports = {{0,OutputLayout::Hash,1,0,1}};
                        const auto start = std::chrono::steady_clock::now();
                        left.submit(writer.incarnation,map);
                        const auto produced = success(writer,map);
                        const auto &file = produced.outputs.at(0);
                        const auto digest = left.output_hashes(writer.incarnation,produced).at(0);
                        const auto middle = std::chrono::steady_clock::now();
                        auto reduce = task(dir,query,1,consumer,{{file.path,file.bytes}},
                            {{writer.endpoint,key(produced),file.bytes,{},{},InputOrigin::ExchangeOutput}});
                        reduce.input_sha256.emplace(0,digest);
                        right.submit(reader.incarnation,reduce);
                        const auto result = success(reader,reduce);
                        right.download(key(result),result.outputs.at(0).bytes,output_path);
                        const auto end = std::chrono::steady_clock::now();
                        require(file.rows==layout.groups,"unexpected intermediate cardinality");
                        require(scalar(oracle,"WITH expected AS ("+expected+
                            "), actual AS (SELECT * FROM read_parquet("+sql_string(output_path.string())+
                            ")) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
                            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) diffs")==0,
                            "two-stage aggregate differs from direct grouping");
                        if (!round) warm_bytes = file.bytes;
                        require(file.bytes==warm_bytes,"unstable Shuffle size");
                        if (!round) {
                            const auto block = dir/"block.parquet";
                            left.download(key(produced),file.bytes,block);
                            const auto path = sql_string(block.string());
                            const auto filters = scalar(oracle,"SELECT count(bloom_filter_offset) FROM parquet_metadata("+path+")");
                            const auto key_filters = scalar(oracle,"SELECT count(bloom_filter_offset) FROM parquet_metadata("+path+
                                ") WHERE path_in_schema='k'");
                            require(mode=="baseline" ? (control || key_filters==1) : filters==0,
                                    "unexpected Shuffle Bloom metadata");
                            std::cout << "BLOOM_METADATA " << id << ' ' << filters << ' ' << key_filters << '\n';
                            if (!control && mode=="baseline")
                                require(scalar(oracle,"SELECT count(*) FROM parquet_bloom_probe("+path+
                                    ",'k','201') WHERE bloom_filter_excludes")==1,"missing in-range probe control");
                        }
                        const auto ns = [](auto elapsed) { return std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count(); };
                        std::cout << "BLOOM_COST " << id << ' ' << round << ' ' << file.bytes << ' '
                                  << ns(middle-start) << ' ' << ns(end-middle) << ' ' << ns(end-start) << '\n';
                        const auto deadline = std::chrono::steady_clock::now()+5s;
                        while (!right.close_query(reader.incarnation,query) || !left.close_query(writer.incarnation,query)) {
                            require(std::chrono::steady_clock::now()<deadline,"timing query cleanup stalled");
                            std::this_thread::sleep_for(1ms);
                        }
                    }
                    finish_cost_worker(reader,id,"reader");
                    finish_cost_worker(writer,id,"writer");
                }
            }
        }
    }
}
