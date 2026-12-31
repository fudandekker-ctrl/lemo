#pragma once
// Included inside native_aqe_rdd_execution_test.cpp's anonymous namespace,
// after compile/Observation/FileBackedShuffleFixture. Test-only fault injection;
// production observers and publication hooks remain unchanged.
struct FinalResultLoss {
    uint32_t stage=0, port=0;
    std::vector<std::pair<fs::path,std::string>> workers;
    std::optional<TaskIdentity> removed;
    std::vector<std::shared_ptr<const Materialization>> completed;
    std::vector<TaskIdentity> invalidated;
};
class FinalResultLossObserver final : public AdaptiveMaterializationObserver {
public:
    FinalResultLossObserver(std::unique_ptr<AdaptiveMaterializationObserver> next,
            std::shared_ptr<FinalResultLoss> loss)
        : next_(std::move(next)),loss_(std::move(loss)) {}
    void completed(uint32_t stage,std::shared_ptr<const Materialization> source) override {
        next_->completed(stage,source);
        if(stage!=loss_->stage)return;
        check(source && source->statistics.stage_id==stage && source->generation,
            "final-result loss preceded original completed materialization");
        loss_->completed.push_back(source);
        if(loss_->removed)return;
        // ArtifactLifecycle publishes /objects/<key> in the manifest. Resolve
        // that exact receipt to the real file-backed Worker fixture location;
        // never unlink the wire display path or an unrelated producer file.
        for(const auto &manifest:source->blocks.producers)for(const auto &file:manifest->outputs) {
            if(file.port!=loss_->port || !file.rows || !file.bytes)continue;
            const auto &identity=manifest->identity;
            check(identity.stage_id==stage && identity.query_id==source->statistics.query_id &&
                identity.attempt_id==0,"final-result loss selected another query/Attempt");
            check(std::find(source->statistics.selected.begin(),source->statistics.selected.end(),identity)!=
                source->statistics.selected.end(),"final-result loss did not select an accepted Attempt");
            size_t owners=0;fs::path actual;
            for(const auto &worker:loss_->workers) {
                const auto path=worker.first/"tmp"/("session-"+worker.second)/"tasks"/remote_task_key(identity)/
                    "output"/output_file_name(file.port,file.partition);
                if(fs::is_regular_file(path)) {actual=path;++owners;}
            }
            check(owners==1 && fs::file_size(actual)==file.bytes,
                "final-result loss has no unique actual file-backed selected payload");
            check(fs::remove(actual),"cannot remove actual completed final result payload");
            loss_->removed=identity;
            return;
        }
        check(false,"final-result loss found no nonempty actual result payload");
    }
    void invalidated(const TaskIdentity &identity,const std::string &reason) override {
        next_->invalidated(identity,reason);
        if(identity.stage_id==loss_->stage)loss_->invalidated.push_back(identity);
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
            std::shared_ptr<const Materialization> current,uint32_t port) override {
        return next_->shuffle_statistics(std::move(current),port);
    }
    void close(std::exception_ptr error) override { next_->close(error); }
private:
    const std::unique_ptr<AdaptiveMaterializationObserver> next_;
    const std::shared_ptr<FinalResultLoss> loss_;
};
void final_result_recovery(const Directory &directory,QueryResultDelivery delivery=QueryResultDelivery::LocalFile) {
    const bool remote=delivery==QueryResultDelivery::RemotePartitions;
    const auto suffix=std::string(remote?"remote":"local");
    DuckDBExecutor oracle((directory.path/("final-result-oracle-"+suffix)).string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    auto built=compile(fixed,{});
    check(built.execution.query.adaptive && built.execution.query.adaptive->materialization_observer &&
        built.runtime.expired(),
        "final-result fixture lost its Exchange factory or retained compilation Runtime after collection");
    FileBackedShuffleFixture file_outputs;
    const auto first_root=directory.path/("final-result-worker-a-"+suffix),
        second_root=directory.path/("final-result-worker-b-"+suffix);
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",first_root);
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",second_root);
    file_outputs.restore();first.start();second.start();
    auto loss=std::make_shared<FinalResultLoss>();
    loss->stage=built.execution.query.result_stage;loss->port=built.execution.query.result_port;
    loss->workers={{first_root,first.incarnation()},{second_root,second.incarnation()}};
    auto adaptive=std::make_shared<AdaptivePhysicalPlan>(*built.execution.query.adaptive);
    const auto original=adaptive->materialization_observer;
    check(bool(original),"final-result recovery lacks original concrete-stage observer");
    adaptive->materialization_observer=[original,loss](std::shared_ptr<const ExecutionPlanSnapshot> definition,
            std::shared_ptr<const AdaptiveControllerContext> controller) {
        return std::make_unique<FinalResultLossObserver>(original(std::move(definition), std::move(controller)),loss);
    };
    built.execution.query.adaptive=std::move(adaptive);
    const auto job_path=directory.path/("final-result-recovery-"+suffix);
    {
        test::RegisteredCoordinator coordinator(job_path,{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute_result(built.execution.query,delivery);
        const auto attempts=coordinator.attempts();
        source_job_completed(*built.observed,attempts,1);
        check(loss->removed && loss->completed.size()==2 &&
            loss->completed.back()->generation>loss->completed.front()->generation,
            "final-result fetch loss did not create a fresh completed selected generation");
        check(std::find(loss->invalidated.begin(),loss->invalidated.end(),*loss->removed)!=loss->invalidated.end(),
            "final-result fetch loss did not invalidate the exact selected Attempt");
        const auto &observed=*built.observed;
        check(observed.jobs.size()==1 && observed.registered_rounds.size()==1 &&
            observed.jobs.front()->final_stage->native_round() &&
            *observed.jobs.front()->final_stage->native_round()>observed.registered_rounds.front(),
            "final-result retry replaced the actual source Job or did not observe a new master round");
        const auto &receipts=observed.job_receipts.front();
        check(receipts.size()==1 && receipts.front().selected->identity.task_id==loss->removed->task_id &&
            receipts.front().selected->identity.stage_id==loss->removed->stage_id &&
            receipts.front().selected->identity.query_id==loss->removed->query_id &&
            receipts.front().selected->identity.attempt_id==loss->removed->attempt_id+1 &&
            loss->completed.back()->statistics.selected==std::vector<TaskIdentity>{receipts.front().selected->identity},
            "native Job published the lost Attempt or omitted the exact current final receipt");
        size_t maps=0,finals=0,invalidated=0;
        for(const auto &attempt:attempts) {
            if(attempt.identity.stage_id!=loss->stage) {
                check(attempt.identity.attempt_id==0,"final-result fetch loss recomputed an intact source map");
                if(attempt.state=="selected")++maps;
            } else {
                check(attempt.state!="fetch_failed" && attempt.state!="invalid_result",
                    "final-result injection happened before original Task selection");
                if(attempt.state=="selected")++finals;
                if(attempt.state=="invalidated" && attempt.identity==*loss->removed)++invalidated;
            }
        }
        check(maps==3 && finals==1 && invalidated==1,"final-result recovery changed source reuse or exact result retry domain");
        std::string actual;
        std::set<std::pair<std::string,std::string>> retained_owners;
        if(remote) {
            check(result.remote_files.size()==receipts.size(),
                "retained final recovery omitted or duplicated a current nonempty result receipt");
            std::set<uint32_t> outputs;
            std::string paths;
            for(size_t i=0;i<result.remote_files.size();++i) {
                const auto &file=result.remote_files[i];
                check(file.identity==receipts.at(i).selected->identity && file.output<receipts.at(i).selected->outputs.size() &&
                    outputs.insert(receipts.at(i).output_id).second && file.bytes && !file.key.empty(),
                    "retained final recovery selected a stale, foreign or empty output receipt");
                const auto &selected=receipts.at(i).selected->outputs.at(file.output);
                check(selected.port==loss->port && selected.rows && selected.bytes==file.bytes,
                    "retained final recovery receipt changed the actual selected result payload");
                const auto path=directory.path/("final-result-download-"+suffix+"-"+std::to_string(i)+".parquet");
                NetworkClient(file.owner,30000).download(file.key,file.bytes,path);
                const auto fingerprint=fingerprint_local_file(path);
                check(fingerprint.bytes==file.bytes && fingerprint.sha256==file.sha256,
                    "retained final recovery download differs from its real immutable bytes/SHA receipt");
                const auto &snapshot=*receipts.at(i).definition;
                const auto &stages=snapshot.plan().stages;
                const auto stage=std::find_if(stages.begin(),stages.end(),[&](const auto &value) {
                    return value.id==file.identity.stage_id;
                });
                check(stage!=stages.end(),"retained final recovery receipt has no actual current Stage");
                const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &value) {
                    return value.id==file.identity.task_id;
                });
                check(task!=stage->tasks.end(),"retained final recovery receipt has no actual current Task");
                const auto frozen=native_output_fragment(plan_native_fragment(*stage,*task),loss->port).output_schema;
                const auto schema=discover_parquet_table({path}).schema;
                check(schema.size()==frozen.size(),"retained final recovery downloaded schema width changed");
                for(size_t column=0;column<schema.size();++column)
                    check(schema[column].name==frozen[column].name && scalar_storage_type(schema[column].type)==frozen[column].type,
                        "retained final recovery downloaded schema differs from the current selected Task definition");
                if(!paths.empty())paths+=',';
                paths+=sql_string(path.string());
                retained_owners.emplace(file.owner.str(),file.incarnation);
            }
            actual="SELECT * FROM read_parquet(["+paths+"])";
        } else {
            check(result.remote_files.empty(),"LocalFile final recovery acquired unrequested retained output");
            actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
        }
        const auto expected="SELECT key,count(value),count(*) FROM "+source+" GROUP BY key";
        check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
            "final-result fetch recovery changed complete NULL/duplicate aggregate result bag");
        std::ifstream log(job_path/"events.log");
        check(bool(log),"final-result recovery event log missing");
        const std::string events((std::istreambuf_iterator<char>(log)),{});
        const auto reason=remote?"final result retention unavailable; DAGScheduler resubmission":
            "final Worker output unavailable; DAGScheduler resubmission";
        check(events.find(reason)!=std::string::npos,
            "final-result recovery did not cross its original terminal delivery resubmission path");
        for(const auto &owner:retained_owners)
            check(NetworkClient(Endpoint::parse(owner.first),30000).release_results(owner.second,loss->removed->query_id),
                "retained final recovery did not release its actual Worker result lease");
        check(observed.created==1 && observed.closed==1,"final-result retry leaked or replaced its original observer");
        std::cout<<"NATIVE_JOB_FINAL_RESULT_RECOVERY delivery="<<suffix
            <<" maps=3 final_current_selected=1 final_invalidated=1 publication_receipts=1 generations="
            <<loss->completed.front()->generation<<"->"<<loss->completed.back()->generation<<'\n';
    }
    std::weak_ptr<const scheduler::ActiveJob> released=built.observed->jobs.front();
    built.observed->jobs.clear();
    check(released.expired(),"final-result recovery retained source Job after coordinator detach");
}
