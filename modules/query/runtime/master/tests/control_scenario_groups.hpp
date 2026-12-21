#pragma once
// Each control-plane group owns its original calls and independent fixture directories.
void run_control_group(const fs::path &root, const std::string &group) {
    if (group == "submit-unknown") {
        registered_unknown_submission();
        single_slot_unknown_submission(false,false);
        single_slot_unknown_submission(true,false);
        single_slot_unknown_submission(true,true);
        single_slot_unknown_submission(true,false,true);
        single_slot_unknown_submission(true,false,false,true);
    }
    else if (group == "events") scheduler_event_contracts();
    else if (group == "offer-alignment") offer_alignment_contracts();
    else if (group == "result-cost") remote_result_cost(root/"result-cost");
    else if (group == "busy") { busy_admission_contracts(); busy_admission_rpc(root/"busy-rpc"); }
    else if (group == "result-progress") {
        result_progress_probe();
    }
    else if (group == "batch-finalization") {
        batch_finalization_probe();
    }
    else if (group == "dispatch-timing") {
        dispatch_timing_contract();
    }
    else if (group == "pipeline") {
        dispatch_budget_contract();
        dispatch_pipeline_contract(root/"pipeline");
        cancelled_pipeline_preparation();
        target_binding_reservation_contract();
    }
    else if (group == "scheduling") {
        reducer_locality_contract();
        mapper_locality_snapshot_contract();
        optional_preparation_contract();
        scheduling_cycle(root / "cycle");
        offer_batch_contract();
        offer_batch_equivalence();
        offer_batch_mock();
        capability_snapshot_query(root / "capability-snapshot");
        taskset_offers(root / "taskset-offers");
        query_dag_progress();
        pending_offer_bound(root / "pending-offer-bound");
        detached_readiness(root / "detach-ready");
        completed_readiness(root / "completed-ready");
        global_progress(root / "global-submit-result",false);
        global_progress(root / "global-prepare-status",true);
        global_progress(root / "global-cancel",0,true);
        global_progress(root / "global-cancel-preparation",1,true);
        global_progress(root / "global-cancel-validation",2,true);
        fifo(); backend_close(root / "close"); parallel_query_close();
    }
    else if (group == "callbacks") {
        async_completion_notification();
        callback_scheduler(root / "callback-scheduler");
        dispatch_fence_contract();
        dispatch_retry(root / "dispatch-retry", false);
        dispatch_retry(root / "dispatch-cancel-retry", true);
        asynchronous_worker_client(root / "async-client");
        registered_capability_submission(root / "registered-client");
        coordinator_dispatch(root / "coordinator-dispatch");
        for (unsigned scenario=0;scenario<5;++scenario)
            coordinator_registered_capabilities(root/ ("coordinator-capability-"+std::to_string(scenario)),scenario);
        callback_concurrency(root / "pipeline-callback-concurrency");
        cancel_result_read(root / "cancel-read");
        failed_result_read(root / "failed-read");
    }
    else if (group == "status") {
        detached_status_progress();
        pushed_task_status(root/"pushed-status");
        sparse_task_events(root / "sparse-events");
        event_deadlines(root / "notice-deadline", false);
        event_deadlines(root / "admission-deadline", true);
        event_deadlines(root / "runtime-unbounded", false, true);
        event_deadlines(root / "admission-unbounded", true, true);
        event_deadlines(root / "execution-only", false, false, true);
        event_deadlines(root / "admission-only", true, false, true);
        event_deadlines(root / "no-deadlines-running", false, true, true);
        event_deadlines(root / "no-deadlines-waiting", true, true, true);
        indexed_status_queries(root / "indexed-status");
    }
    else if (group == "recovery") {
        dag_scheduling(root / "optional-preparation",RecoveryScenario::None,true);
        successful_round_resets_failures(root / "reset-failures");
        dag_scheduling(root / "stage-failure-budget",RecoveryScenario::SingleLoss,false,3);
        stage_retry_budgets(root/"stage-retry-budgets");
        fetch_failure_recovery_contracts(root/"fetch-failure-recovery");
        for(auto scenario : {RecoveryScenario::None,RecoveryScenario::Preselected,RecoveryScenario::SingleLoss,
            RecoveryScenario::StaleConsumer,RecoveryScenario::ConcurrentConsumers,RecoveryScenario::Cancel,
            RecoveryScenario::WorkerLoss,RecoveryScenario::WorkerLossNoDemand,RecoveryScenario::SharedOutputLoss,RecoveryScenario::SharedSingleOutputLoss})
            dag_scheduling(root / ("managed-dag-"+std::to_string(static_cast<int>(scenario))),scenario);
        delayed_stage_validation(root / "delayed-stage-validation");
        delayed_stage_validation(root / "delayed-stage-read", true);
        membership_loss_classification(); membership_reclamation(); selected_worker_loss(root / "batch-loss");
        for(unsigned scenario=0;scenario<4;++scenario)
            retirement_admission_contract(scenario);
        retired_rounds(root / "retire",false);
        retired_rounds(root / "executor-loss",true);
        retired_rounds(root / "retire-unbounded",false,true);
        retired_rounds(root / "loss-unbounded",true,true);
    }
    else if (group == "pushed-status") pushed_task_status(root/"pushed-status");
    else throw std::invalid_argument("unknown control-plane group");
}
