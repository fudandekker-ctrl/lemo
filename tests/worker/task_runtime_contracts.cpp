#include "../../src/worker/task_runtime.hpp"
#include <stdexcept>

namespace cspark::test {
namespace {
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class Action> void rejects(Action action) {
    try {action();}catch(const std::exception &) {return;}
    throw std::runtime_error("Task runtime accepted an invalid transition");
}
}
void task_runtime_contracts() {
    using worker_detail::TaskRuntime;
    TaskRuntime runtime;
    TaskRuntime::Admission gate{false,true,false,true,"registered",1,7};
    RemoteTask task;task.spec.identity={"runtime",0,0,0};task.registration=gate.registration;
    const auto key=remote_task_key(task.spec.identity);
    const auto context=[](auto &entry,const auto &) {entry.log_context=std::make_shared<const LogContext>();};
    auto accepted=runtime.admit_locked(task,"canonical",gate,context);
    check(accepted.inserted && accepted.entry->resource_revision==7 && runtime.queued_locked()==1,
        "admission did not atomically register receipt and slot");
    // Replay remains accepted when capacity/configuration no longer admits new work.
    gate.resource_ready=false;
    const auto replay=runtime.admit_locked(task,"canonical",gate,context);
    check(!replay.inserted && replay.entry==accepted.entry && runtime.queued_locked()==1,"retry enqueued a second execution");
    rejects([&] {runtime.admit_locked(task,"conflict",gate,context);});
    auto other=task;other.spec.identity.task_id=1;
    rejects([&] {runtime.admit_locked(other,"other",gate,context);});
    auto running=runtime.start_next_locked();
    check(running==accepted.entry && runtime.running_locked()==1 && runtime.total_executions_locked()==1,
        "dispatch did not account exactly one execution");
    const auto cancel=runtime.cancel_locked(key);
    check(cancel.state=="accepted" && !cancel.queued && running->state()=="running" && runtime.active_locked().size()==1,
        "running cancellation released execution before unwind");
    runtime.fail_locked(*running,TaskRuntime::Failure::FetchFailed,"bad input",3);
    check(running->state()=="cancelled" && running->failed_input==3 && running->detail=="bad input",
        "cancellation lost fetch identity or terminal outcome");
    runtime.execution_exited_locked(*running);
    check(runtime.active_locked().empty() && running->artifacts->cleanup_pending && runtime.receipts_locked().count(key),
        "execution exit discarded cleanup ownership or replay receipt");
    rejects([&] {runtime.forget_cleaned_locked(key);});
    check(!runtime.admit_locked(task,"canonical",gate,context).inserted,"terminal replay used new admission");
    // Reader/file lifetime remains independent of the execution slot. Failed
    // cleanup leaves artifacts attached and therefore cannot acknowledge removal.
    running->artifacts->metadata_readers=1;
    rejects([&] {runtime.forget_cleaned_locked(key);});
    running->artifacts->metadata_readers=0;
    running->artifacts.reset();runtime.forget_cleaned_locked(key);
    check(!runtime.receipts_locked().count(key),"successful cleanup retained receipt");
    gate.resource_ready=false;
    auto precancelled=task;precancelled.spec.identity.task_id=2;
    const auto prekey=remote_task_key(precancelled.spec.identity);
    runtime.cancel_locked(prekey);
    auto before_submit=runtime.admit_locked(precancelled,"pre",gate,context).entry;
    check(before_submit->state()=="cancelled" && !before_submit->execution && runtime.active_locked().empty() && !runtime.has_queued_locked(),
        "cancel-before-submit consumed a slot or queued execution");
    gate.resource_ready=true;
    auto success=runtime.admit_locked(task,"canonical",gate,context).entry;
    runtime.start_next_locked();runtime.succeed_locked(*success);
    check(runtime.cancel_locked(key).state=="terminal" && !success->cancelled() && success->state()=="succeeded",
        "CancelTask overwrote a published success");
    runtime.execution_exited_locked(*success);
    auto queued_task=task;queued_task.spec.identity.task_id=3;
    auto queued=runtime.admit_locked(queued_task,"queued",gate,context).entry;
    runtime.close_query_locked("runtime");
    check(success->state()=="succeeded" && success->cancelled() && queued->state()=="cancelled" &&
        runtime.active_locked().empty() && !runtime.has_queued_locked(),"query closure changed terminal success or retained queued admission");
    rejects([&] {runtime.admit_locked(task,"canonical",gate,context);});
    runtime.reap_marks_locked(worker_detail::CancellationMarks::Clock::now()+worker_detail::CancellationMarks::retention);
    check(runtime.query_closed_locked("runtime"),"expired mark forgot still-pending cleanup");
    // Mark expiry is independent of pending cleanup and uses the existing TTL.
    while(!runtime.receipts_locked().empty()) {
        const auto first=runtime.receipts_locked().begin();
        const auto cleaned_key=first->first;
        first->second->artifacts.reset();runtime.forget_cleaned_locked(cleaned_key);
    }
    runtime.query_cleaned_locked("runtime");
    check(!runtime.query_closed_locked("runtime"),"completed cleanup retained expired closure mark");
    {
        TaskRuntime queued_runtime;
        const auto entry=queued_runtime.admit_locked(task,"queued-cancel",gate,context).entry;
        const auto cancelled=queued_runtime.cancel_locked(key);
        check(cancelled.queued && entry->state()=="cancelled" && !entry->execution &&
            !queued_runtime.has_queued_locked() && queued_runtime.active_locked().empty(),
            "queued cancellation left execution eligible for dispatch");
        check(!queued_runtime.cancel_locked(key).queued,"repeated cancellation emitted a second queued transition");
        TaskRuntime expired_mark;
        expired_mark.cancel_locked(key);
        expired_mark.reap_marks_locked(worker_detail::CancellationMarks::Clock::now()+worker_detail::CancellationMarks::retention);
        check(expired_mark.admit_locked(task,"after-ttl",gate,context).entry->state()=="queued",
            "expired pre-submit cancellation became permanent history");
    }
    TaskRuntime generations;
    auto old=generations.admit_locked(task,"old",gate,context).entry;
    generations.start_next_locked();
    unsigned retired=0;
    generations.retire_registration_locked("replacement",[&](const auto &query) {check(query=="runtime","wrong retiring query");++retired;});
    check(retired==1 && old->cancelled() && old->registration_retired() && old->is_active(),
        "registration retirement forgot running execution");
    generations.fail_locked(*old,TaskRuntime::Failure::Lost,"retired");generations.execution_exited_locked(*old);
    check(old->state()=="cancelled" && generations.active_locked().empty() && generations.receipts_locked().size()==1,
        "registration retirement discarded pending artifact cleanup");
    TaskRuntime stopping;
    auto queued_stop=stopping.admit_locked(task,"shutdown",gate,context).entry;
    stopping.shutdown_locked();
    check(queued_stop->state()=="cancelled" && queued_stop->artifacts->cleanup_pending && stopping.active_locked().empty(),
        "shutdown lost queued cleanup responsibility");
    gate.stopping=true;
    rejects([&] {stopping.admit_locked(task,"shutdown",gate,context);});
}
} // namespace cspark::test
