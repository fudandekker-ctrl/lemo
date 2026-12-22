#include "../src/task_runtime.hpp"
#include "lemo/transport/endpoint.hpp"
#include <stdexcept>
#include <future>
#include <mutex>

namespace lemo::test {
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
    check(accepted.inserted && accepted.entry && accepted.entry->resource_revision==7 && runtime.queued_locked()==1,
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
    runtime.fail_locked(*running,{TaskFailureCategory::Fetch,"bad input",3,{}});
    check(running->state()=="cancelled" && !running->failure && running->cancellation_reason=="bad input",
        "cancellation retained failure facts or lost its original cause");
    runtime.execution_exited_locked(*running);
    check(runtime.active_locked().empty() && running->artifacts && running->artifacts->cleanup_pending_locked() && runtime.receipts_locked().count(key),
        "execution exit discarded cleanup ownership or replay receipt");
    rejects([&] {runtime.forget_cleaned_locked(key);});
    check(!runtime.admit_locked(task,"canonical",gate,context).inserted,"terminal replay used new admission");
    // Reader/file lifetime remains independent of the execution slot. Failed
    // cleanup leaves artifacts attached and therefore cannot acknowledge removal.
    rejects([&] {runtime.forget_cleaned_locked(key);});
    running->artifacts.reset();runtime.forget_cleaned_locked(key);
    check(!runtime.receipts_locked().count(key),"successful cleanup retained receipt");
    gate.resource_ready=false;
    auto precancelled=task;precancelled.spec.identity.task_id=2;
    const auto prekey=remote_task_key(precancelled.spec.identity);
    runtime.cancel_locked(prekey);
    auto before_submit=runtime.admit_locked(precancelled,"pre",gate,context).entry;
    check(before_submit && before_submit->state()=="cancelled" && !before_submit->execution && runtime.active_locked().empty() && !runtime.has_queued_locked(),
        "cancel-before-submit consumed a slot or queued execution");
    const auto cancelled_replay = runtime.admit_locked(precancelled, "pre", gate, context);
    check(!cancelled_replay.inserted && cancelled_replay.entry == before_submit && before_submit->cancelled() &&
        before_submit->artifacts && before_submit->artifacts->cleanup_pending_locked() &&
        !runtime.cancel_locked(prekey).queued, "pre-cancelled replay lost cancellation or cleanup ownership");
    gate.resource_ready=true;
    // Publication, execution exit and artifact reclamation are separate events.
    // Exercise the gap directly rather than racing a live execution thread.
    for (const bool close_after_publication : {false, true}) {
        TaskRuntime publication;
        auto published=publication.admit_locked(task,"published",gate,context).entry;
        check(published && publication.has_queued_locked(),"publication admission returned no queued receipt");
        publication.start_next_locked();
        publication.succeed_locked(*published);
        const auto artifacts=published->artifacts;
        check(artifacts && published->state()=="succeeded" && published->is_active() &&
            publication.running_locked()==1 && publication.active_locked().size()==1,
            "publication released the execution slot before unwind");
        check(!publication.admit_locked(task,"published",gate,context).inserted &&
            publication.total_executions_locked()==1 && !publication.has_queued_locked(),
            "published replay consumed another slot or queued another execution");
        if (close_after_publication) publication.close_query_locked(task.spec.identity.query_id);
        auto next=task;next.spec.identity.query_id="next-query";
        bool busy=false;
        try {publication.admit_locked(next,"next",gate,context);}
        catch (const WorkerBusy &) {busy=true;}
        check(busy && !publication.has_queued_locked() && publication.receipts_locked().size()==1,
            "new work entered a single-slot Worker before published execution exited");
        check(published->state()=="succeeded" && published->artifacts==artifacts &&
            published->is_active(),"query closure discarded published execution or artifacts");
        publication.execution_exited_locked(*published);
        check(!published->execution && publication.running_locked()==0 &&
            publication.active_locked().empty() && published->artifacts==artifacts &&
            artifacts->cleanup_pending_locked() && publication.receipts_locked().count(key),
            "execution exit confused slot release with artifact reclamation");
        rejects([&] {publication.forget_cleaned_locked(key);});
        const auto admitted=publication.admit_locked(next,"next",gate,context);
        check(admitted.inserted && publication.queued_locked()==1 &&
            published->artifacts==artifacts && publication.receipts_locked().count(key),
            "pending artifact cleanup blocked slot reuse or lost the original receipt");
    }
    auto success=runtime.admit_locked(task,"canonical",gate,context).entry;
    check(success && runtime.has_queued_locked(),"success admission returned no queued receipt");
    runtime.start_next_locked();runtime.succeed_locked(*success);
    check(runtime.cancel_locked(key).state=="terminal" && !success->cancelled() && success->state()=="succeeded",
        "CancelTask overwrote a published success");
    runtime.execution_exited_locked(*success);
    auto queued_task=task;queued_task.spec.identity.task_id=3;
    auto queued=runtime.admit_locked(queued_task,"queued",gate,context).entry;
    check(!runtime.close_query_locked("runtime") && !runtime.close_query_locked("runtime"),
        "close acknowledged cleanup before reaper confirmation");
    check(success->state()=="succeeded" && success->cancelled() && queued && queued->state()=="cancelled" &&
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
        check(cancelled.queued && entry && entry->state()=="cancelled" && !entry->execution &&
            entry->cancelled() && entry->artifacts && entry->artifacts->cleanup_pending_locked() &&
            !queued_runtime.has_queued_locked() && queued_runtime.active_locked().empty(),
            "queued cancellation left execution eligible for dispatch");
        check(!queued_runtime.cancel_locked(key).queued,"repeated cancellation emitted a second queued transition");
        TaskRuntime expired_mark;
        expired_mark.cancel_locked(key);
        expired_mark.reap_marks_locked(worker_detail::CancellationMarks::Clock::now()+worker_detail::CancellationMarks::retention);
        const auto after_ttl=expired_mark.admit_locked(task,"after-ttl",gate,context).entry;
        check(after_ttl && after_ttl->state()=="queued",
            "expired pre-submit cancellation became permanent history");
    }
    {
        TaskRuntime closure;
        check(!closure.close_query_locked("empty") && !closure.close_query_locked("empty"),
            "first/replayed close bypassed background cleanup ownership");
        closure.query_cleaned_locked("empty");
        check(closure.close_query_locked("empty") && closure.close_query_locked("empty") &&
            closure.closing_queries_locked().empty(),"completed closure replay requeued cleanup");
    }
    {
        TaskRuntime concurrent;
        auto admission=gate;admission.slots=2;
        auto first=concurrent.admit_locked(task,"active-close",admission,context).entry;
        auto pending_task=task;pending_task.spec.identity.task_id=9;
        auto pending=concurrent.admit_locked(pending_task,"queued-close",admission,context).entry;
        check(first && pending && concurrent.has_queued_locked(),"concurrent admission returned no queued receipts");
        concurrent.start_next_locked();
        std::mutex state;
        const auto close=[&] {std::lock_guard<std::mutex> lock(state);return concurrent.close_query_locked("runtime");};
        auto one=std::async(std::launch::async,close),two=std::async(std::launch::async,close);
        check(!one.get() && !two.get() && first && pending && first->cancelled() && first->is_active() &&
            pending->state()=="cancelled" && !pending->execution && !concurrent.has_queued_locked(),
            "concurrent close lost running cancellation or queued cleanup ownership");
        concurrent.fail_locked(*first,{TaskFailureCategory::Execution,"cancelled during close",{}, {}});
        concurrent.execution_exited_locked(*first);
        check(first->state()=="cancelled" && concurrent.active_locked().empty() &&
            concurrent.receipts_locked().size()==2 && !concurrent.close_query_locked("runtime"),
            "execution exit acknowledged pending artifact cleanup");
        first->artifacts.reset();pending->artifacts.reset();
        concurrent.forget_cleaned_locked(key);concurrent.forget_cleaned_locked(remote_task_key(pending_task.spec.identity));
        concurrent.query_cleaned_locked("runtime");
        check(concurrent.close_query_locked("runtime"),"concurrent close never reached confirmed cleanup");
    }
    TaskRuntime generations;
    auto old=generations.admit_locked(task,"old",gate,context).entry;
    check(old && generations.has_queued_locked(),"generation admission returned no queued receipt");
    generations.start_next_locked();
    unsigned retired=0;
    generations.retire_registration_locked("replacement",[&](const auto &query) {check(query=="runtime","wrong retiring query");++retired;});
    check(retired==1 && old && old->cancelled() && old->registration_retired() && old->is_active(),
        "registration retirement forgot running execution");
    generations.fail_locked(*old,{TaskFailureCategory::Infrastructure,"retired",{}, {}});generations.execution_exited_locked(*old);
    check(old->state()=="cancelled" && generations.active_locked().empty() && generations.receipts_locked().size()==1,
        "registration retirement discarded pending artifact cleanup");
    TaskRuntime stopping;
    auto queued_stop=stopping.admit_locked(task,"shutdown",gate,context).entry;
    stopping.shutdown_locked();
    check(queued_stop && queued_stop->state()=="cancelled" && queued_stop->artifacts && queued_stop->artifacts->cleanup_pending_locked() && stopping.active_locked().empty(),
        "shutdown lost queued cleanup responsibility");
    gate.stopping=true;
    rejects([&] {stopping.admit_locked(task,"shutdown",gate,context);});
}
} // namespace lemo::test
