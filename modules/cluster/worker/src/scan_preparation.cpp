#include "scan_preparation.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <sstream>
#include <iostream>

namespace lemo::worker_detail {
void prepare_optional_scan_inputs(const RemoteTask &request, BroadcastInputCache &cache, ShuffleReadBudget &budget,
    const std::shared_ptr<ShuffleTaskInputs> &runtime, const CancellationContext &check,
    const LogContext &context, const LocalShuffleInputResolver &local) {
    validate_scan_key_domains(request.scan_keys,request.spec);
    uint32_t auxiliary_index=UINT32_MAX;
    for (const auto &domain:request.scan_keys) {
        check();
        const auto started=std::chrono::steady_clock::now();
        RemoteTask input;input.spec.identity=request.spec.identity;
        BroadcastObject object;object.schema=domain.schema;
        std::ostringstream identity;
        identity << "scan-key-domain-v1";
        for (const auto &block:domain.blocks) {
            const auto index=static_cast<uint32_t>(input.files.size());
            input.files.push_back(block.file);input.spec.inputs.push_back({{},block.file.bytes,{},block.empty});
            BroadcastBlock proof{index,block.producer,block.incarnation,block.port,block.partition};
            if (block.empty) object.empty_blocks.push_back(std::move(proof));
            else {object.blocks.push_back(std::move(proof));input.input_sha256.emplace(index,block.sha256);}
            identity << ' ' << remote_task_key(block.producer) << ' ' << block.port << ' ' << block.partition;
        }
        object.id=fingerprint_bytes(identity.str()).sha256;object.version=broadcast_version(input,object);
        PreparedScanKeyDomain prepared{domain.target_port,domain.target_column,domain.key_column,domain.schema,{},object.blocks.empty()};
        try {
            auto lease=cache.acquire(input,object,budget,runtime->store,check,context,local);
            if (!lease) continue;
            for (auto &block:lease->blocks) {
                auto wrapper=std::make_shared<ShuffleInputBlock>();
                const auto backing=block.local?block.local:block.memory;
                if (backing) {
                    wrapper->physical_identity=backing->physical_identity;wrapper->bytes=backing->bytes;
                    wrapper->memory=backing->memory;wrapper->local=backing->local;
                    wrapper->read_at=backing->read_at;
                    wrapper->snapshot=backing->snapshot;
                } else {
                    wrapper->physical_identity=block.physical_identity;
                    wrapper->local.file=block.path;wrapper->bytes=std::filesystem::file_size(block.path);
                    wrapper->local.bytes=wrapper->bytes;wrapper->local.hold=block.hold;
                }
                wrapper->memory_lease=block.hold;wrapper->check_cancelled=check;
                runtime->add(auxiliary_index,wrapper);
                prepared.locations.push_back(runtime->location(auxiliary_index--));
            }
            runtime->scan_keys.push_back(std::move(prepared));
            capture_log([&] {LogRecord record("worker","scan_preparation","INFO","optional_scan_input_ready");
                record.context(context).field("target_port",domain.target_port).field("target_column",domain.target_column)
                    .field("blocks",domain.blocks.size()).field("empty",object.blocks.empty())
                    .field("prepare_ns",std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-started).count());
                emit_log(std::clog,std::move(record));});
        } catch (const Cancelled &) { throw; }
        catch (const std::exception &error) {
            check();
            capture_log([&] { LogRecord record("worker","scan_preparation","INFO","optional_input_skipped");
                record.context(context).field("reason",error.what());emit_log(std::clog,std::move(record)); });
        }
    }
}
} // namespace lemo::worker_detail
