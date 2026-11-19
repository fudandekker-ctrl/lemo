#include "cspark/runtime_filter/program.hpp"

namespace cspark::runtime_filter {
namespace {
// Conservative bound for the scalar-schema SCAN_KEYS text, including quoting.
// Budgeting references does not inspect or construct the filtering key values.
uint64_t envelope_bytes(const ScanKeyDomain &domain) {
    constexpr uint64_t limit=1024*1024;
    uint64_t bytes=256;
    const auto add=[&](uint64_t amount) {if(amount>limit-bytes)return false;bytes+=amount;return true;};
    const auto text=[&](const std::string &value) {return value.size()<=limit/2 && add(value.size()*2);};
    for(const auto &field:domain.schema)if(!add(128) || !text(field.name))return limit+1;
    for(const auto &block:domain.blocks) {
        if(!add(512) || !text(block.producer.query_id) || !text(block.incarnation) ||
            !text(block.file.owner.str()) || !text(block.file.fallback.str()) ||
            !text(block.file.key) || !text(block.file.fallback_key) || !text(block.sha256))return limit+1;
    }
    return bytes;
}
class Preparation final : public ExecutionPreparation {
public:
    Preparation(std::vector<Binding> bindings,std::chrono::milliseconds wait)
        : bindings_(std::move(bindings)), wait_(wait) {}
    std::optional<OptionalPreparation::Time> before_stage(uint32_t stage,const SelectedDomainReader &read) override {
        const auto now=OptionalPreparation::Clock::now();
        auto &deadline=deadlines_[stage];
        bool missing=false;
        for(const auto &binding:bindings_) if(!binding.partition_files && binding.target_stage==stage && !read(binding.producer_stage,binding.producer_port))missing=true;
        if(!missing)return {};
        if(!deadline)deadline=now+wait_;
        return *deadline;
    }
    std::vector<ScanKeyDomain> scan_inputs(uint32_t stage,const SelectedDomainReader &read) const override {
        std::vector<ScanKeyDomain> result;
        uint64_t available=1024*1024-128;
        for(const auto &binding:bindings_) {
            if(binding.partition_files || binding.target_stage!=stage)continue;
            auto domain=read(binding.producer_stage,binding.producer_port);
            if(!domain || binding.key_column>=domain->schema.size())continue;
            const auto bytes=envelope_bytes(*domain);
            if(bytes>available)continue;
            available-=bytes;
            domain->key_column=binding.key_column;domain->target_port=binding.target_port;
            domain->target_column=binding.target_column;result.push_back(std::move(*domain));
        }
        return result;
    }
    std::vector<PartitionScanInput> partition_inputs(uint32_t stage, const SelectedDomainReader &read) const override {
        std::vector<PartitionScanInput> result;
        for (const auto &binding : bindings_) {
            if (!binding.partition_files || binding.target_stage != stage) continue;
            auto domain = read(binding.producer_stage, binding.producer_port);
            if (domain && binding.key_column < domain->schema.size()) {
                domain->key_column = binding.key_column;
                domain->target_port = binding.target_port;
            } else domain.reset();
            result.push_back({binding.producer_stage,std::move(domain),*binding.partition_files,binding.exchange});
        }
        return result;
    }
private:
    std::vector<Binding> bindings_;
    std::chrono::milliseconds wait_;
    std::map<uint32_t,std::optional<OptionalPreparation::Time>> deadlines_;
};
}
ExecutionPreparationFactory make_preparation(std::vector<Binding> bindings,std::chrono::milliseconds wait) {
    if(bindings.empty())return {};
    if(bindings.size()>16 || wait.count()<0 || wait>std::chrono::milliseconds(1000))
        throw std::invalid_argument("invalid runtime filter preparation budget");
    return [bindings=std::move(bindings),wait] {return std::make_unique<Preparation>(bindings,wait);};
}
} // namespace cspark::runtime_filter
