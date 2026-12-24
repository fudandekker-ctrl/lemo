#pragma once
#include "lemo/plan/plan.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include <deque>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <type_traits>

namespace lemo::validation_detail {
struct Context { const void *owner=nullptr, *item=nullptr; size_t offset=0; };
template<class T> class Range {
public:
    using Getter=T (*)(Context,size_t);
    using Filter=bool (*)(Context,size_t);
    class Iterator {
    public:
        using value_type=std::remove_cv_t<std::remove_reference_t<T>>;
        using reference=T;
        using pointer=const value_type *;
        using difference_type=std::ptrdiff_t;
        using iterator_category=std::forward_iterator_tag;
        Iterator(Context context,Getter getter,size_t index,size_t end,Filter filter)
            :context_(context),getter_(getter),index_(index),end_(end),filter_(filter) { skip(); }
        Iterator(const Iterator &other):Iterator(other.context_,other.getter_,other.index_,other.end_,other.filter_) {}
        Iterator &operator=(const Iterator &other) { context_=other.context_;getter_=other.getter_;index_=other.index_;end_=other.end_;filter_=other.filter_;cache_.reset();return *this; }
        T operator*() const { return getter_(context_,index_); }
        pointer operator->() const {
            if constexpr(std::is_reference_v<T>) return &getter_(context_,index_);
            else { cache_.emplace(getter_(context_,index_));return &*cache_; }
        }
        Iterator &operator++() { ++index_;skip();cache_.reset();return *this; }
        Iterator operator++(int) { auto before=*this;++*this;return before; }
        bool operator==(const Iterator &other) const { return index_==other.index_ && context_.owner==other.context_.owner && context_.item==other.context_.item && getter_==other.getter_; }
        bool operator!=(const Iterator &other) const { return !(*this==other); }
    private:
        void skip() { while (filter_ && index_ < end_ && !filter_(context_, index_)) ++index_; }
        Context context_;Getter getter_;size_t index_,end_;Filter filter_;
        mutable std::optional<value_type> cache_;
    };
    Range()=default;
    Range(Context context,size_t count,Getter getter):Range(context,count,getter,count,nullptr) {}
    Range(Context context,size_t count,Getter getter,size_t extent,Filter filter)
        :context_(context),count_(count),extent_(extent),getter_(getter),filter_(filter) {}
    size_t size() const { return count_; }
    bool empty() const { return !count_; }
    T at(size_t i) const {
        if(i>=count_)throw std::out_of_range("validation view index");
        return filter_ ? *std::next(begin(),i) : getter_(context_,i);
    }
    T operator[](size_t i) const { return at(i); }
    T front() const { return at(0); }
    T back() const { return at(count_-1); }
    Iterator begin() const { return {context_,getter_,0,extent_,filter_}; }
    Iterator end() const { return {context_,getter_,extent_,extent_,filter_}; }
private:
    Context context_;size_t count_=0,extent_=0;Getter getter_=nullptr;Filter filter_=nullptr;
};
template<class T> class OptionalRef {
public:
    OptionalRef()=default;
    explicit OptionalRef(const T *value):value_(value) {}
    explicit operator bool() const { return value_!=nullptr; }
    bool has_value() const { return value_!=nullptr; }
    const T &value() const { if(!value_)throw std::bad_optional_access();return *value_; }
    const T &operator*() const { return value(); }
    const T *operator->() const { return &value(); }
private:
    const T *value_=nullptr;
};
struct LeafBinding { uint32_t variant=0;size_t node=0;std::optional<uint32_t> output_port; };
struct NodeDefinition {
    uint32_t id=0, identity=0;
    bool region=false, root=false, partition_domain_slice=false;
    std::optional<uint32_t> output_port;
    size_t task_count=0;
    std::vector<size_t> exchanges;
    std::map<uint32_t,LeafBinding> bindings;
    std::vector<std::shared_ptr<const TaskComputationBase>> computations;
};
struct StageEvidence {
    PlanStage original;
    std::map<uint32_t,size_t> task_positions;
    PhysicalShuffleReadAnalysis shuffle_analysis;
    std::vector<NodeDefinition> nodes;
    std::map<uint32_t,uint32_t> output_nodes, identities;
    std::map<uint32_t,std::shared_ptr<const NativeTaskRegion>> regions;
    std::map<uint32_t,std::shared_ptr<const StageTaskBase>> task_bases;
};
using Aliases=std::map<std::pair<uint32_t,uint32_t>,uint32_t>;
inline const std::vector<uint32_t> &no_keys() { static const std::vector<uint32_t> value;return value; }
inline const std::vector<PhysicalShuffleReadGroup> &no_reads() { static const std::vector<PhysicalShuffleReadGroup> value;return value; }
inline const StorageSchema &no_read_schema() { static const StorageSchema value;return value; }
inline const std::string &no_uri() { static const std::string value;return value; }
struct InputView {
    const std::string &uri;
    std::optional<ProducerPartition> producer;
    bool empty=false;
    std::optional<ParquetReadRange> range;
    const StorageSchema &parquet_read_schema;
    std::optional<SharedShuffleRead> shuffle = {};
    std::optional<CachedPartitionRef> cache = {};
};
struct InputPortView {
    uint32_t port=0;
    Range<uint32_t> inputs;
    PartitionReadKind kind=PartitionReadKind::Source;
    uint32_t exchange=0;
    std::optional<uint32_t> read_group;
};
struct OutputView {
    uint32_t port;OutputLayout layout;uint32_t buckets,partition;
    const std::vector<uint32_t> &key_fields;
};
struct ExchangeView {
    uint32_t id,port;ExchangeKind kind;uint32_t buckets;
    const std::vector<uint32_t> &key_fields;
    uint32_t single_key() const { return key_fields.size()==1?key_fields.front():0; }
    const std::vector<uint32_t> &hash_fields() const { return key_fields; }
};
struct NodeView;
struct TaskView {
    uint32_t id;
    Range<InputView> inputs;
    Range<InputPortView> input_ports;
    Range<OutputView> output_ports;
    uint32_t native_variant;
    std::optional<uint32_t> partition_id;
    bool publishes_output;
    std::optional<std::pair<uint32_t,uint32_t>> sort_read_interval;
    TaskView(const NodeView &,const PlanTask &);
};
struct NodeView {
    const StageEvidence &evidence;
    const NodeDefinition &definition;
    const Aliases &aliases;
    uint32_t id;
    Range<TaskView> tasks;
    Range<ExchangeView> exchanges;
    OptionalRef<TableOutput> table_output;
    OptionalRef<NativeTaskFragment> native_fragment;
    Range<const NativeTaskFragment &> native_variants;
    const std::vector<PhysicalShuffleReadGroup> &shuffle_reads;
    NodeView(const StageEvidence &stage,const NodeDefinition &node,const Aliases &map);
    const NativeExecutionRegionNode &leaf(const PlanTask &task) const {
        return evidence.regions.at(task.native_variant)->nodes.at(definition.bindings.at(task.native_variant).node);
    }
    uint32_t variant(const PlanTask &task) const { return definition.region?definition.bindings.at(task.native_variant).variant:task.native_variant; }
    const PlanInputPort &external(const PlanTask &task,uint32_t port) const {
        for(const auto &value:task.input_ports)if(value.port==port)return value;
        throw std::invalid_argument("typed execution plan: region Task external port missing");
    }
    size_t input_count(const PlanTask &task) const {
        if(!definition.region)return task.inputs.size();
        size_t count=0;
        for(const auto &binding:leaf(task).inputs)
            count+=binding.node?1:!binding.nodes.empty()?binding.nodes.size():external(task,binding.external).inputs.size();
        return count;
    }
    InputView resolve(const PlanInput &input) const {
        auto producer=input.producer;
        if(producer) { const auto found=aliases.find({producer->stage_id,producer->port});if(found!=aliases.end()){producer->stage_id=found->second;producer->port=0;} }
        return {input.uri,producer,input.empty,input.range,input.parquet_read_schema,input.shuffle,input.cache};
    }
    static InputView input(Context c,size_t index) {
        const auto &node=*static_cast<const NodeView *>(c.owner);const auto &task=*static_cast<const PlanTask *>(c.item);
        if(!node.definition.region)return node.resolve(task.inputs.at(index));
        for(const auto &binding:node.leaf(task).inputs) {
            const auto count=binding.node?1:!binding.nodes.empty()?binding.nodes.size():node.external(task,binding.external).inputs.size();
            if(index<count) {
                if(binding.node || !binding.nodes.empty()) {
                    const auto parent=binding.node?binding.node:binding.nodes.at(index);
                    const auto &producer=node.evidence.regions.at(task.native_variant)->nodes.at(parent-1);
                    return {no_uri(),ProducerPartition{node.evidence.identities.at(producer.identity),task.id,0,0},false,{},no_read_schema()};
                }
                return node.resolve(task.inputs.at(node.external(task,binding.external).inputs.at(index)));
            }
            index-=count;
        }
        throw std::out_of_range("validation view input");
    }
    static uint32_t input_index(Context c,size_t i) {
        return c.item?static_cast<const std::vector<uint32_t> *>(c.item)->at(i):static_cast<uint32_t>(c.offset+i);
    }
    static InputPortView port(Context c,size_t index) {
        const auto &node=*static_cast<const NodeView *>(c.owner);const auto &task=*static_cast<const PlanTask *>(c.item);
        if(!node.definition.region) { const auto &p=task.input_ports.at(index);return {p.port,{{nullptr,&p.inputs,0},p.inputs.size(),input_index},p.kind,p.exchange,p.read_group}; }
        const auto &bindings=node.leaf(task).inputs;const auto &binding=bindings.at(index);size_t offset=0;
        for(size_t i=0;i<index;++i)
            offset+=bindings[i].node?1:!bindings[i].nodes.empty()?bindings[i].nodes.size():node.external(task,bindings[i].external).inputs.size();
        if(binding.node || !binding.nodes.empty())
            return {binding.port,{{nullptr,nullptr,offset},binding.node?1:binding.nodes.size(),input_index},PartitionReadKind::Narrow,0,binding.read_group};
        const auto &p=node.external(task,binding.external);
        return {binding.port,{{nullptr,nullptr,offset},p.inputs.size(),input_index},p.kind,p.exchange,binding.read_group};
    }
    static OutputView output(Context c,size_t index) {
        const auto &node=*static_cast<const NodeView *>(c.owner);const auto &task=*static_cast<const PlanTask *>(c.item);
        if(!node.definition.region) {const auto &p=task.output_ports.at(index);return {p.port,p.layout,p.buckets,p.partition,p.key_fields};}
        const auto port=node.definition.bindings.at(task.native_variant).output_port;
        if(!port)return {0,OutputLayout::Single,1,0,no_keys()};
        for(const auto &p:task.output_ports)if(p.port==*port)return {0,p.layout,p.buckets,p.partition,p.key_fields};
        throw std::invalid_argument("typed execution plan: region output contract missing");
    }
    bool includes_task(const PlanTask &task) const {
        return !definition.region || definition.bindings.count(task.native_variant);
    }
    const PlanTask *find_task(uint32_t id) const {
        const auto position = evidence.task_positions.find(id);
        if (position == evidence.task_positions.end()) return nullptr;
        const auto &task = evidence.original.tasks.at(position->second);
        return includes_task(task) ? &task : nullptr;
    }
    static bool task_present(Context c,size_t i) {
        const auto &node = *static_cast<const NodeView *>(c.owner);
        return node.includes_task(node.evidence.original.tasks.at(i));
    }
    static TaskView task(Context c,size_t i) {
        const auto &node = *static_cast<const NodeView *>(c.owner);
        return {node,node.evidence.original.tasks.at(i)};
    }
    static ExchangeView exchange(Context c,size_t i) {
        const auto &node=*static_cast<const NodeView *>(c.owner);const auto &e=node.evidence.original.exchanges.at(node.definition.exchanges.at(i));
        return {e.id,node.definition.region?0:e.port,e.kind,e.buckets,e.key_fields};
    }
    static const NativeTaskFragment &fragment(Context c,size_t i) { return static_cast<const NodeView *>(c.owner)->definition.computations.at(i+1)->fragment(); }
};
inline TaskView::TaskView(const NodeView &node,const PlanTask &task)
    :id(task.id),inputs({&node,&task,0},node.input_count(task),NodeView::input),
     input_ports({&node,&task,0},node.definition.region?node.leaf(task).inputs.size():task.input_ports.size(),NodeView::port),
     output_ports({&node,&task,0},node.definition.region?1:task.output_ports.size(),NodeView::output),
     native_variant(node.variant(task)),partition_id(node.definition.region && node.leaf(task).partition_id?node.leaf(task).partition_id:task.partition_id),
     publishes_output(!node.definition.region || node.definition.bindings.at(task.native_variant).output_port.has_value()) {
    const auto &groups=node.evidence.original.shuffle_reads;
    if (!publishes_output && node.definition.region && groups.size()==1 && groups[0].revision==1 &&
            groups[0].boundaries.size()==groups[0].tasks.size()+1 &&
            coalescible_sort_final_region(*node.evidence.regions.at(task.native_variant))) {
        auto found=std::find(groups[0].tasks.begin(),groups[0].tasks.end(),task.id);
        if (found!=groups[0].tasks.end()) {
            const auto index=size_t(found-groups[0].tasks.begin());
            sort_read_interval=std::make_pair(groups[0].boundaries[index],groups[0].boundaries[index+1]);
        }
    }
}
inline NodeView::NodeView(const StageEvidence &stage,const NodeDefinition &node,const Aliases &map)
    :evidence(stage),definition(node),aliases(map),id(node.id),tasks({this,nullptr,0},node.task_count,task,stage.original.tasks.size(),
        node.task_count == stage.original.tasks.size() ? nullptr : task_present),
     exchanges({this,nullptr,0},node.exchanges.size(),exchange),
     table_output((!node.region || node.root) && stage.original.table_output?&*stage.original.table_output:nullptr),
     native_fragment(node.computations.empty()?nullptr:&node.computations.front()->fragment()),
     native_variants({this,nullptr,0},node.computations.empty()?0:node.computations.size()-1,fragment),
     shuffle_reads(node.region?no_reads():stage.original.shuffle_reads) {}
struct GraphView {
    Aliases aliases;
    std::deque<NodeView> storage;
    std::vector<const PlanStage *> original_stages;
    Range<const NodeView &> stages;
    uint32_t result_stage,result_port,partition_count;
    PartitionRule partition_rule;
    std::set<uint32_t> historical_stages, historical_nodes;
    explicit GraphView(const ExecutionPlan &plan):result_stage(plan.result_stage),result_port(plan.result_port),partition_count(plan.partition_count),partition_rule(plan.partition_rule),
        historical_stages(plan.historical_stages.begin(),plan.historical_stages.end()) {}
    GraphView(const GraphView &)=delete;
    GraphView &operator=(const GraphView &)=delete;
    static const NodeView &node(Context c,size_t i) {return static_cast<const GraphView *>(c.owner)->storage.at(i);}
    void add(const StageEvidence &stage) {
        original_stages.push_back(&stage.original);
        for(const auto &part:stage.nodes) {
            storage.emplace_back(stage,part,aliases);
            if(historical_stages.count(stage.original.id))historical_nodes.insert(part.id);
        }
        stages=Range<const NodeView &>({this,nullptr,0},storage.size(),node);
    }
};
inline const NativeTaskFragment &plan_native_fragment(const NodeView &stage,const TaskView &task) { return task.native_variant?stage.native_variants.at(task.native_variant-1):stage.native_fragment.value(); }
inline bool is_table_output(const NodeView &stage) { return bool(stage.table_output); }
inline bool has_native_partition_domains(const NodeView &stage) {for(const auto &task:stage.tasks)if(task.partition_id)return true;return false;}
inline const StorageSchema &stage_output_schema(const NodeView &stage,uint32_t port=0) {if(port)throw std::invalid_argument("unknown native output port");return stage.native_fragment->output_schema;}
inline std::shared_ptr<const TaskComputationBase> checked_stage_computation(const NodeView &stage,uint32_t variant) {return stage.definition.computations.at(variant);}
}
