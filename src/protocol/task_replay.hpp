#pragma once
#include "cspark/protocol/remote_task.hpp"
#include <algorithm>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace cspark {
// Metadata-only representation of the existing canonical text, never a wire
// format or a data-value codec. Every piece owns immutable bytes.
class TaskReplayProof {
public:
    using Bytes=std::shared_ptr<const std::string>;
    TaskReplayProof()=default;
    TaskReplayProof(const char *text):TaskReplayProof(std::string(text)) {}
    TaskReplayProof(std::string text):TaskReplayProof(std::vector<Bytes>{std::make_shared<const std::string>(std::move(text))}) {}
    explicit TaskReplayProof(std::vector<Bytes> pieces) {
        for(auto &piece:pieces)if(piece && !piece->empty()) {
            if(piece->size()>std::numeric_limits<size_t>::max()-size_)throw std::length_error("replay size overflow");
            size_+=piece->size();pieces_.push_back(std::move(piece));
        }
    }
    size_t size() const {return size_;}
    const std::vector<Bytes> &pieces() const {return pieces_;}
    std::string flatten() const {std::string out;out.reserve(size_);for(const auto &piece:pieces_)out+=*piece;return out;}
    bool operator==(const TaskReplayProof &other) const {
        if(size_!=other.size_)return false;
        size_t a=0,b=0,x=0,y=0;
        while(a<pieces_.size()) {
            const auto &left=pieces_[a];const auto &right=other.pieces_[b];
            const auto count=std::min(left->size()-x,right->size()-y);
            if((left!=right || x!=y) && std::memcmp(left->data()+x,right->data()+y,count))return false;
            x+=count;y+=count;
            if(x==left->size()){++a;x=0;}if(y==right->size()){++b;y=0;}
        }
        return true;
    }
private:
    size_t size_=0;
    std::vector<Bytes> pieces_;
};
// quoted=true escapes a fragment inside Remote's quoted TaskSpec, without
// adding enclosing quotes. Null means optional sharing was refused.
using TaskReplayShare=std::function<TaskReplayProof::Bytes(const std::string &,bool)>;
inline std::string replay_bytes(const std::string &raw,bool quoted) {
    if(!quoted)return raw;
    std::string out;
    for(char ch:raw){if(ch=='"' || ch=='\\')out+='\\';out+=ch;}
    return out;
}
inline bool replay_matches(const std::string &bytes,const std::string &raw,bool quoted) {
    size_t i=0;
    for(char ch:raw) {
        if(quoted && (ch=='"' || ch=='\\')){if(i==bytes.size() || bytes[i++]!='\\')return false;}
        if(i==bytes.size() || bytes[i++]!=ch)return false;
    }
    return i==bytes.size();
}
struct TaskTextParts {std::string prefix,suffix;const std::string *computation;};
TaskTextParts task_text_parts(const TaskSpec &);
// A checked optional provider may reuse a body; builder uses the original
// formatter and quota-controlled sharing. Null keeps the complete string path.
using TaskReplayBody=std::function<TaskReplayProof::Bytes(const RemoteTask &,size_t,bool,
    const std::function<TaskReplayProof::Bytes()> &)>;
std::string encode_broadcast_replay_body(const BroadcastObject &,bool empty_counts);
using TaskReplayComputation=std::function<TaskReplayProof::Bytes(const RemoteTask &,
    const std::function<TaskReplayProof::Bytes()> &)>;
TaskReplayProof make_task_replay(const RemoteTask &,const TaskReplayShare &,const TaskReplayBody &prepared = {},
    const TaskReplayComputation &computation = {});
} // namespace cspark
