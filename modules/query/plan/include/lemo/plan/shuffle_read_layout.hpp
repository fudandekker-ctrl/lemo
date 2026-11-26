#pragma once
#include <algorithm>
#include <cstdint>
#include <cstddef>
#include <iterator>
#include <map>
#include <set>
#include <tuple>
#include <vector>

namespace lemo {
// Numeric adaptation of Spark 4.0.1 ShuffledRowRDD's four PartitionSpecs.
// This is compilation evidence, not selected Attempts, locations or a wire type.
struct ShuffleReadRectangle {
    uint32_t map_begin = 0, map_end = 0, reducer_begin = 0, reducer_end = 0;
    bool operator==(const ShuffleReadRectangle &other) const {
        return std::tie(map_begin,map_end,reducer_begin,reducer_end)==
            std::tie(other.map_begin,other.map_end,other.reducer_begin,other.reducer_end);
    }
};

inline bool valid_shuffle_read_rectangle(const ShuffleReadRectangle &read,uint32_t maps,uint32_t reducers) {
    return read.map_begin<=read.map_end && read.map_end<=maps &&
        read.reducer_begin<=read.reducer_end && read.reducer_end<=reducers;
}

// Sweep rectangle edges rather than expanding maps*reducers. Repeated reads of
// a nonempty cell are rejected even when their total area equals the domain.
inline bool complete_shuffle_read_layout(uint32_t maps,uint32_t reducers,
        const std::vector<ShuffleReadRectangle> &reads) {
    struct Event { uint32_t reducer; bool add; size_t read; };
    std::vector<Event> events;
    for (size_t i=0;i<reads.size();++i) {
        const auto &read=reads[i];
        if (!valid_shuffle_read_rectangle(read,maps,reducers)) return false;
        if (read.map_begin==read.map_end || read.reducer_begin==read.reducer_end) continue;
        events.push_back({read.reducer_begin,true,i});
        events.push_back({read.reducer_end,false,i});
    }
    if (!maps || !reducers) return events.empty();
    std::sort(events.begin(),events.end(),[](const auto &left,const auto &right) {
        return std::tie(left.reducer,left.add,left.read)<std::tie(right.reducer,right.add,right.read);
    });
    std::map<uint32_t,std::pair<uint32_t,size_t>> active;
    uint64_t covered=0;
    uint32_t previous=0;
    for (const auto &event:events) {
        if (event.reducer!=previous) {
            if (covered!=maps) return false;
            previous=event.reducer;
        }
        const auto &read=reads[event.read];
        if (event.add) {
            auto next=active.lower_bound(read.map_begin);
            if ((next!=active.end() && next->first<read.map_end) ||
                    (next!=active.begin() && std::prev(next)->second.first>read.map_begin)) return false;
            if (!active.emplace(read.map_begin,std::make_pair(read.map_end,event.read)).second) return false;
            covered+=uint64_t(read.map_end)-read.map_begin;
        } else {
            const auto found=active.find(read.map_begin);
            if (found==active.end() || found->second!=std::make_pair(read.map_end,event.read)) return false;
            active.erase(found);
            covered-=uint64_t(read.map_end)-read.map_begin;
        }
    }
    return previous==reducers && !covered && active.empty();
}

// OptimizeSkewedJoin.canSplitLeftSide/canSplitRightSide (Spark 4.0.1).
// The caller derives this from the actual join computation, never SQL text.
enum class ShuffleJoinSplit { Neither, Left, Right, Both };

inline bool complete_shuffle_join_layout(uint32_t left_maps,uint32_t right_maps,uint32_t reducers,
        const std::vector<ShuffleReadRectangle> &left,const std::vector<ShuffleReadRectangle> &right,
        ShuffleJoinSplit split) {
    if (left.size()!=right.size()) return false;
    struct Event { uint32_t reducer; bool add; size_t pair; };
    std::vector<Event> events;
    for (size_t i=0;i<left.size();++i) {
        const auto &l=left[i];const auto &r=right[i];
        if (!valid_shuffle_read_rectangle(l,left_maps,reducers) ||
                !valid_shuffle_read_rectangle(r,right_maps,reducers) ||
                l.reducer_begin!=r.reducer_begin || l.reducer_end!=r.reducer_end) return false;
        const bool partial_left=l.map_begin || l.map_end!=left_maps;
        const bool partial_right=r.map_begin || r.map_end!=right_maps;
        if ((partial_left && split!=ShuffleJoinSplit::Left && split!=ShuffleJoinSplit::Both) ||
                (partial_right && split!=ShuffleJoinSplit::Right && split!=ShuffleJoinSplit::Both)) return false;
        if ((partial_left || partial_right) && l.reducer_end-l.reducer_begin!=1) return false;
        // An empty partner can still emit unmatched outer rows. In that case
        // consume the nonempty side once; a vacuous Cartesian proof is unsafe.
        if (!left_maps || !right_maps) {
            if (partial_left || partial_right) return false;
        } else if (l.map_begin==l.map_end || r.map_begin==r.map_end) return false;
        if (l.reducer_begin==l.reducer_end) continue;
        events.push_back({l.reducer_begin,true,i});events.push_back({l.reducer_end,false,i});
    }
    std::sort(events.begin(),events.end(),[](const auto &a,const auto &b) {
        return std::tie(a.reducer,a.add,a.pair)<std::tie(b.reducer,b.add,b.pair);
    });
    std::set<size_t> active;
    uint32_t previous=0;
    for (size_t at=0;at<events.size();) {
        const auto reducer=events[at].reducer;
        if (reducer!=previous) {
            if (!left_maps || !right_maps) { if (active.size()!=1) return false; }
            else {
                std::vector<ShuffleReadRectangle> pairs;
                for (auto index:active) pairs.push_back({left[index].map_begin,left[index].map_end,
                    right[index].map_begin,right[index].map_end});
                if (!complete_shuffle_read_layout(left_maps,right_maps,pairs)) return false;
            }
            previous=reducer;
        }
        do {
            const auto &event=events[at++];
            if (event.add) { if (!active.insert(event.pair).second) return false; }
            else if (!active.erase(event.pair)) return false;
        } while (at<events.size() && events[at].reducer==reducer);
    }
    return previous==reducers && active.empty();
}
} // namespace lemo
