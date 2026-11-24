/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/trees/planning_callable.hpp"
#include <exception>
#include <algorithm>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace cspark::catalyst {
// Replayable, memoized LazyList equivalent. Constructing a sequence does not
// evaluate its producer; taking N values never probes value N+1.
template<class T> class LazySequence {
    static_assert(LegacyDeferredValueAllowed<T>::value, "planning graph values require the planning deferred facade");
public:
    using Producer = std::function<std::optional<T>()>;
    explicit LazySequence(Producer next) : state_(std::make_shared<State>(std::move(next))) {}
    static LazySequence from_values(std::vector<T> values) {
        return LazySequence([values = std::move(values), index = size_t(0)]() mutable -> std::optional<T> {
            if (index == values.size()) return {};
            return values[index++];
        });
    }
    static LazySequence singleton(T value) { return from_values({std::move(value)}); }
    static LazySequence empty_sequence() { return from_values({}); }
    std::optional<T> at(size_t index) const {
        std::lock_guard<std::mutex> lock(state_->mutex);
        while (index >= state_->cache.size() && !state_->done && !state_->error) {
            try {
                auto next = state_->next();
                if (next) state_->cache.push_back(std::move(*next));
                else { state_->done = true; state_->next = {}; }
            } catch (...) { state_->error = std::current_exception(); state_->next = {}; }
        }
        if (index < state_->cache.size()) return state_->cache[index];
        if (state_->error) std::rethrow_exception(state_->error);
        return {};
    }
    bool empty() const { return !at(0); }
    std::vector<T> take(size_t count) const {
        std::vector<T> output;
        for (size_t index = 0; index < count; ++index) {
            auto value = at(index);
            if (!value) break;
            output.push_back(std::move(*value));
        }
        return output;
    }
    template<class U, class F> LazySequence<U> map(F function) const {
        return LazySequence<U>([input = *this, function = std::move(function), index = size_t(0)]() mutable -> std::optional<U> {
            auto value = input.at(index);
            if (!value) return {};
            auto result = function(*value);
            ++index;
            return result;
        });
    }
    template<class U, class F> LazySequence<U> flat_map(F function) const {
        return LazySequence<U>([input = *this, function = std::move(function), outer = size_t(0),
                inner_index = size_t(0), inner = std::optional<LazySequence<U>>()]() mutable -> std::optional<U> {
            for (;;) {
                if (!inner) {
                    auto value = input.at(outer);
                    if (!value) return {};
                    inner = function(*value);
                    inner_index = 0;
                }
                auto value = inner->at(inner_index);
                if (value) { ++inner_index; return value; }
                inner.reset();
                ++outer;
            }
        });
    }
private:
    struct State {
        explicit State(Producer producer) : next(std::move(producer)) {}
        Producer next;
        std::vector<T> cache;
        bool done = false;
        std::exception_ptr error;
        std::mutex mutex;
    };
    std::shared_ptr<State> state_;
};

// Matches Spark MultiTransform.generateCartesianProduct: tail alternatives
// form the outer loop; each head provider is invoked afresh for a new tail.
// This preserves correlated/non-cartesian generators and prunes empty tails
// without evaluating a potentially throwing head.
template<class T> LazySequence<std::vector<T>> generate_cartesian_product(
        std::vector<std::function<LazySequence<T>()>> providers) {
    if (providers.empty()) return LazySequence<std::vector<T>>::singleton({});
    auto head = providers.front();
    providers.erase(providers.begin());
    return generate_cartesian_product<T>(std::move(providers)).template flat_map<std::vector<T>>(
        [head = std::move(head)](const std::vector<T> &tail) {
            return head().template map<std::vector<T>>([tail](const T &element) {
                std::vector<T> result{element};
                result.insert(result.end(), tail.begin(), tail.end());
                return result;
            });
        });
}
} // namespace cspark::catalyst

#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/analysis/planning_failure.hpp"
namespace cspark::catalyst {
template<class T> class PlanningSequence;
template<class T> struct PlanningSequenceField {
    cppgc::Member<typename PlanningSequence<T>::State> state;
};
template<class T> struct PlanningFieldTraits<PlanningSequenceField<T>> {
    static constexpr bool allowed=true;
    static void trace(cppgc::Visitor *v,const PlanningSequenceField<T> &x) { v->Trace(x.state); }
    static void pin_into(PlanningOwnerAccess &a,const PlanningSequenceField<T> &x) { (void)a.local(x.state); }
};
template<class T> class PlanningSequence {
public:
    using Producer=PlanningClosure<std::optional<T>(size_t &)>;
    using Stored=typename FieldCodec<T>::Stored;
    static_assert(std::is_nothrow_move_constructible_v<Stored>, "sequence field publication must not throw");
    class State final : public execution::PlanningHeapObject {
        using PF=typename FieldCodec<Producer>::Stored;
    public:
        State(PlanningOwnerAccess &a,PF producer,std::vector<Stored> &&values,bool done) noexcept
            : PlanningHeapObject(a),fields_(std::tuple<PF,std::vector<Stored>,size_t,bool,
                cppgc::Member<const PlanningFailure>,bool>(std::move(producer),std::move(values),size_t(0),done,cppgc::Member<const PlanningFailure>{},false)) {}
        std::optional<T> at(PlanningOwnerAccess &a,size_t index) {
            auto &cache=fields_.template get<1>();auto &done=fields_.template get<3>();
            auto &failure=fields_.template get<4>();
            while(index>=cache.size() && !done && !failure) {
                if(fields_.template get<5>()) throw std::logic_error("planning sequence evaluation depends on its own result");
                fields_.template get<5>()=true;
                struct Evaluation {
                    bool &active;
                    ~Evaluation() { active=false; }
                } evaluation{fields_.template get<5>()};
                try {
                    // Allocate prefix capacity before entering a producer with
                    // side effects. A failed reserve must not consume a value.
                    if(cache.size()==cache.capacity()) {
                        if(cache.size()==cache.max_size()) throw std::length_error("planning sequence prefix exceeds capacity");
                        const auto growth=std::min(cache.max_size()-cache.size(),std::max(size_t(1),cache.size()));
                        cache.reserve(cache.size()+growth);
                    }
                    // Only commit this native cursor after closed storage is
                    // ready. Arbitrary user side effects are not rolled back.
                    auto cursor=fields_.template get<2>();
                    auto next=FieldRead<PF>::read(a,fields_.template get<0>())(cursor);
                    if(next) {
                        auto stored=FieldCodec<T>::store(a,*next);
                        cache.push_back(std::move(stored));
                        fields_.template get<2>()=cursor;
                    } else { done=true;fields_.template get<0>().state=nullptr; }
                } catch(...) {
                    // Fatal/cancellation/unknown exceptions escape capture without
                    // changing producer or prefix; only replayable failures persist.
                    failure=a.member(PlanningFailure::capture_current(a));
                    fields_.template get<0>().state=nullptr;
                }
            }
            if(index<cache.size()) return FieldRead<Stored>::read(a,cache[index]);
            if(failure) PlanningFailure::rethrow(a,a.local(failure));
            return {};
        }
        void Trace(cppgc::Visitor *v) const override { fields_.Trace(v); }
    private:
        PlanningFields<PF,std::vector<Stored>,size_t,bool,cppgc::Member<const PlanningFailure>,bool> fields_;
    };
    explicit PlanningSequence(PlanningBorrow<State> state):state_(std::move(state)) {}
    PlanningBorrow<State> state() const { return state_; }
    template<class Captures,class F> static PlanningSequence from_producer(PlanningOwnerAccess &a,
            const Captures &captures,F function) {
        auto producer=Producer::make(a,captures,function);
        return PlanningSequence(a.template make_local<State>(FieldCodec<Producer>::store(a,producer),std::vector<Stored>{},false));
    }
    static PlanningSequence from_values(PlanningOwnerAccess &a,const std::vector<T> &values) {
        auto stored=FieldCodec<std::vector<T>>::store(a,values);
        return PlanningSequence(a.template make_local<State>(typename FieldCodec<Producer>::Stored{},std::move(stored),true));
    }
    static PlanningSequence singleton(PlanningOwnerAccess &a,T value) { return from_values(a,{std::move(value)}); }
    static PlanningSequence empty_sequence(PlanningOwnerAccess &a) { return from_values(a,{}); }
    std::optional<T> at(size_t index) const { auto a=execution::CurrentAccess::get();return state_->at(a,index); }
    bool empty() const { return !at(0); }
    std::vector<T> take(size_t count) const {
        std::vector<T> result;
        for(size_t i=0;i<count;++i) { auto value=at(i);if(!value)break;result.push_back(std::move(*value)); }
        return result;
    }
    template<class U,class Captures,class F> PlanningSequence<U> map(PlanningOwnerAccess &a,
            const Captures &captures,F function) const {
        using Mapper=PlanningClosure<U(const T &)>;
        using Captured=std::tuple<PlanningSequence,Mapper>;
        auto mapper=Mapper::make(a,captures,function);
        return PlanningSequence<U>::from_producer(a,Captured(*this,mapper),
            [](PlanningOwnerAccess &,const Captured &data,size_t &index)->std::optional<U> {
                auto value=std::get<0>(data).at(index);if(!value)return {};
                auto result=std::get<1>(data)(*value);++index;return result;
            });
    }
    template<class U,class Captures,class F> PlanningSequence<U> flat_map(PlanningOwnerAccess &a,
            const Captures &captures,F function) const {
        using Mapper=PlanningClosure<PlanningSequence<U>(const T &)>;
        auto mapper=Mapper::make(a,captures,function);
        auto generator=a.template make_local<Flat<U>>(a.member(state_),FieldCodec<Mapper>::store(a,mapper));
        using Captured=std::tuple<PlanningBorrow<Flat<U>>>;
        return PlanningSequence<U>::from_producer(a,Captured(generator),
            [](PlanningOwnerAccess &access,const Captured &data,size_t &)->std::optional<U> {
                return std::get<0>(data)->next(access);
            });
    }
private:
    template<class U> class Flat final : public execution::PlanningHeapObject {
        using Mapper=PlanningClosure<PlanningSequence<U>(const T &)>;
        using MF=typename FieldCodec<Mapper>::Stored;
        using Inner=cppgc::Member<typename PlanningSequence<U>::State>;
    public:
        Flat(PlanningOwnerAccess &a,cppgc::Member<State> input,MF mapper) noexcept
            : PlanningHeapObject(a),fields_(std::tuple<cppgc::Member<State>,MF,Inner,size_t,size_t>(input,std::move(mapper),Inner{},size_t(0),size_t(0))) {}
        std::optional<U> next(PlanningOwnerAccess &a) {
            auto &inner=fields_.template get<2>();auto &outer=fields_.template get<3>();auto &index=fields_.template get<4>();
            for(;;) {
                if(!inner) {
                    auto value=a.local(fields_.template get<0>())->at(a,outer);if(!value)return {};
                    auto sequence=FieldRead<MF>::read(a,fields_.template get<1>())(*value);
                    inner=a.member(sequence.state());index=0;
                }
                auto value=a.local(inner)->at(a,index);
                if(value) { ++index;return value; }
                inner=nullptr;++outer;
            }
        }
        void Trace(cppgc::Visitor *v) const override { fields_.Trace(v); }
    private: PlanningFields<cppgc::Member<State>,MF,Inner,size_t,size_t> fields_;
    };
    PlanningBorrow<State> state_;
};
template<class T> struct FieldCodec<PlanningSequence<T>> {
    using Stored=PlanningSequenceField<T>;
    static Stored store(PlanningOwnerAccess &a,const PlanningSequence<T> &x) { return {a.member(x.state())}; }
};
template<class T> struct FieldRead<PlanningSequenceField<T>> {
    using Local=PlanningSequence<T>;
    static Local read(PlanningOwnerAccess &a,const PlanningSequenceField<T> &x) { return Local(a.local(x.state)); }
};
template<class T> PlanningSequence<std::vector<T>> generate_planning_cartesian_product(PlanningOwnerAccess &a,
        std::vector<PlanningClosure<PlanningSequence<T>()>> providers) {
    if(providers.empty())return PlanningSequence<std::vector<T>>::singleton(a,{});
    auto head=providers.front();providers.erase(providers.begin());
    using Head=std::tuple<PlanningClosure<PlanningSequence<T>()>>;
    return generate_planning_cartesian_product<T>(a,std::move(providers)).template flat_map<std::vector<T>>(a,Head(head),
        [](PlanningOwnerAccess &access,const Head &provider,const std::vector<T> &tail) {
            using Tail=std::tuple<std::vector<T>>;
            return std::get<0>(provider)().template map<std::vector<T>>(access,Tail(tail),
                [](PlanningOwnerAccess &,const Tail &data,const T &element) {
                    std::vector<T> result{element};const auto &rest=std::get<0>(data);
                    result.insert(result.end(),rest.begin(),rest.end());return result;
                });
        });
}
} // namespace cspark::catalyst
