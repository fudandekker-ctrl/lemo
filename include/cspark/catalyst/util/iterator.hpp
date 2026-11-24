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
// map/flatMap semantics also follow Scala 2.13.16 Iterator.scala.
// Copyright EPFL and Lightbend, Inc. dba Akka (Apache-2.0).
#pragma once
#include "cspark/catalyst/trees/planning_callable.hpp"
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>
namespace cspark::catalyst {
// Single-pass adaptation of the Iterator operations used by QueryPlanner.
// map.hasNext delegates availability; map's function runs only at next().
// Copies share a cursor. This is not a concurrent or replayable collection.
template<class T> class Iterator {
    static_assert(LegacyDeferredValueAllowed<T>::value, "planning graph values require the planning deferred facade");
public:
    using Producer=std::function<std::optional<T>()>;
    explicit Iterator(Producer producer):state_(producer_state(std::move(producer))) {}
    static Iterator from_callbacks(std::function<bool()> has_next,std::function<T()> next) {
        if (!has_next || !next) throw std::invalid_argument("missing Iterator callback");
        return Iterator(std::make_shared<State>(std::move(has_next),std::move(next)));
    }
    static Iterator from_values(std::vector<T> values) {
        struct Values {std::vector<T> values;size_t position=0;};
        auto data=std::make_shared<Values>(Values{std::move(values),0});
        return from_callbacks([data] {return data->position<data->values.size();},
            [data] {return std::move(data->values[data->position++]);});
    }
    static Iterator singleton(T value) { return from_values({std::move(value)}); }
    static Iterator empty_iterator() { return from_values({}); }
    bool has_next() const {
        if (!state_->has_next) return false;
        if (state_->has_next()) return true;
        state_->has_next={};state_->next={};return false;
    }
    T next() const {
        if (!has_next()) throw std::out_of_range("next on empty Iterator");
        return state_->next();
    }
    template<class U,class F> Iterator<U> map(F function) const {
        return Iterator<U>::from_callbacks([input=*this] {return input.has_next();},
            [input=*this,function=std::move(function)]() mutable {return function(input.next());});
    }
    template<class U,class F> Iterator<U> flat_map(F function) const {
        struct Flat {
            Iterator input;F function;std::optional<Iterator<U>> inner;bool ready=false;
        };
        auto data=std::make_shared<Flat>(Flat{*this,std::move(function),{},false});
        return Iterator<U>::from_callbacks([data] {
            if (data->ready) return true;
            while (!data->inner || !data->inner->has_next()) {
                if (!data->input.has_next()) return false;
                data->inner.reset();
                data->inner=data->function(data->input.next());
            }
            data->ready=true;return true;
        },[data] {data->ready=false;return data->inner->next();});
    }
private:
    struct State {
        State(std::function<bool()> has,std::function<T()> value):has_next(std::move(has)),next(std::move(value)) {}
        std::function<bool()> has_next;std::function<T()> next;
    };
    struct BufferedProducer {Producer producer;std::optional<T> buffer;};
    static std::shared_ptr<State> producer_state(Producer producer) {
        if (!producer) throw std::invalid_argument("missing Iterator producer");
        auto data=std::make_shared<BufferedProducer>(BufferedProducer{std::move(producer),{}});
        return std::make_shared<State>([data] {
            if (data->buffer) return true;
            if (!data->producer) return false;
            data->buffer=data->producer();
            if (!data->buffer) data->producer={};
            return bool(data->buffer);
        },[data] {auto result=std::move(*data->buffer);data->buffer.reset();return result;});
    }
    explicit Iterator(std::shared_ptr<State> state):state_(std::move(state)) {}
    std::shared_ptr<State> state_;
};
} // namespace cspark::catalyst

#include "cspark/catalyst/trees/planning_callable.hpp"
namespace cspark::catalyst {
template<class T> class PlanningIterator;
template<class T> struct PlanningIteratorField {
    cppgc::Member<typename PlanningIterator<T>::State> state;
};
template<class T> struct PlanningFieldTraits<PlanningIteratorField<T>> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *v, const PlanningIteratorField<T> &x) { v->Trace(x.state); }
    static void pin_into(PlanningOwnerAccess &a, const PlanningIteratorField<T> &x) { (void)a.local(x.state); }
};
template<class T> class PlanningIterator {
public:
    class State : public execution::PlanningHeapObject {
    public:
        explicit State(PlanningOwnerAccess &a) noexcept : PlanningHeapObject(a) {}
        virtual bool has_next(PlanningOwnerAccess &) = 0;
        virtual T next(PlanningOwnerAccess &) = 0;
    };
    explicit PlanningIterator(PlanningBorrow<State> state) : state_(std::move(state)) {}
    PlanningBorrow<State> state() const { return state_; }
    bool has_next() const { auto a=execution::CurrentAccess::get(); return state_->has_next(a); }
    T next() const {
        auto a=execution::CurrentAccess::get();
        if (!state_->has_next(a)) throw std::out_of_range("next on empty planning iterator");
        return state_->next(a);
    }
    static PlanningIterator from_values(PlanningOwnerAccess &a, const std::vector<T> &values) {
        auto stored=FieldCodec<std::vector<T>>::store(a,values);
        return PlanningIterator(a.template make_local<Values>(std::move(stored)));
    }
    static PlanningIterator singleton(PlanningOwnerAccess &a,T value) { return from_values(a,{std::move(value)}); }
    static PlanningIterator empty_iterator(PlanningOwnerAccess &a) { return from_values(a,{}); }
    template<class U,class Captures,class F> PlanningIterator<U> map(PlanningOwnerAccess &a,
            const Captures &captures,F function) const {
        using Closure=PlanningClosure<U(const T &)>;
        auto mapper=Closure::make(a,captures,function);
        using Node=Mapped<U>;
        return PlanningIterator<U>(a.template make_local<Node>(a.member(state_),FieldCodec<Closure>::store(a,mapper)));
    }
    template<class U,class Captures,class F> PlanningIterator<U> flat_map(PlanningOwnerAccess &a,
            const Captures &captures,F function) const {
        using Closure=PlanningClosure<PlanningIterator<U>(const T &)>;
        auto mapper=Closure::make(a,captures,function);
        using Node=Flattened<U>;
        return PlanningIterator<U>(a.template make_local<Node>(a.member(state_),FieldCodec<Closure>::store(a,mapper)));
    }
private:
    using Stored=typename FieldCodec<T>::Stored;
    class Values final : public State {
    public:
        Values(PlanningOwnerAccess &a,std::vector<Stored> &&values) noexcept
            : State(a),fields_(std::tuple<std::vector<Stored>,size_t>(std::move(values),0)) {}
        bool has_next(PlanningOwnerAccess &) override {
            auto &values=fields_.template get<0>();
            if(fields_.template get<1>()<values.size()) return true;
            // EOF drops the actual retained elements, matching the old native
            // iterator's callback release, even if this cursor remains rooted.
            values.clear();fields_.template get<1>()=0;return false;
        }
        T next(PlanningOwnerAccess &a) override {
            auto result=FieldRead<Stored>::read(a,fields_.template get<0>().at(fields_.template get<1>()));
            ++fields_.template get<1>(); return result;
        }
        void Trace(cppgc::Visitor *v) const override { fields_.Trace(v); }
    private: PlanningFields<std::vector<Stored>,size_t> fields_;
    };
    template<class U> class Mapped final : public PlanningIterator<U>::State {
        using Base=typename PlanningIterator<U>::State;
        using C=PlanningClosure<U(const T &)>;
        using CF=typename FieldCodec<C>::Stored;
    public:
        Mapped(PlanningOwnerAccess &a,cppgc::Member<State> input,CF mapper) noexcept
            : Base(a),fields_(std::tuple<cppgc::Member<State>,CF>(input,std::move(mapper))) {}
        bool has_next(PlanningOwnerAccess &a) override {
            auto &input=fields_.template get<0>();
            if(!input) return false;
            if(a.local(input)->has_next(a)) return true;
            input=nullptr;fields_.template get<1>().state=nullptr;return false;
        }
        U next(PlanningOwnerAccess &a) override {
            auto input=a.local(fields_.template get<0>());auto value=input->next(a);
            return FieldRead<CF>::read(a,fields_.template get<1>())(value);
        }
        void Trace(cppgc::Visitor *v) const override { fields_.Trace(v); }
    private: PlanningFields<cppgc::Member<State>,CF> fields_;
    };
    template<class U> class Flattened final : public PlanningIterator<U>::State {
        using Base=typename PlanningIterator<U>::State;
        using C=PlanningClosure<PlanningIterator<U>(const T &)>;
        using CF=typename FieldCodec<C>::Stored;
        using Inner=cppgc::Member<typename PlanningIterator<U>::State>;
    public:
        Flattened(PlanningOwnerAccess &a,cppgc::Member<State> input,CF mapper) noexcept
            : Base(a),fields_(std::tuple<cppgc::Member<State>,CF,Inner,bool>(input,std::move(mapper),Inner{},false)) {}
        bool has_next(PlanningOwnerAccess &a) override {
            if (fields_.template get<3>()) return true;
            if (!fields_.template get<0>()) return false;
            auto &inner=fields_.template get<2>();
            while (!inner || !a.local(inner)->has_next(a)) {
                auto input=a.local(fields_.template get<0>());
                if (!input->has_next(a)) {
                    inner=nullptr;
                    fields_.template get<0>()=nullptr;
                    fields_.template get<1>().state=nullptr;
                    fields_.template get<3>()=false;
                    return false;
                }
                auto value=input->next(a);
                auto mapped=FieldRead<CF>::read(a,fields_.template get<1>())(value);
                inner=a.member(mapped.state());
            }
            fields_.template get<3>()=true;return true;
        }
        U next(PlanningOwnerAccess &a) override {
            fields_.template get<3>()=false;
            return a.local(fields_.template get<2>())->next(a);
        }
        void Trace(cppgc::Visitor *v) const override { fields_.Trace(v); }
    private: PlanningFields<cppgc::Member<State>,CF,Inner,bool> fields_;
    };
    PlanningBorrow<State> state_;
};
template<class T> struct FieldCodec<PlanningIterator<T>> {
    using Stored=PlanningIteratorField<T>;
    static Stored store(PlanningOwnerAccess &a,const PlanningIterator<T> &x) { return {a.member(x.state())}; }
};
template<class T> struct FieldRead<PlanningIteratorField<T>> {
    using Local=PlanningIterator<T>;
    static Local read(PlanningOwnerAccess &a,const PlanningIteratorField<T> &x) { return Local(a.local(x.state)); }
};
} // namespace cspark::catalyst
