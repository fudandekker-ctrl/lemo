#pragma once
// Narrow libcurl easy-API substitute: real handles/options and slists, but no
// network dispatch. Production callbacks receive fixed HTTP bytes from tests.
#include <curl/curl.h>
#include <deque>
#include <map>
#include <functional>
#include <string>
#include <type_traits>
#include <vector>
#include <stdexcept>
namespace lemo::storage_test::http {
using Callback = size_t (*)(char *,size_t,size_t,void *);
using Progress = int (*)(void *,curl_off_t,curl_off_t,curl_off_t,curl_off_t);
struct Options {
    std::map<CURLoption,std::string> strings;
    std::map<CURLoption,int64_t> numbers;
    std::map<CURLoption,void *> data;
    Callback write=nullptr,read=nullptr,header=nullptr;
    Progress progress=nullptr;
    long status=0;
};
struct Response {
    long status=200;
    std::string body;
    std::vector<std::string> headers;
    CURLcode code=CURLE_OK;
    std::function<void()> during;
};
struct Request {
    std::string url,method,upload;
    std::vector<std::string> headers;
    Options options;
};
inline std::map<CURL *,Options> handles;
inline std::deque<Response> responses;
inline std::vector<Request> requests;
inline unsigned unexpected=0;
inline void reset() { responses.clear();requests.clear();unexpected=0; }
inline CURL *init() { auto result=curl_easy_init();handles.emplace(result,Options{});return result; }
inline void cleanup(CURL *handle) { handles.erase(handle);curl_easy_cleanup(handle); }
inline void clear(CURL *handle) { handles.at(handle)=Options{};curl_easy_reset(handle); }
#ifdef curl_easy_setopt
#undef curl_easy_setopt
#endif
#ifdef curl_easy_getinfo
#undef curl_easy_getinfo
#endif
template<class T> CURLcode option(CURL *handle,CURLoption key,T value) {
    auto &options=handles.at(handle);
    if constexpr (std::is_pointer_v<T> && std::is_function_v<std::remove_pointer_t<T>>) {
        if(key==CURLOPT_WRITEFUNCTION) options.write=reinterpret_cast<Callback>(value);
        else if(key==CURLOPT_READFUNCTION) options.read=reinterpret_cast<Callback>(value);
        else if(key==CURLOPT_HEADERFUNCTION) options.header=reinterpret_cast<Callback>(value);
        else if(key==CURLOPT_XFERINFOFUNCTION) options.progress=reinterpret_cast<Progress>(value);
    } else if constexpr (std::is_same_v<T,const char *> || std::is_same_v<T,char *>) {
        options.strings[key]=value?value:"";
    } else if constexpr (std::is_pointer_v<T>) {
        options.data[key]=const_cast<void *>(static_cast<const void *>(value));
    } else { options.numbers[key]=static_cast<int64_t>(value); }
    return curl_easy_setopt(handle,key,value);
}
inline CURLcode info(CURL *handle,CURLINFO key,long *value) {
    if(key!=CURLINFO_RESPONSE_CODE) return CURLE_UNKNOWN_OPTION;
    *value=handles.at(handle).status;return CURLE_OK;
}
inline CURLcode perform(CURL *handle) {
    auto &options=handles.at(handle);
    Request request;request.url=options.strings[CURLOPT_URL];request.options=options;
    request.method=options.strings.count(CURLOPT_CUSTOMREQUEST)?options.strings.at(CURLOPT_CUSTOMREQUEST):
        options.numbers[CURLOPT_NOBODY]?"HEAD":options.numbers[CURLOPT_UPLOAD]?"PUT":"GET";
    const auto list=static_cast<curl_slist *>(options.data[CURLOPT_HTTPHEADER]);
    for(auto item=list;item;item=item->next) request.headers.emplace_back(item->data);
    requests.push_back(std::move(request));
    if(responses.empty()) {++unexpected;return CURLE_COULDNT_CONNECT;}
    auto response=std::move(responses.front());responses.pop_front();
    if(response.during) response.during();
    if(options.progress && options.progress(options.data[CURLOPT_XFERINFODATA],0,0,0,0))
        return CURLE_ABORTED_BY_CALLBACK;
    if(options.numbers[CURLOPT_UPLOAD] && options.read) {
        char buffer[65536];
        for(;;) {
            const auto count=options.read(buffer,1,sizeof(buffer),options.data[CURLOPT_READDATA]);
            if(count==CURL_READFUNC_ABORT) return CURLE_READ_ERROR;
            if(!count) break;
            requests.back().upload.append(buffer,count);
        }
    }
    options.status=response.status;
    if(options.header) {
        auto line="HTTP/1.1 "+std::to_string(response.status)+" fixture\r\n";
        if(options.header(line.data(),1,line.size(),options.data[CURLOPT_HEADERDATA])!=line.size()) return CURLE_WRITE_ERROR;
        for(auto header:response.headers) {
            header+="\r\n";
            if(options.header(header.data(),1,header.size(),options.data[CURLOPT_HEADERDATA])!=header.size()) return CURLE_WRITE_ERROR;
        }
    }
    if(!response.body.empty() && options.write &&
        options.write(response.body.data(),1,response.body.size(),options.data[CURLOPT_WRITEDATA])!=response.body.size())
        return CURLE_WRITE_ERROR;
    return response.code;
}
}
#define curl_easy_init lemo::storage_test::http::init
#define curl_easy_cleanup lemo::storage_test::http::cleanup
#define curl_easy_reset lemo::storage_test::http::clear
#define curl_easy_setopt lemo::storage_test::http::option
#define curl_easy_getinfo lemo::storage_test::http::info
#define curl_easy_perform lemo::storage_test::http::perform
