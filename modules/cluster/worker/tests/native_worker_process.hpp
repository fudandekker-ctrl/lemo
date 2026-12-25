#pragma once

#include "lemo/worker/client.hpp"
#include "lemo/protocol/task.hpp"
#include <cerrno>
#include <chrono>
#include <csignal>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <spawn.h>
#include <stdexcept>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

extern char **environ;

namespace lemo::test::worker_process {
namespace fs = std::filesystem;
using namespace std::chrono_literals;

inline void require(bool condition,const std::string &message) {if(!condition)throw std::runtime_error(message);}
struct Worker {
    pid_t pid=-1;
    fs::path root;
    Endpoint endpoint;
    std::string incarnation;
    Worker(const fs::path &executable,fs::path directory,uint64_t memory_bytes=8*1024*1024, bool local_reads=true,
            const std::string &experiment={}):root(std::move(directory)) {
        fs::create_directories(root);
        std::vector<std::string> arguments{executable.string(),"--worker",root.string(),std::to_string(memory_bytes),local_reads?"1":"0"};
        if (!experiment.empty()) arguments.push_back(experiment);
        std::vector<char *> argv;for(auto &argument:arguments)argv.push_back(argument.data());argv.push_back(nullptr);
        posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions,STDOUT_FILENO,(root/"worker.log").c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
        posix_spawn_file_actions_adddup2(&actions,STDOUT_FILENO,STDERR_FILENO);
        const int status=posix_spawn(&pid,executable.c_str(),&actions,nullptr,argv.data(),environ);
        posix_spawn_file_actions_destroy(&actions);
        require(status==0,"cannot start native Worker process");
        try {
            const auto deadline=std::chrono::steady_clock::now()+10s;
            while(std::chrono::steady_clock::now()<deadline) {
                std::ifstream ready(root/"ready");std::string address;
                if(ready>>address>>incarnation) {
                    endpoint=Endpoint::parse(address);
                    if(NetworkClient(endpoint).health()==incarnation)return;
                }
                std::this_thread::sleep_for(10ms);
            }
            throw std::runtime_error("native Worker did not become ready");
        } catch(...) {stop();throw;}
    }
    bool stop() {
        if (pid <= 0) return false;
        kill(pid, SIGKILL);
        pid_t reaped;
        do {
            reaped = waitpid(pid, nullptr, 0);
        } while (reaped < 0 && errno == EINTR);
        const bool stopped = reaped == pid;
        pid = -1;
        return stopped;
    }
    Worker(const Worker &) = delete;
    Worker &operator=(const Worker &) = delete;
    ~Worker(){stop();}
};
inline RemoteTask task(const fs::path &root,std::string query,uint32_t stage,NativeTaskFragment fragment,
    std::vector<TaskInput> inputs,std::vector<RemoteFile> files) {
    RemoteTask result;result.spec.identity={std::move(query),stage,0,0};
    result.spec.native_fragment=std::move(fragment);result.spec.inputs=std::move(inputs);result.files=std::move(files);
    result.spec.output_directory=root/("requested-"+std::to_string(stage));
    TaskInputPort port;port.port=1;
    for(uint32_t i=0;i<result.spec.inputs.size();++i)port.inputs.push_back(i);
    result.spec.input_ports={port};result.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    return result;
}
inline RemoteStatus await(const Worker &worker,const TaskIdentity &identity,bool running=false) {
    NetworkClient client(worker.endpoint,1000);
    const auto deadline=std::chrono::steady_clock::now()+15s;
    while(std::chrono::steady_clock::now()<deadline) {
        auto status=client.status(worker.incarnation,identity);
        if(status.state!="queued" && status.state!="running")return status;
        if(running && status.state=="running")return status;
#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
        std::this_thread::sleep_for(250us);
#else
        std::this_thread::sleep_for(5ms);
#endif
    }
    throw std::runtime_error("native Worker task deadline");
}
inline ResultManifest success(const Worker &worker,const RemoteTask &request) {
    auto status=await(worker,request.spec.identity);
    require(status.state=="succeeded" && status.result.has_value(),"native task failed: "+status.state+" "+status.detail());
    validate_result_layout(request.spec,*status.result);
    require(status.executions==1,"native attempt executed more than once");
    return *status.result;
}
inline std::string key(const ResultManifest &result) {
    return remote_task_key(result.identity)+output_suffix(result.outputs.at(0).port,result.outputs.at(0).partition);
}
} // namespace lemo::test::worker_process
