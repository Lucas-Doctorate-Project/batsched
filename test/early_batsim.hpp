#pragma once

#include <cstdio>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <intervalset.hpp>
#include <rapidjson/document.h>
#include <zmq.hpp>

/** Runs batsched in another process and stops it at the end of the scope. */
class BatschedProcess
{
public:
    BatschedProcess(const std::string &binary, const std::string &socket_path, const std::string &variant,
        const std::string &options)
        : _socket_path(socket_path)
        , _pid(fork())
    {
        if (_pid != 0)
            return;
        const std::string endpoint = "ipc://" + socket_path;
        execl(binary.c_str(), binary.c_str(), "--socket-endpoint", endpoint.c_str(), "--variant", variant.c_str(),
            "--variant_options", options.c_str(), "--verbosity", "quiet", static_cast<char *>(nullptr));
        _exit(127);
    }

    ~BatschedProcess()
    {
        kill(_pid, SIGTERM);
        waitpid(_pid, nullptr, 0);
        std::remove(_socket_path.c_str());
    }

private:
    std::string _socket_path;
    pid_t _pid;
};

/** A stand-in for Batsim whose clock is one microsecond early whenever it delivers a call that batsched asked for.
 *
 * The real Batsim is only sometimes early, after its clock gathers rounding errors over many events. As Batsim does,
 * this one waits at least 10 microseconds for a call, and refuses to give a busy node to another job. */
class EarlyBatsim
{
public:
    struct Job
    {
        std::string id;
        double arrival;
        double walltime;
        double run_time;
        bool deferrable;
    };

    EarlyBatsim(const std::string &socket_path, int nodes)
        : _socket(_context, ZMQ_REQ)
        , _nodes(nodes)
    {
        const int timeout_ms = 5000, linger_ms = 0;
        _socket.setsockopt(ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms));
        _socket.setsockopt(ZMQ_LINGER, &linger_ms, sizeof(linger_ms));
        _socket.connect("ipc://" + socket_path);
    }

    /** Runs one-node jobs and returns their start dates by id. */
    std::map<std::string, double> run(const std::vector<Job> &jobs)
    {
        for (const Job &job : jobs)
        {
            _jobs[job.id] = job;
            _events.emplace(job.arrival, Event { "JOB_SUBMITTED", describe_submission(job) });
        }

        send(0, { "SIMULATION_BEGINS", R"({"nb_resources":)" + std::to_string(_nodes) + R"(,"config":{}})" });
        double now = 0;
        while (!_events.empty())
        {
            now = _events.begin()->first;
            const Event event = _events.begin()->second;
            _events.erase(_events.begin());
            if (event.type == "JOB_COMPLETED")
                release_nodes_of(event.job_id);
            send(now, event);
        }
        send(now, { "SIMULATION_ENDS", "{}" });
        return _starts;
    }

private:
    struct Event
    {
        std::string type;
        std::string data; //!< JSON
        std::string job_id = ""; //!< Only for JOB_COMPLETED
    };

    static std::string describe_submission(const Job &job)
    {
        const std::string id = R"("w0!)" + job.id + '"';
        return R"({"job_id":)" + id + R"(,"job":{"id":)" + id + R"(,"res":1,"walltime":)"
            + std::to_string(job.walltime) + R"(,"deferrable":)" + (job.deferrable ? "true" : "false") + "}}";
    }

    /** Sends one event and applies the decisions of the reply. */
    void send(double now, const Event &event)
    {
        const std::string date = std::to_string(now); // six decimals, as Batsim writes it
        const std::string message = R"({"now":)" + date + R"(,"events":[{"timestamp":)" + date + R"(,"type":")"
            + event.type + R"(","data":)" + event.data + "}]}";
        _socket.send(message.data(), message.size());

        zmq::message_t reply;
        if (!_socket.recv(&reply))
            throw std::runtime_error("batsched did not answer " + message);
        apply(now, std::string(static_cast<char *>(reply.data()), reply.size()));
    }

    void apply(double now, const std::string &reply)
    {
        rapidjson::Document document;
        document.Parse(reply.c_str());
        for (const rapidjson::Value &event : document["events"].GetArray())
        {
            const std::string type = event["type"].GetString();
            if (type == "CALL_ME_LATER")
                schedule_early_call(now, event["data"]["timestamp"].GetDouble());
            else if (type == "EXECUTE_JOB")
                start(now, event["data"]["job_id"].GetString(), event["data"]["alloc"].GetString());
        }
    }

    void schedule_early_call(double now, double date)
    {
        const double early = date - 1e-6;
        _events.emplace(early - now > 1e-5 ? early : now + 1e-5, Event { "REQUESTED_CALL", "{}" });
    }

    void start(double now, const std::string &full_id, const std::string &allocation)
    {
        const std::string id = full_id.substr(full_id.find('!') + 1);
        const IntervalSet nodes = IntervalSet::from_string_hyphen(allocation, " ");
        for (const auto &running : _running)
            if ((running.second & nodes).size() > 0)
                throw std::runtime_error("Nodes " + allocation + " given to " + id + " at " + std::to_string(now)
                    + " while " + running.first + " runs on them");

        const Job &job = _jobs.at(id);
        _running[id] = nodes;
        _starts[id] = now;
        _events.emplace(now + job.run_time, Event { "JOB_COMPLETED", R"({"job_id":")" + full_id + R"("})", id });
    }

    void release_nodes_of(const std::string &id)
    {
        _running.erase(id);
    }

    zmq::context_t _context;
    zmq::socket_t _socket;
    int _nodes;
    std::map<std::string, Job> _jobs;
    std::multimap<double, Event> _events; //!< By date, and in the order of insertion within a date
    std::map<std::string, IntervalSet> _running;
    std::map<std::string, double> _starts;
};
