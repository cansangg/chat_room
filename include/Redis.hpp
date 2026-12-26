#pragma once
#include <hiredis/hiredis.h>
#include <string>
#include <vector>
#include <unordered_map>
#include <stdexcept>
#include <iostream>
#include <thread>
#include <chrono>
#include <cstdarg>

class RedisClient {
private:
    redisContext* context = nullptr;
    std::string host_ = "127.0.0.1";
    int port_ = 6379;

    // 内部重连函数
    bool try_reconnect() {
        if (context) {
            redisFree(context);
            context = nullptr;
        }
        context = redisConnect(host_.c_str(), port_);
        if (context != nullptr && context->err == 0) {
            return true; // 重连成功
        }
        return false;
    }

    // 统一底层执行函数：负责发指令，发现断连自动重连并重发
    redisReply* execute(const char* format, ...) {
        if (context == nullptr || context->err) {
            if (!try_reconnect()) {
                throw std::runtime_error("Redis 断连且自动重连失败");
            }
        }

        va_list args;
        va_start(args, format);
        redisReply* reply = (redisReply*)redisvCommand(context, format, args);
        va_end(args);

        // 如果返回 nullptr 或 context->err 不为 0，说明网络断连了，尝试重连
        if (reply == nullptr || context->err) {
            if (reply) freeReplyObject(reply);

            if (!try_reconnect()) {
                throw std::runtime_error("Redis 断连且自动重连失败");
            }

            // 重连成功，把刚才失败的指令再重发一次
            va_start(args, format);
            reply = (redisReply*)redisvCommand(context, format, args);
            va_end(args);

            if (reply == nullptr || context->err) {
                if (reply) freeReplyObject(reply);
                throw std::runtime_error("Redis 重连后指令依然执行失败");
            }
        }

        // 如果指令本身报错（比如类型冲突 WRONGTYPE），先释放 reply 再抛异常
        if (reply->type == REDIS_REPLY_ERROR) {
            std::string err_msg = reply->str;
            freeReplyObject(reply);
            throw std::runtime_error("Redis 指令错误: " + err_msg);
        }

        return reply;
    }

public:
    RedisClient() {}

    ~RedisClient() {
        if (context) redisFree(context);
    }

    // 1. 连接 Redis（完全兼容你原来的写法）
    void connect(const std::string& host = "127.0.0.1", int port = 6379) {
        host_ = host;
        port_ = port;
        if (context) redisFree(context);

        context = redisConnect(host_.c_str(), port_);
        if (context == nullptr || context->err) {
            std::string err_msg = context ? context->errstr : "";
            if (context) { redisFree(context); context = nullptr; }
            throw std::runtime_error("Redis 连接失败: " + err_msg);
        }
    }

    // 删除键
    void del(const std::string& key) {
        redisReply* reply = execute("DEL %s", key.c_str());
        freeReplyObject(reply);
    }

    // ==========================================
    // 类型 1：String 操作（完全兼容你原来的 set / get）
    // ==========================================
    void set(const std::string& key, const std::string& value, int expire_seconds = 60) {
        redisReply* reply = execute("SETEX %s %d %s", key.c_str(), expire_seconds, value.c_str());
        freeReplyObject(reply);
    }

    std::string get(const std::string& key) {
        redisReply* reply = execute("GET %s", key.c_str());
        std::string result = "";
        if (reply->type == REDIS_REPLY_STRING) {
            result = reply->str;
        }
        freeReplyObject(reply);
        return result;
    }

    // ==========================================
    // 类型 2：Hash 操作 (HSET / HGET / HGETALL)
    // ==========================================
    void hset(const std::string& key, const std::string& field, const std::string& value) {
        redisReply* reply = execute("HSET %s %s %s", key.c_str(), field.c_str(), value.c_str());
        freeReplyObject(reply);
    }

    std::string hget(const std::string& key, const std::string& field) {
        redisReply* reply = execute("HGET %s %s", key.c_str(), field.c_str());
        std::string result = "";
        if (reply->type == REDIS_REPLY_STRING) {
            result = reply->str;
        }
        freeReplyObject(reply);
        return result;
    }

    std::unordered_map<std::string, std::string> hgetall(const std::string& key) {
        redisReply* reply = execute("HGETALL %s", key.c_str());
        std::unordered_map<std::string, std::string> res;
        if (reply->type == REDIS_REPLY_ARRAY) {
            for (size_t i = 0; i + 1 < reply->elements; i += 2) {
                res[reply->element[i]->str] = reply->element[i + 1]->str;
            }
        }
        freeReplyObject(reply);
        return res;
    }

    // ==========================================
    // 类型 3：List 操作 (LPUSH / RPUSH / RPOP / LRANGE)
    // ==========================================
    void lpush(const std::string& key, const std::string& value) {
        redisReply* reply = execute("LPUSH %s %s", key.c_str(), value.c_str());
        freeReplyObject(reply);
    }

    void rpush(const std::string& key, const std::string& value) {
        redisReply* reply = execute("RPUSH %s %s", key.c_str(), value.c_str());
        freeReplyObject(reply);
    }

    std::string rpop(const std::string& key) {
        redisReply* reply = execute("RPOP %s", key.c_str());
        std::string result = "";
        if (reply->type == REDIS_REPLY_STRING) {
            result = reply->str;
        }
        freeReplyObject(reply);
        return result;
    }

    std::vector<std::string> lrange(const std::string& key, int start = 0, int stop = -1) {
        redisReply* reply = execute("LRANGE %s %d %d", key.c_str(), start, stop);
        std::vector<std::string> res;
        if (reply->type == REDIS_REPLY_ARRAY) {
            for (size_t i = 0; i < reply->elements; ++i) {
                res.push_back(reply->element[i]->str);
            }
        }
        freeReplyObject(reply);
        return res;
    }

    // ==========================================
    // 类型 4：Set 操作 (SADD / SISMEMBER / SMEMBERS)
    // ==========================================
    void sadd(const std::string& key, const std::string& member) {
        redisReply* reply = execute("SADD %s %s", key.c_str(), member.c_str());
        freeReplyObject(reply);
    }

    bool sismember(const std::string& key, const std::string& member) {
        redisReply* reply = execute("SISMEMBER %s %s", key.c_str(), member.c_str());
        bool is_member = (reply->type == REDIS_REPLY_INTEGER && reply->integer == 1);
        freeReplyObject(reply);
        return is_member;
    }

    std::vector<std::string> smembers(const std::string& key) {
        redisReply* reply = execute("SMEMBERS %s", key.c_str());
        std::vector<std::string> res;
        if (reply->type == REDIS_REPLY_ARRAY) {
            for (size_t i = 0; i < reply->elements; ++i) {
                res.push_back(reply->element[i]->str);
            }
        }
        freeReplyObject(reply);
        return res;
    }

    // ==========================================
    // 类型 5：ZSet 操作 (ZADD / ZRANGE)
    // ==========================================
    void zadd(const std::string& key, double score, const std::string& member) {
        redisReply* reply = execute("ZADD %s %f %s", key.c_str(), score, member.c_str());
        freeReplyObject(reply);
    }

    std::vector<std::string> zrange(const std::string& key, int start = 0, int stop = -1) {
        redisReply* reply = execute("ZRANGE %s %d %d", key.c_str(), start, stop);
        std::vector<std::string> res;
        if (reply->type == REDIS_REPLY_ARRAY) {
            for (size_t i = 0; i < reply->elements; ++i) {
                res.push_back(reply->element[i]->str);
            }
        }
        freeReplyObject(reply);
        return res;
    }

    // ==========================================
    // 通用扩展：分布式锁
    // ==========================================
    bool tryLock(const std::string& lock_key, const std::string& token, int ttl_ms = 10000) {
        redisReply* reply = execute("SET %s %s NX PX %d", lock_key.c_str(), token.c_str(), ttl_ms);
        bool locked = (reply->type == REDIS_REPLY_STATUS && reply->str && std::string(reply->str) == "OK");
        freeReplyObject(reply);
        return locked;
    }

    void unlock(const std::string& lock_key, const std::string& token) {
        static const std::string kUnlockLua =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end";
        execLua(kUnlockLua, {lock_key}, {token});
    }

    // 自定义Lua脚本
    long long execLua(const std::string& script,
                      const std::vector<std::string>& keys,
                      const std::vector<std::string>& args) {
        if (context == nullptr || context->err) {
            if (!try_reconnect()) throw std::runtime_error("Redis 断连且自动重连失败");
        }

        std::vector<std::string> cmd;
        cmd.reserve(3 + keys.size() + args.size());
        cmd.push_back("EVAL");
        cmd.push_back(script);
        cmd.push_back(std::to_string(keys.size()));
        for (const auto& k : keys) cmd.push_back(k);
        for (const auto& a : args) cmd.push_back(a);

        std::vector<const char*> argv(cmd.size());
        std::vector<size_t> argvlen(cmd.size());
        for (size_t i = 0; i < cmd.size(); ++i) {
            argv[i] = cmd[i].data();
            argvlen[i] = cmd[i].size();
        }

        auto* reply = (redisReply*)redisCommandArgv(context, (int)cmd.size(), argv.data(), argvlen.data());
        if (reply == nullptr || context->err) {
            if (reply) freeReplyObject(reply);
            if (!try_reconnect()) throw std::runtime_error("Redis 断连重连失败");
            reply = (redisReply*)redisCommandArgv(context, (int)cmd.size(), argv.data(), argvlen.data());
            if (reply == nullptr || context->err) {
                if (reply) freeReplyObject(reply);
                throw std::runtime_error("Redis EVAL 执行失败");
            }
        }
        if (reply->type == REDIS_REPLY_ERROR) {
            std::string err_msg = reply->str;
            freeReplyObject(reply);
            throw std::runtime_error("Redis Lua 错误: " + err_msg);
        }

        long long ret = (reply->type == REDIS_REPLY_INTEGER) ? reply->integer : -1;
        freeReplyObject(reply);
        return ret;
    }
};