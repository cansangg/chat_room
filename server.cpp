#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "EPoller.hpp"
#include "Mysql.hpp"
#include "Redis.hpp"
#include "Json.hpp"

using json = nlohmann::json;

// 公共大厅固定频道 ID（所有用户登录时自动加入，置顶显示）
static constexpr int kLobbyRoomId = 1;
static constexpr int kLockTtlMs = 10000;          // 分布式锁 TTL：10 秒
static constexpr int kWatchdogIntervalMs = 3000;  // 看门狗续期间隔：3 秒
static const std::string kNullSentinel = "__NULL__";


// ==============================================================================
// 全局看门狗锁表：记录当前存活的分布式锁 (room_lock_key -> {token, ttl_ms})
// 后台看门狗线程持有独立 RedisClient 连接（连 redis_core），每 3 秒统一用 Lua 续期到 10 秒，防持锁进程挂掉导致永久死锁 (相比不设锁ttl)
// ==============================================================================
static std::mutex g_locks_mtx;
static std::unordered_map<std::string, std::pair<std::string, int>> g_active_locks;

// RAII 分布式锁守卫：加锁后注册到看门狗，析构时注销并用 Lua 安全解锁
struct RedisLockGuard {
    RedisClient& redis;
    std::string key;
    std::string token;
    int ttl_ms;
    bool locked = false; // 构造函数里抢锁，locked变量判断是否抢到

    RedisLockGuard(RedisClient& r, std::string k, int ttl = kLockTtlMs)
        : redis(r), key(std::move(k)), token(makeLockToken()), ttl_ms(ttl) {
        try {
            locked = redis.tryLock(key, token, ttl_ms);
            if (locked) {
                std::lock_guard<std::mutex> lk(g_locks_mtx);
                g_active_locks[key] = {token, ttl_ms};
            }
        } catch (...) {
            locked = false;
        }
    }

    ~RedisLockGuard() {
        if (locked) {
            {
                std::lock_guard<std::mutex> lk(g_locks_mtx);
                auto it = g_active_locks.find(key);
                if (it != g_active_locks.end() && it->second.first == token) {
                    g_active_locks.erase(it);
                }
            }
            try { redis.unlock(key, token); } catch (...) {}
        }
    }
};

// ==============================================================================
// 工业级事务重试引擎：精准拦截断网与死锁
// ==============================================================================
void process(const std::function<void()>& f, MysqlClient& db) {
    while (true) {
        try {
            db.begin();
            f();
            db.commit();
            return;
        } catch (const std::exception& e) {
            std::string err = e.what();
            if (err.find("connection_broken") != std::string::npos) {
                db.reconnect();
                continue;
            } else if (err.find("Retry") != std::string::npos) {
                db.rollback(); //表锁死超时，死锁回退
                continue;
            } else {
                db.rollback();
                throw std::runtime_error(err);
            }
        }
    }
}

// ==============================================================================
// 拉取历史消息：内建 防穿透 + 防击穿(分布式互斥锁+看门狗) + 防雪崩(随机TTL)
// redis_cache 存聊天记录缓存（allkeys-lru），redis_core 存分布式锁（noeviction，简化认为内存不会爆）
// ==============================================================================
static json pullHistoryWithGuard(int room_id, MysqlClient& db, RedisClient& redis_cache, RedisClient& redis_core) {
    // 1. 防穿透第一关：非法 room_id 直接拦截
    if (room_id <= 0) return json::array();

    std::string room_id_str = std::to_string(room_id);
    std::string room_info_key = "room_history_" + room_id_str;
    std::string room_lock_key = "lock:room_history:" + room_id_str;

    auto readCache = [&](json& out) -> bool {
        std::string cached;
        try { cached = redis_cache.get(room_info_key); } catch (...) { return false; }
        if (cached.empty()) return false;
        if (cached == kNullSentinel) {
            out = json::array(); // 命中空值哨兵，防穿透
            return true;
        }
        out = json::parse(cached);
        return true;
    };

    json messages = json::array();
    if (readCache(messages)) return messages;

    // 2. 防击穿：Redis 分布式互斥锁（TTL 10s + 看门狗 3s 续期）+ Double-Check + 退避重试
    for (int attempt = 0; attempt < 6; ++attempt) {
        RedisLockGuard lock(redis_core, room_lock_key, kLockTtlMs);
        if (lock.locked) {
            if (readCache(messages)) return messages;

            bool room_exists = false;
            process([&]() {
                auto r = db.query("SELECT room_id FROM rooms WHERE room_id = ?", {room_id_str});
                if (!r.empty()) {
                    room_exists = true;
                    std::string sql =
                        "SELECT u.user_name AS sender_name, m.content "
                        "FROM messages m JOIN users u ON m.message_userid = u.user_id "
                        "WHERE m.message_roomid = ? ORDER BY m.message_id DESC LIMIT 50";
                    messages = db.query(sql, {room_id_str});
                }
            }, db);

            if (!room_exists) {
                // 防穿透第二关：房间不存在，回写短 TTL 空值哨兵（30~50s）
                try { redis_cache.set(room_info_key, kNullSentinel, 30 + randomInt(0, 20)); } catch (...) {}
                return json::array();
            } else {
                // 3. 防雪崩：基础 TTL 60s + 随机抖动 0~60s，错开集中过期
                try { redis_cache.set(room_info_key, messages.dump(), 60 + randomInt(0, 60)); } catch (...) {}
                return messages;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        if (readCache(messages)) return messages;
    }

    process([&]() {
        std::string sql =
            "SELECT u.user_name AS sender_name, m.content "
            "FROM messages m JOIN users u ON m.message_userid = u.user_id "
            "WHERE m.message_roomid = ? ORDER BY m.message_id DESC LIMIT 50";
        messages = db.query(sql, {room_id_str});
    }, db);
    return messages;
}

int main() {
    Sock server;
    server.bindAndListen(8080);
    EPoller epoller;
    epoller.setListener(std::move(server));

    // 1. 初始化 MySQL 多线程全局环境
    if (mysql_library_init(0, nullptr, nullptr) != 0) {
        std::cerr << "致命错误：MySQL 全局库初始化失败！" << std::endl;
        return -1;
    }

    std::string http_response;
    std::ifstream file("index.html");
    if (file.is_open()) {
        std::stringstream buffer;
        buffer << file.rdbuf();
        std::string content = buffer.str();

        http_response = "HTTP/1.1 200 OK\r\n"
                        "Content-Type: text/html; charset=utf-8\r\n"
                        "Connection: close\r\n"
                        "Content-Length: " + std::to_string(content.size()) + "\r\n\r\n" +
                        content;
    } else {
        std::string not_found = "<h1>404 Not Found</h1>";
        http_response = "HTTP/1.1 404 Not Found\r\n"
                        "Content-Type: text/html; charset=utf-8\r\n"
                        "Connection: close\r\n"
                        "Content-Length: " + std::to_string(not_found.size()) + "\r\n\r\n" +
                        not_found;
    }

    for (int i = 1; i <= 4; i++) std::thread([&]() -> void {
        try {
            const char* db_host = std::getenv("DB_HOST") ? std::getenv("DB_HOST") : "127.0.0.1";
            const char* db_pass = std::getenv("DB_PASS") ? std::getenv("DB_PASS") : "Ltm66666@";
            const char* fallback_redis = std::getenv("REDIS_HOST") ? std::getenv("REDIS_HOST") : "127.0.0.1";
            const char* redis_cache_host = std::getenv("REDIS_CACHE_HOST") ? std::getenv("REDIS_CACHE_HOST") : fallback_redis;
            const char* redis_core_host = std::getenv("REDIS_CORE_HOST") ? std::getenv("REDIS_CORE_HOST") : fallback_redis;

            MysqlClient db;
            db.connect(db_host, "root", db_pass, "chat_db");

            RedisClient redis_cache; // 纯缓存实例（allkeys-lru）：聊天记录缓存
            redis_cache.connect(redis_cache_host, 6379);

            RedisClient redis_core;  // 核心状态实例（noeviction）：分布式锁 + 红包库存
            redis_core.connect(redis_core_host, 6379);

            // 自动建表 + 初始化默认「公共大厅」群（room_id = 1）
            try {
                process([&]() {
                    db.execute(R"(CREATE TABLE IF NOT EXISTS `users` (
                        `user_id` INT AUTO_INCREMENT PRIMARY KEY,
                        `user_name` VARCHAR(50) NOT NULL UNIQUE,
                        `user_password` VARCHAR(255) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;)");

                    db.execute(R"(CREATE TABLE IF NOT EXISTS `rooms` (
                        `room_id` INT AUTO_INCREMENT PRIMARY KEY,
                        `room_name` VARCHAR(100) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;)");

                    db.execute(R"(CREATE TABLE IF NOT EXISTS `room_members` (
                        `room_id` INT NOT NULL,
                        `user_id` INT NOT NULL,
                        PRIMARY KEY (`room_id`, `user_id`),
                        KEY `idx_user_id` (`user_id`)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;)");

                    db.execute(R"(CREATE TABLE IF NOT EXISTS `messages` (
                        `message_id` BIGINT AUTO_INCREMENT PRIMARY KEY,
                        `message_roomid` INT NOT NULL,
                        `message_userid` INT NOT NULL,
                        `content` TEXT NOT NULL,
                        `time_stamp` TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        INDEX `idx_room` (`message_roomid`, `time_stamp`)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;)");

                    db.execute(R"(CREATE TABLE IF NOT EXISTS `red_packets` (
                        `packet_id` BIGINT AUTO_INCREMENT PRIMARY KEY,
                        `room_id` INT NOT NULL,
                        `sender_id` INT NOT NULL,
                        `sender_name` VARCHAR(50) NOT NULL,
                        `title` VARCHAR(100) NOT NULL,
                        `total_count` INT NOT NULL,
                        `remain_count` INT NOT NULL,
                        `amount_each` INT NOT NULL,
                        `created_at` TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        INDEX `idx_room_created` (`room_id`, `created_at`)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;)");

                    db.execute(R"(CREATE TABLE IF NOT EXISTS `red_packet_records` (
                        `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
                        `packet_id` BIGINT NOT NULL,
                        `user_id` INT NOT NULL,
                        `user_name` VARCHAR(50) NOT NULL,
                        `amount` INT NOT NULL,
                        `grabbed_at` TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE KEY `uk_packet_user` (`packet_id`, `user_id`)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;)");

                    // 幂等创建公共大厅群（所有用户登录即自动加入）
                    db.execute("INSERT IGNORE INTO rooms (room_id, room_name) VALUES (?, ?)",
                               {std::to_string(kLobbyRoomId), "公共大厅"});
                }, db);
            } catch (const std::exception& e) {
                throw std::runtime_error(std::string("数据库建表失败: ") + e.what());
            }

            // Worker 线程主循环
            while (true) {
                Task task = task_queue.get_pop();

                Result res;
                res.fd = task.fd;
                res.user = task.user;
                res.gen = task.gen;
                res.type = 0;

                std::string cur_action;
                std::string cur_req_id;

                try {
                    if (task.req.find("GET") == 0 && task.req.find("Upgrade: websocket") != std::string::npos) {
                        std::string accept_key = getWsAcceptKey(task.req);
                        if (accept_key.empty()) throw std::runtime_error("Invalid WebSocket Key");

                        res.res = "HTTP/1.1 101 Switching Protocols\r\n"
                                  "Upgrade: websocket\r\n"
                                  "Connection: Upgrade\r\n"
                                  "Sec-WebSocket-Accept: " + accept_key + "\r\n\r\n";
                        res.type = 3;
                    } else if (task.req.find("GET") == 0) {
                        res.res = http_response;
                        res.type = 0;
                    } else {
                        json j_req = json::parse(task.req);
                        cur_action = j_req.value("action", "");
                        cur_req_id = j_req.value("req_id", "");

                        json j_res;
                        j_res["req_id"] = cur_req_id;
                        j_res["action"] = cur_action;
                        j_res["status"] = "success";

                        // ==================== 1. 心跳 ====================
                        if (cur_action == "ping") {
                            j_res["message"] = "pong";
                        }
                        // ==================== 2. 登录 / 自动注册（自动加入公共大厅） ====================
                        else if (cur_action == "login/register/logout") {
                            std::string name = j_req["data"]["name"];
                            std::string pwd = j_req["data"]["password"];

                            process([&]() {
                                auto rows = db.query(
                                    "SELECT user_id, user_password FROM users WHERE user_name = ?", {name});
                                if (rows.empty()) {
                                    db.execute("INSERT INTO users (user_name, user_password) VALUES (?, ?)",
                                               {name, pwd});
                                    auto new_user = db.query("SELECT LAST_INSERT_ID() AS user_id");
                                    res.user = std::stoi(new_user[0].at("user_id"));
                                    res.type = 1;
                                    j_res["message"] = "注册并登录成功";
                                } else {
                                    if (rows[0].at("user_password") == pwd) {
                                        res.user = std::stoi(rows[0].at("user_id"));
                                        res.type = 1;
                                        j_res["message"] = "登录成功";
                                    } else {
                                        j_res["status"] = "fail";
                                        j_res["message"] = "密码错误";
                                    }
                                }

                                // 登录/注册成功即自动加入「公共大厅」群
                                if (res.type == 1) {
                                    db.execute("INSERT IGNORE INTO room_members (room_id, user_id) VALUES (?, ?)",
                                               {std::to_string(kLobbyRoomId), std::to_string(res.user)});
                                }
                            }, db);
                        }
                        // ==================== 3. 拉取频道列表（公共大厅置顶） ====================
                        else if (cur_action == "get_rooms") {
                            if (task.user == -1) throw std::runtime_error("未登录");

                            process([&]() {
                                std::string sql =
                                    "SELECT r.room_id AS id, r.room_name AS name FROM rooms r "
                                    "JOIN room_members rm ON r.room_id = rm.room_id "
                                    "WHERE rm.user_id = ? "
                                    "ORDER BY (r.room_id = ?) DESC, r.room_id ASC";
                                j_res["data"]["rooms"] = db.query(
                                    sql, {std::to_string(task.user), std::to_string(kLobbyRoomId)});
                            }, db);
                        }
                        // ==================== 4. 拉取历史消息（防穿透 + 防击穿 + 防雪崩） ====================
                        else if (cur_action == "pull_room_history") {
                            if (task.user == -1) throw std::runtime_error("未登录");

                            int room_id = jsonToInt(j_req["data"]["room_id"], -1);
                            j_res["data"]["messages"] = pullHistoryWithGuard(room_id, db, redis_cache, redis_core);
                        }
                        // ==================== 5. 发送消息 ====================
                        else if (cur_action == "send_msg") {
                            if (task.user == -1) throw std::runtime_error("未登录");

                            int room_id = jsonToInt(j_req["data"]["room_id"], -1);
                            if (room_id <= 0) throw std::runtime_error("非法的频道 ID");
                            std::string content = j_req["data"]["content"];

                            std::vector<int> target_users;
                            std::string sender_name;

                            process([&]() {
                                target_users.clear();
                                db.execute(
                                    "INSERT INTO messages (message_roomid, message_userid, content) VALUES (?, ?, ?)",
                                    {std::to_string(room_id), std::to_string(task.user), content});
                                j_res["message"] = "发送成功";

                                auto sender_rows = db.query(
                                    "SELECT user_name FROM users WHERE user_id = ?",
                                    {std::to_string(task.user)});
                                sender_name = sender_rows[0].at("user_name");

                                auto members = db.query(
                                    "SELECT user_id FROM room_members WHERE room_id = ?",
                                    {std::to_string(room_id)});
                                for (const auto& m : members) {
                                    int uid = std::stoi(m.at("user_id"));
                                    if (uid != task.user) target_users.push_back(uid);
                                }
                            }, db);

                            try { redis_cache.del("room_history_" + std::to_string(room_id)); } catch (...) {}

                            if (!target_users.empty()) {
                                Result broadcast_res;
                                broadcast_res.fd = -1;
                                broadcast_res.user = -1;
                                broadcast_res.gen = -1;
                                broadcast_res.type = 4;
                                broadcast_res.to = std::move(target_users);

                                json j_broadcast;
                                j_broadcast["action"] = "receive_msg";
                                j_broadcast["data"] = {
                                    {"room_id", room_id},
                                    {"sender_name", sender_name},
                                    {"content", content}
                                };
                                broadcast_res.res = j_broadcast.dump();
                                result_queue.push(broadcast_res);
                            }
                        }
                        // ==================== 6. 创建频道 ====================
                        else if (cur_action == "create_room") {
                            if (task.user == -1) throw std::runtime_error("未登录");
                            std::string room_name = j_req["data"]["room_name"];
                            auto members = j_req["data"]["members"].get<std::vector<std::string>>();

                            std::vector<int> target_users;
                            int room_id_int = 0;

                            process([&]() {
                                target_users.clear();
                                db.execute("INSERT INTO rooms (room_name) VALUES (?)", {room_name});
                                auto rows = db.query("SELECT LAST_INSERT_ID() AS id");
                                std::string room_id_str = rows[0].at("id");
                                room_id_int = std::stoi(room_id_str);

                                for (const auto& m_name : members) {
                                    auto u_rows = db.query(
                                        "SELECT user_id FROM users WHERE user_name = ?", {m_name});
                                    if (!u_rows.empty()) {
                                        int uid = std::stoi(u_rows[0].at("user_id"));
                                        db.execute(
                                            "INSERT INTO room_members (room_id, user_id) VALUES (?, ?)",
                                            {room_id_str, std::to_string(uid)});
                                        if (uid != task.user) target_users.push_back(uid);
                                    } else {
                                        throw std::runtime_error("建群失败：找不到用户 [" + m_name + "]");
                                    }
                                }
                                j_res["data"]["room_id"] = room_id_int;
                            }, db);

                            if (!target_users.empty()) {
                                Result broadcast_res;
                                broadcast_res.fd = -1;
                                broadcast_res.user = -1;
                                broadcast_res.gen = -1;
                                broadcast_res.type = 4;
                                broadcast_res.to = std::move(target_users);

                                json j_broadcast;
                                j_broadcast["action"] = "receive_room";
                                j_broadcast["data"] = {
                                    {"room_id", room_id_int},
                                    {"room_name", room_name}
                                };
                                broadcast_res.res = j_broadcast.dump();
                                result_queue.push(broadcast_res);
                            }
                        }
                        
                        // ==================== 7. 拉取当前频道红包列表 ====================
                        else if (cur_action == "list_packets") {
                            if (task.user == -1) throw std::runtime_error("未登录");

                            int room_id = jsonToInt(j_req["data"]["room_id"], -1);
                            if (room_id <= 0) throw std::runtime_error("非法的频道 ID");

                            json pkt_list = json::array();
                            process([&]() {
                                std::string sql =
                                    "SELECT p.packet_id, p.room_id, p.sender_name, p.title, "
                                    "       p.total_count, p.remain_count, p.amount_each, "
                                    "       (r.id IS NOT NULL) AS grabbed "
                                    "FROM red_packets p "
                                    "LEFT JOIN red_packet_records r "
                                    "  ON p.packet_id = r.packet_id AND r.user_id = ? "
                                    "WHERE p.room_id = ? "
                                    "ORDER BY p.packet_id DESC LIMIT 15";
                                auto rows = db.query(sql, {std::to_string(task.user), std::to_string(room_id)});

                                for (const auto& r : rows) {
                                    pkt_list.push_back({
                                        {"packet_id", std::stoll(r.at("packet_id"))},
                                        {"room_id", room_id},
                                        {"sender_name", r.at("sender_name")},
                                        {"title", r.at("title")},
                                        {"total_count", std::stoi(r.at("total_count"))},
                                        {"remain_count", std::stoi(r.at("remain_count"))},
                                        {"amount_each", std::stoi(r.at("amount_each"))},
                                        {"grabbed", r.at("grabbed") == "1"}
                                    });
                                }
                            }, db);

                            j_res["data"] = {{"room_id", room_id}, {"packets", pkt_list}};
                        }
                        // ==================== 8. 发频道限量红包 (redis库存) ====================
                        else if (cur_action == "create_packet") {
                            if (task.user == -1) throw std::runtime_error("未登录");

                            int room_id = jsonToInt(j_req["data"]["room_id"], -1);
                            std::string title = j_req["data"].value("title", "频道限时福利红包");
                            int total_count = jsonToInt(j_req["data"]["total_count"], 0);
                            int amount_each = jsonToInt(j_req["data"]["amount_each"], 0);

                            if (room_id <= 0) throw std::runtime_error("非法的频道 ID");
                            if (total_count < 1 || total_count > 1000) throw std::runtime_error("红包份数需在 1 ~ 1000 之间");
                            if (amount_each < 1 || amount_each > 10000) throw std::runtime_error("单份金额需在 1 ~ 10000 之间");
                            if (title.empty()) title = "频道限时福利红包";

                            long long packet_id = 0;
                            std::string sender_name;
                            std::vector<int> target_users;

                            process([&]() {
                                target_users.clear();
                                auto u_rows = db.query(
                                    "SELECT user_name FROM users WHERE user_id = ?",
                                    {std::to_string(task.user)});
                                sender_name = u_rows[0].at("user_name");

                                db.execute(
                                    "INSERT INTO red_packets (room_id, sender_id, sender_name, title, total_count, remain_count, amount_each) "
                                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                                    {std::to_string(room_id), std::to_string(task.user), sender_name,
                                     title, std::to_string(total_count), std::to_string(total_count),
                                     std::to_string(amount_each)});
                                auto id_rows = db.query("SELECT LAST_INSERT_ID() AS id");
                                packet_id = std::stoll(id_rows[0].at("id"));

                                auto members = db.query(
                                    "SELECT user_id FROM room_members WHERE room_id = ?",
                                    {std::to_string(room_id)});
                                for (const auto& m : members) {
                                    int uid = std::stoi(m.at("user_id"));
                                    if (uid != task.user) target_users.push_back(uid);
                                }
                            }, db);

                            // 初始化 Redis 库存到 redis_core（禁止淘汰）
                            std::string stock_key = "pkt:stock:" + std::to_string(packet_id);
                            std::string users_key = "pkt:users:" + std::to_string(packet_id);
                            redis_core.set(stock_key, std::to_string(total_count), 86400 + randomInt(0, 600));
                            redis_core.del(users_key);

                            json packet_obj = {
                                {"packet_id", packet_id},
                                {"room_id", room_id},
                                {"sender_name", sender_name},
                                {"title", title},
                                {"total_count", total_count},
                                {"remain_count", total_count},
                                {"amount_each", amount_each},
                                {"grabbed", false}
                            };
                            j_res["message"] = "红包已发出";
                            j_res["data"]["packet"] = packet_obj;

                            if (!target_users.empty()) {
                                Result broadcast_res;
                                broadcast_res.fd = -1;
                                broadcast_res.user = -1;
                                broadcast_res.gen = -1;
                                broadcast_res.type = 4;
                                broadcast_res.to = std::move(target_users);

                                json j_broadcast;
                                j_broadcast["action"] = "receive_packet";
                                j_broadcast["data"] = packet_obj;
                                broadcast_res.res = j_broadcast.dump();
                                result_queue.push(broadcast_res);
                            }
                        }
                        // ==================== 9. 抢红包（redis_core Lua 原子扣减 + 缓存缺失时重建） ====================
                        else if (cur_action == "grab_packet") {
                            if (task.user == -1) throw std::runtime_error("未登录");

                            long long packet_id = jsonToInt64(j_req["data"]["packet_id"], -1);
                            int room_id = jsonToInt(j_req["data"].value("room_id", json(-1)), -1);
                            if (packet_id <= 0) throw std::runtime_error("非法的红包 ID");

                            std::string stock_key = "pkt:stock:" + std::to_string(packet_id);
                            std::string users_key = "pkt:users:" + std::to_string(packet_id);
                            std::string uid_str = std::to_string(task.user);

                            // 执行 Redis Lua 脚本：重复抢(-2) + 缓存缺失(-3) + 真抢光(-1) + 原子 DECR + SADD
                            static const std::string kGrabLua =
                                "if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -2 end "
                                "local raw = redis.call('GET', KEYS[1]) "
                                "if not raw then return -3 end "
                                "local stock = tonumber(raw) "
                                "if not stock or stock <= 0 then return -1 end "
                                "local left = redis.call('DECR', KEYS[1]) "
                                "redis.call('SADD', KEYS[2], ARGV[1]) "
                                "redis.call('EXPIRE', KEYS[2], tonumber(ARGV[2])) "
                                "return left";

                            // MySQL 落库失败时的原子补偿脚本：移除已抢用户并把库存加回 1
                            static const std::string kRollbackLua =
                                "if redis.call('SREM', KEYS[2], ARGV[1]) == 1 then "
                                "  return redis.call('INCR', KEYS[1]) "
                                "end "
                                "return 0";

                            long long left = redis_core.evalInt(kGrabLua, {stock_key, users_key}, {uid_str, "86400"});

                            // 缓存缺失(-3)：加分布式锁从 MySQL 回源重建库存与已抢集合，再重跑一次 Lua
                            if (left == -3) {
                                std::string pkt_rebuild_lock = "lock:pkt_rebuild:" + std::to_string(packet_id);
                                for (int attempt = 0; attempt < 5; ++attempt) {
                                    RedisLockGuard lock(redis_core, pkt_rebuild_lock, kLockTtlMs);
                                    if (lock.locked) {
                                        if (redis_core.get(stock_key).empty()) {
                                            bool packet_exists = false;
                                            int db_remain = 0;
                                            std::vector<std::string> grabbed_uids;

                                            process([&]() {
                                                grabbed_uids.clear();
                                                auto p = db.query(
                                                    "SELECT remain_count FROM red_packets WHERE packet_id = ?",
                                                    {std::to_string(packet_id)});
                                                if (!p.empty()) {
                                                    packet_exists = true;
                                                    db_remain = std::stoi(p[0].at("remain_count"));
                                                    auto recs = db.query(
                                                        "SELECT user_id FROM red_packet_records WHERE packet_id = ?",
                                                        {std::to_string(packet_id)});
                                                    for (const auto& r : recs) grabbed_uids.push_back(r.at("user_id"));
                                                }
                                            }, db);

                                            if (packet_exists) {
                                                int ttl = 86400 + randomInt(0, 600);
                                                redis_core.del(users_key);
                                                if (!grabbed_uids.empty()) {
                                                    for (const auto& u : grabbed_uids) redis_core.sadd(users_key, u);
                                                    redis_core.evalInt(
                                                        "return redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))",
                                                        {users_key}, {std::to_string(ttl)});
                                                }
                                                redis_core.set(stock_key, std::to_string(db_remain), ttl);
                                                break; // 缓存已建好，退出执行Lua脚本
                                            } else {
                                                break; // 红包不存在，不建缓存
                                            }
                                        } else {
                                            break; //缓存已建好，退出执行Lua脚本
                                        }
                                    }
                                    std::this_thread::sleep_for(std::chrono::milliseconds(30));
                                    if (!redis_core.get(stock_key).empty()) break;
                                }
                                // 现在可能缓存建好，也可能5次重试失败还没建缓存,也可能红包id不存在没建缓存
                                left = redis_core.evalInt(kGrabLua, {stock_key, users_key}, {uid_str, "86400"});
                            }

                            if (left == -3) {
                                j_res["status"] = "fail";
                                j_res["message"] = "红包不存在或系统繁忙，请稍后重试";
                                j_res["data"] = {{"packet_id", packet_id}, {"code", "RETRY"}};
                            } else if (left == -2) {
                                j_res["status"] = "fail";
                                j_res["message"] = "你已经抢过该红包";
                                j_res["data"] = {{"packet_id", packet_id}, {"code", "ALREADY_GRABBED"}};
                            } else if (left == -1) {
                                j_res["status"] = "fail";
                                j_res["message"] = "手慢了，红包已抢完";
                                j_res["data"] = {{"packet_id", packet_id}, {"code", "SOLD_OUT"}, {"remain_count", 0}};
                            } else {
                                int amount_each = 0;
                                int actual_room_id = room_id;
                                std::string grabber_name;
                                std::vector<int> target_users;

                                try {
                                    process([&]() {
                                        target_users.clear();
                                        auto p_rows = db.query(
                                            "SELECT room_id, amount_each FROM red_packets WHERE packet_id = ?",
                                            {std::to_string(packet_id)});
                                        actual_room_id = std::stoi(p_rows[0].at("room_id"));
                                        amount_each = std::stoi(p_rows[0].at("amount_each"));

                                        db.execute(
                                            "UPDATE red_packets SET remain_count = remain_count - 1 "
                                            "WHERE packet_id = ? AND remain_count > 0",
                                            {std::to_string(packet_id)});

                                        auto u_rows = db.query(
                                            "SELECT user_name FROM users WHERE user_id = ?", {uid_str});
                                        grabber_name = u_rows[0].at("user_name");

                                        db.execute(
                                            "INSERT INTO red_packet_records (packet_id, user_id, user_name, amount) "
                                            "VALUES (?, ?, ?, ?)",
                                            {std::to_string(packet_id), uid_str, grabber_name,
                                             std::to_string(amount_each)});

                                        auto members = db.query(
                                            "SELECT user_id FROM room_members WHERE room_id = ?",
                                            {std::to_string(actual_room_id)});
                                        for (const auto& m : members) {
                                            int uid = std::stoi(m.at("user_id"));
                                            if (uid != task.user) target_users.push_back(uid);
                                        }
                                    }, db);
                                } catch (...) {
                                    try { redis_core.evalInt(kRollbackLua, {stock_key, users_key}, {uid_str}); } catch (...) {}
                                    throw;
                                }

                                j_res["message"] = "抢到 ¥" + std::to_string(amount_each) + " 红包！";
                                j_res["data"] = {
                                    {"packet_id", packet_id},
                                    {"room_id", actual_room_id},
                                    {"amount", amount_each},
                                    {"remain_count", left},
                                    {"grabber_name", grabber_name},
                                    {"code", "OK"}
                                };

                                if (!target_users.empty()) {
                                    Result broadcast_res;
                                    broadcast_res.fd = -1;
                                    broadcast_res.user = -1;
                                    broadcast_res.gen = -1;
                                    broadcast_res.type = 4;
                                    broadcast_res.to = std::move(target_users);

                                    json j_broadcast;
                                    j_broadcast["action"] = "packet_grabbed";
                                    j_broadcast["data"] = {
                                        {"packet_id", packet_id},
                                        {"room_id", actual_room_id},
                                        {"grabber_name", grabber_name},
                                        {"amount", amount_each},
                                        {"remain_count", left}
                                    };
                                    broadcast_res.res = j_broadcast.dump();
                                    result_queue.push(broadcast_res);
                                }
                            }
                        } else {
                            throw std::runtime_error("未知操作指令: " + cur_action);
                        }

                        res.res = j_res.dump();
                    }
                } catch (const std::exception& e) {
                    json err;
                    err["req_id"] = cur_req_id;
                    err["action"] = cur_action;
                    err["status"] = "error";
                    err["message"] = e.what();
                    res.res = err.dump();
                    res.type = 0;
                }

                result_queue.push(res);
                Notice(notice_fd);
            }
        } catch (const std::exception& e) {
            std::cerr << "Worker 线程启动失败或崩溃: " << e.what() << std::endl;
        }
    }).detach();

    // 分布式锁看门狗（Watchdog）后台线程：独立连接 redis_core，每 3s 扫描活跃锁并 Lua 续期回 10s
    std::thread([]() -> void {
        static const std::string kRenewLua =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then "
            "  return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2])) "
            "else "
            "  return 0 "
            "end";

        const char* fallback_redis = std::getenv("REDIS_HOST") ? std::getenv("REDIS_HOST") : "127.0.0.1";
        const char* redis_core_host = std::getenv("REDIS_CORE_HOST") ? std::getenv("REDIS_CORE_HOST") : fallback_redis;
        RedisClient watchdog_redis;
        try { watchdog_redis.connect(redis_core_host, 6379); } catch (...) {}

        while (true) {
            std::this_thread::sleep_for(std::chrono::milliseconds(kWatchdogIntervalMs));

            std::unordered_map<std::string, std::pair<std::string, int>> snapshot;
            {
                std::lock_guard<std::mutex> lk(g_locks_mtx);
                if (g_active_locks.empty()) continue;
                snapshot = g_active_locks;
            }

            for (const auto& [room_lock_key, info] : snapshot) {
                try {
                    watchdog_redis.evalInt(kRenewLua, {room_lock_key},
                                           {info.first, std::to_string(info.second)});
                } catch (...) {}
            }
        }
    }).detach();

    // 心跳线程
    std::thread([&]() -> void {
        while (true) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5 * 1000));
            result_queue.push(Result{-1, -1, -1, "", 5, {}});
            Notice(notice_fd);
        }
    }).detach();

    std::cout << "Server is running..." << std::endl;
    epoller.poll(-1);
    mysql_library_end();
    return 0;
}