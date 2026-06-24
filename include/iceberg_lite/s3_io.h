#pragma once
/**
 * iceberg_lite S3 I/O — MinIO / S3 文件读写 (C++17)
 *
 * 基于 libcurl，支持 HTTP Path-Style 访问。
 */

#include <cstdint>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace iceberg_lite {

// ──── S3 配置 ────
struct S3Config {
    std::string endpoint;           // http://172.168.22.25:19000
    std::string access_key;
    std::string secret_key;
    std::string region      = "us-east-1";
    std::string bucket;
    bool        use_ssl     = false;
    bool        path_style  = true;   // MinIO 必须 path-style

    S3Config() = default;

    // 从环境变量读取
    static S3Config FromEnv();
};

// ──── S3 操作结果 ────
struct S3Result {
    bool        ok = false;
    int32_t     http_code = 0;
    std::string data;               // 响应体
    std::string error_msg;

    explicit operator bool() const { return ok; }
};

// ──── S3 客户端 ────
class S3Client {
public:
    explicit S3Client(S3Config config);
    ~S3Client();

    // 禁止拷贝
    S3Client(const S3Client&) = delete;
    S3Client& operator=(const S3Client&) = delete;

    // ──── 基本操作 ────
    S3Result Get(const std::string& key);           // GET 对象内容
    S3Result Put(const std::string& key, const std::string& data);  // PUT 对象
    S3Result Delete(const std::string& key);        // DELETE 对象
    S3Result Head(const std::string& key);          // HEAD (检查存在)
    S3Result List(const std::string& prefix);       // LIST 对象（返回 XML）

    // ──── 路径工具 ────
    std::string FullPath(const std::string& key) const;

    const S3Config& config() const { return config_; }

private:
    S3Config config_;
    void* curl_handle_ = nullptr;  // CURL* (不暴露 curl 头文件)

    S3Result DoRequest(const std::string& method, const std::string& key,
                       const std::string& data = "",
                       const std::map<std::string, std::string>& headers = {});
    std::string SignRequest(const std::string& method, const std::string& key,
                            const std::string& payload_hash,
                            const std::string& content_type,
                            const std::string& amz_date);
};

// ──── 读取文件内容到表 ────
inline std::string ReadFileToString(S3Client& client, const std::string& key) {
    auto res = client.Get(key);
    if (!res.ok) {
        throw std::runtime_error("S3 GET failed: " + key + " - " + res.error_msg);
    }
    return res.data;
}

}  // namespace iceberg_lite
