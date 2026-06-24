/**
 * iceberg_lite — S3/MinIO 客户端 (libcurl + AWS Signature V4)
 */

#include "iceberg_lite/s3_io.h"

#include <cstdlib>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <sstream>

#include <curl/curl.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>

namespace iceberg_lite {

// ──── 辅助：HTTP 日期 ────
static std::string AmzDateTime() {
    time_t now = time(nullptr);
    struct tm gm;
    gmtime_r(&now, &gm);
    char buf[64];
    strftime(buf, sizeof(buf), "%Y%m%dT%H%M%SZ", &gm);
    return buf;
}

static std::string AmzDate(const std::string& amz_datetime) {
    return amz_datetime.substr(0, 8);
}

// ──── 辅助：SHA256 ────
static std::string Sha256Hex(const std::string& data) {
    unsigned char hash[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(data.c_str()), data.size(), hash);
    std::ostringstream oss;
    for (int i = 0; i < SHA256_DIGEST_LENGTH; ++i) {
        oss << std::hex << std::setfill('0') << std::setw(2) << (int)hash[i];
    }
    return oss.str();
}

// 返回原始字节（用于中间签名步骤）
static std::string HmacSha256Raw(const std::string& key, const std::string& data) {
    unsigned char result[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    HMAC(EVP_sha256(),
         key.c_str(), static_cast<int>(key.size()),
         reinterpret_cast<const unsigned char*>(data.c_str()), data.size(),
         result, &len);
    return std::string(reinterpret_cast<char*>(result), len);
}

// 返回 hex 字符串（用于最终输出）
static std::string HmacSha256Hex(const std::string& key, const std::string& data) {
    auto raw = HmacSha256Raw(key, data);
    std::ostringstream oss;
    for (unsigned char c : raw) {
        oss << std::hex << std::setfill('0') << std::setw(2) << (int)(unsigned char)c;
    }
    return oss.str();
}

// ──── 辅助：libcurl 写回调 ────
static size_t WriteCallback(void* contents, size_t size, size_t nmemb, void* userp) {
    auto* str = static_cast<std::string*>(userp);
    str->append(static_cast<char*>(contents), size * nmemb);
    return size * nmemb;
}

// ════════════════════════════════════════════
// S3Config
// ════════════════════════════════════════════

S3Config S3Config::FromEnv() {
    S3Config c;
    if (const char* ep = std::getenv("AWS_ENDPOINT_URL"))
        c.endpoint = ep;
    if (const char* ak = std::getenv("AWS_ACCESS_KEY_ID"))
        c.access_key = ak;
    if (const char* sk = std::getenv("AWS_SECRET_ACCESS_KEY"))
        c.secret_key = sk;
    if (const char* r = std::getenv("AWS_REGION"))
        c.region = r;
    // bucket：优先标准变量，其次本项目约定的 ICEBERG_S3_BUCKET（见 ~/.bashrc）
    if (const char* b = std::getenv("ICEBERG_S3_BUCKET"))
        c.bucket = b;
    return c;
}

// ════════════════════════════════════════════
// S3Client
// ════════════════════════════════════════════

S3Client::S3Client(S3Config config) : config_(std::move(config)) {
    curl_global_init(CURL_GLOBAL_ALL);
}

S3Client::~S3Client() {
    curl_global_cleanup();
}

std::string S3Client::FullPath(const std::string& key) const {
    if (config_.path_style) {
        return config_.endpoint + "/" + config_.bucket + "/" + key;
    }
    return config_.endpoint + "/" + key;
}

std::string S3Client::SignRequest(const std::string& method,
                                   const std::string& key,
                                   const std::string& payload_hash,
                                   const std::string& /*content_type*/,
                                   const std::string& amz_date) {
    std::string date_stamp = AmzDate(amz_date);
    std::string service = "s3";
    std::string scope = date_stamp + "/" + config_.region + "/" + service + "/aws4_request";

    // 提取 host（去掉 http:// 前缀）
    std::string host = config_.endpoint;
    if (host.find("://") != std::string::npos) {
        host = host.substr(host.find("://") + 3);
    }

    // Canonical Request (path-style: /bucket/key)
    std::string canonical_uri = "/" + config_.bucket + "/" + key;
    std::string canonical_querystring = "";
    std::ostringstream canonical_headers;
    canonical_headers << "host:" << host << "\n"
                      << "x-amz-content-sha256:" << payload_hash << "\n"
                      << "x-amz-date:" << amz_date << "\n";
    std::string signed_headers = "host;x-amz-content-sha256;x-amz-date";

    std::ostringstream canonical_request;
    canonical_request << method << "\n"
                      << canonical_uri << "\n"
                      << canonical_querystring << "\n"
                      << canonical_headers.str() << "\n"
                      << signed_headers << "\n"
                      << payload_hash;

    // String to Sign
    std::ostringstream string_to_sign;
    string_to_sign << "AWS4-HMAC-SHA256\n"
                   << amz_date << "\n"
                   << scope << "\n"
                   << Sha256Hex(canonical_request.str());

    // Signature（中间步骤用原始字节，最终结果用 hex）
    std::string k_date    = HmacSha256Raw("AWS4" + config_.secret_key, date_stamp);
    std::string k_region  = HmacSha256Raw(k_date, config_.region);
    std::string k_service = HmacSha256Raw(k_region, service);
    std::string k_signing = HmacSha256Raw(k_service, "aws4_request");
    std::string signature = HmacSha256Hex(k_signing, string_to_sign.str());

    std::ostringstream auth;
    auth << "AWS4-HMAC-SHA256 "
         << "Credential=" << config_.access_key << "/" << scope << ", "
         << "SignedHeaders=" << signed_headers << ", "
         << "Signature=" << signature;

    return auth.str();
}

S3Result S3Client::DoRequest(const std::string& method,
                               const std::string& key,
                               const std::string& data,
                               const std::map<std::string, std::string>& extra_headers) {
    S3Result result;
    CURL* curl = curl_easy_init();
    if (!curl) {
        result.error_msg = "curl_easy_init failed";
        return result;
    }

    std::string url = FullPath(key);
    std::string amz_date = AmzDateTime();
    std::string payload_hash = Sha256Hex(data);
    std::string content_type = "application/octet-stream";
    std::string auth = SignRequest(method, key, payload_hash, content_type, amz_date);

    std::string response_body;
    struct curl_slist* headers = nullptr;

    // 提取 host
    std::string host = config_.endpoint;
    if (host.find("://") != std::string::npos) {
        host = host.substr(host.find("://") + 3);
    }

    headers = curl_slist_append(headers, ("Authorization: " + auth).c_str());
    headers = curl_slist_append(headers, ("Host: " + host).c_str());
    headers = curl_slist_append(headers, ("x-amz-date: " + amz_date).c_str());
    headers = curl_slist_append(headers, ("x-amz-content-sha256: " + payload_hash).c_str());
    if (!data.empty()) {
        headers = curl_slist_append(headers, ("Content-Type: " + content_type).c_str());
    }

    for (auto& [hk, hv] : extra_headers) {
        headers = curl_slist_append(headers, (hk + ": " + hv).c_str());
    }

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response_body);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 30L);

    if (method == "PUT") {
        curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
        curl_easy_setopt(curl, CURLOPT_INFILESIZE, (long)data.size());
        curl_easy_setopt(curl, CURLOPT_READDATA, &data);
        curl_easy_setopt(curl, CURLOPT_READFUNCTION,
            static_cast<size_t(*)(char*, size_t, size_t, void*)>(
            [](char* ptr, size_t /*size*/, size_t nmemb, void* userp) -> size_t {
                auto* d = static_cast<std::string*>(userp);
                thread_local size_t pos = 0;
                size_t remaining = d->size() - pos;
                size_t to_copy = (std::min)(nmemb, remaining);
                if (to_copy == 0) { pos = 0; return 0; }
                memcpy(ptr, d->data() + pos, to_copy);
                pos += to_copy;
                return to_copy;
            }));
    } else if (method == "DELETE") {
        curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE");
    } else if (method == "HEAD") {
        curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
    }

    CURLcode res = curl_easy_perform(curl);
    if (res != CURLE_OK) {
        result.error_msg = std::string("curl error: ") + curl_easy_strerror(res);
        curl_easy_cleanup(curl);
        curl_slist_free_all(headers);
        return result;
    }

    long http_code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
    result.http_code = static_cast<int32_t>(http_code);
    result.data = response_body;

    result.ok = (http_code >= 200 && http_code < 300);

    if (!result.ok) {
        result.error_msg = "HTTP " + std::to_string(http_code) + ": " +
                           response_body.substr(0, 200);
    }

    curl_easy_cleanup(curl);
    curl_slist_free_all(headers);
    return result;
}

// ──── 公开方法 ────

S3Result S3Client::Get(const std::string& key) {
    return DoRequest("GET", key);
}

S3Result S3Client::Put(const std::string& key, const std::string& data) {
    return DoRequest("PUT", key, data);
}

S3Result S3Client::Delete(const std::string& key) {
    return DoRequest("DELETE", key);
}

S3Result S3Client::Head(const std::string& key) {
    return DoRequest("HEAD", key);
}

S3Result S3Client::List(const std::string& prefix) {
    std::string key = "?prefix=" + prefix + "&delimiter=/";
    // ListObjectsV2 需要 querystring
    std::string url = FullPath("") + "?list-type=2&prefix=" + prefix + "&delimiter=/";

    // 对于 List 操作，需要特殊处理 querystring
    S3Result result;
    CURL* curl = curl_easy_init();
    if (!curl) {
        result.error_msg = "curl_easy_init failed";
        return result;
    }

    std::string amz_date = AmzDateTime();
    std::string payload_hash = Sha256Hex("");
    std::string auth = SignRequest("GET", "", payload_hash, "", amz_date);
    // 签名时 key 为空，但 URL 有 querystring — 简化处理：把 querystring 加入 key
    std::string canonical_uri = "/" + config_.bucket + "/";
    std::string scope = AmzDate(amz_date) + "/" + config_.region + "/s3/aws4_request";
    std::ostringstream canonical_headers;
    canonical_headers << "host:" << config_.endpoint.substr(config_.endpoint.find("://") + 3) << "\n"
                      << "x-amz-content-sha256:" << payload_hash << "\n"
                      << "x-amz-date:" << amz_date << "\n";
    std::string signed_headers = "host;x-amz-content-sha256;x-amz-date";
    std::string canonical_querystring = "delimiter=/&list-type=2&prefix=" + prefix;

    std::ostringstream canonical_request;
    canonical_request << "GET\n" << canonical_uri << "\n"
                      << canonical_querystring << "\n"
                      << canonical_headers.str() << "\n"
                      << signed_headers << "\n"
                      << payload_hash;

    std::ostringstream string_to_sign;
    string_to_sign << "AWS4-HMAC-SHA256\n" << amz_date << "\n"
                   << scope << "\n" << Sha256Hex(canonical_request.str());

    std::string k_date    = HmacSha256Raw("AWS4" + config_.secret_key, AmzDate(amz_date));
    std::string k_region  = HmacSha256Raw(k_date, config_.region);
    std::string k_service = HmacSha256Raw(k_region, "s3");
    std::string k_signing = HmacSha256Raw(k_service, "aws4_request");
    std::string signature = HmacSha256Hex(k_signing, string_to_sign.str());

    std::ostringstream auth_header;
    auth_header << "AWS4-HMAC-SHA256 "
                << "Credential=" << config_.access_key << "/" << scope << ", "
                << "SignedHeaders=" << signed_headers << ", "
                << "Signature=" << signature;

    std::string response_body;
    struct curl_slist* headers = nullptr;
    headers = curl_slist_append(headers, ("Authorization: " + auth_header.str()).c_str());
    headers = curl_slist_append(headers, ("x-amz-date: " + amz_date).c_str());
    headers = curl_slist_append(headers, ("x-amz-content-sha256: " + payload_hash).c_str());

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response_body);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 30L);

    CURLcode res = curl_easy_perform(curl);
    if (res != CURLE_OK) {
        result.error_msg = std::string("curl error: ") + curl_easy_strerror(res);
    } else {
        long http_code = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
        result.http_code = static_cast<int32_t>(http_code);
        result.data = response_body;
        result.ok = (http_code >= 200 && http_code < 300);
        if (!result.ok) {
            result.error_msg = "HTTP " + std::to_string(http_code);
        }
    }

    curl_easy_cleanup(curl);
    curl_slist_free_all(headers);
    return result;
}

}  // namespace iceberg_lite
