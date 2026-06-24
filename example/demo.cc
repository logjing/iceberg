/**
 * iceberg_lite 演示
 *
 * 编译: cd iceberg-lite && mkdir -p build && cd build && cmake .. && make
 */

#include <iostream>

#include "iceberg_lite/metadata.h"
#include "iceberg_lite/s3_io.h"
#include "iceberg_lite/schema.h"

int main() {
    // ──── 1. 创建 Schema ────
    std::cout << "=== 1. Schema ===" << std::endl;
    iceberg_lite::Schema schema({
        std::make_shared<iceberg_lite::NestedField>(
            1, "id", false, iceberg_lite::IntType::Get()),
        std::make_shared<iceberg_lite::NestedField>(
            2, "name", false, iceberg_lite::StringType::Get()),
        std::make_shared<iceberg_lite::NestedField>(
            3, "score", false, iceberg_lite::DoubleType::Get()),
    });
    std::cout << schema.ToString() << std::endl;

    // ──── 2. Schema JSON 往返 ────
    std::cout << "\n=== 2. Schema JSON 往返 ===" << std::endl;
    std::string schema_json = schema.ToJson();
    std::cout << "JSON size: " << schema_json.size() << " bytes" << std::endl;
    auto schema2 = iceberg_lite::Schema::FromJson(schema_json);
    std::cout << "Roundtrip OK: " << (schema2.fields().size() == 3 ? "✓" : "✗") << std::endl;

    // ──── 3. TableMetadata JSON ────
    std::cout << "\n=== 3. TableMetadata ===" << std::endl;
    iceberg_lite::TableMetadata meta;
    meta.format_version = 2;
    meta.table_uuid = "demo-uuid";
    meta.location = "s3://sin/iceberg_warehouse/demo/test";
    meta.schemas_.push_back(schema);
    meta.current_schema_id = 0;
    meta.last_updated_ms = 1719000000000;
    std::string meta_json = meta.ToJson();
    std::cout << "Metadata JSON size: " << meta_json.size() << " bytes" << std::endl;
    auto meta2 = iceberg_lite::TableMetadata::FromJson(meta_json);
    std::cout << "Roundtrip OK: " << (meta2.table_uuid == "demo-uuid" ? "✓" : "✗") << std::endl;

    // ──── 4. S3 连接测试 ────
    // 优先读环境变量（与 plugin flush.cpp 的 ENV_S3_* 对齐，见 ~/.bashrc），
    // 缺失时回退到内置默认值，保证开箱可跑。
    std::cout << "\n=== 4. S3 连接 ===" << std::endl;
    iceberg_lite::S3Config s3_conf = iceberg_lite::S3Config::FromEnv();
    if (s3_conf.endpoint.empty())   s3_conf.endpoint   = "http://172.168.22.25:19000";
    if (s3_conf.access_key.empty()) s3_conf.access_key = "sin";
    if (s3_conf.secret_key.empty()) s3_conf.secret_key = "sinSecretKey12345678";
    if (s3_conf.bucket.empty())     s3_conf.bucket     = "sin";
    if (s3_conf.region.empty())     s3_conf.region     = "us-east-1";
    s3_conf.path_style = true;

    iceberg_lite::S3Client client(s3_conf);

    // 列出 bucket 内容
    auto list_res = client.List("iceberg_warehouse/demo/employees/");
    if (list_res.ok) {
        std::cout << "S3 List OK (" << list_res.data.size() << " bytes XML)" << std::endl;
    } else {
        std::cout << "S3 List FAILED: " << list_res.error_msg << std::endl;
    }

    // ──── 5. 读取 metadata.json ────
    std::cout << "\n=== 5. 读取远程 Iceberg 表 ===" << std::endl;
    try {
        std::string meta_json_remote = iceberg_lite::ReadFileToString(
            client, "iceberg_warehouse/demo/employees/metadata/00001-e28c5c88-9ce0-44c9-96e9-bd1618c71aa5.metadata.json");
        auto remote_meta = iceberg_lite::TableMetadata::FromJson(meta_json_remote);
        std::cout << "表 UUID: " << remote_meta.table_uuid << std::endl;
        std::cout << "位置:    " << remote_meta.location << std::endl;
        std::cout << "Schema:  " << remote_meta.CurrentSchema().fields().size() << " 列" << std::endl;
        std::cout << "快照数:  " << remote_meta.snapshots_.size() << std::endl;
        if (remote_meta.CurrentSnapshot()) {
            std::cout << "当前快照: " << remote_meta.CurrentSnapshot()->snapshot_id << std::endl;
        }
    } catch (const std::exception& e) {
        std::cout << "读取失败: " << e.what() << std::endl;
    }

    std::cout << "\n=== iceberg_lite 测试完成 ===" << std::endl;
    return 0;
}
