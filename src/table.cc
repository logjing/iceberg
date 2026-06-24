/**
 * iceberg_lite — IcebergTable 高级 API
 *
 * 元数据层：纯 C++17
 * 数据层 (Parquet I/O)：Python/PyArrow 桥接（可替换为 Arrow C++）
 */

#include "iceberg_lite/table.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <memory>
#include <sstream>
#include <uuid/uuid.h>

#include "nlohmann/json.hpp"

using json = nlohmann::json;

namespace iceberg_lite {

// ──── 内部：UUID 生成 ────
static std::string GenerateUUID() {
    uuid_t id;
    uuid_generate(id);
    char buf[37];
    uuid_unparse(id, buf);
    return buf;
}

// ──── 内部：当前时间戳(ms) ────
static int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// Convert table_path like "iceberg_warehouse/flush_test/employees"
// to pyiceberg tuple format: ('iceberg_warehouse', 'flush_test', 'employees')
static std::string PyicebergTableIdent(const std::string& table_path) {
    std::ostringstream oss;
    oss << "(";
    size_t start = 0;
    bool first = true;
    while (start < table_path.size()) {
        size_t end = table_path.find('/', start);
        if (end == std::string::npos) end = table_path.size();
        if (!first) oss << ", ";
        oss << "'" << table_path.substr(start, end - start) << "'";
        first = false;
        start = end + 1;
    }
    oss << ")";
    return oss.str();
}

// ──── S3 配置环境变量名 ────
// 与 plugin/flush.cpp 中的 ENV_S3_* 保持一致，新增 ICEBERG_S3_BUCKET。
// 凭据通过进程环境变量传给 popen 的 python3 子进程，避免落到临时脚本文件或 argv。
static const char* kEnvS3Endpoint    = "ICEBERG_S3_ENDPOINT";
static const char* kEnvS3AccessKey    = "ICEBERG_S3_ACCESS_KEY_ID";
static const char* kEnvS3SecretKey    = "ICEBERG_S3_SECRET_ACCESS_KEY";
static const char* kEnvS3Region       = "ICEBERG_S3_REGION";
static const char* kEnvS3Bucket       = "ICEBERG_S3_BUCKET";

// 把当前 S3Config 注入进程环境变量（供后续 popen 的 python3 子进程继承）。
// 覆盖式写入：每次 flush/scan/delete 都用当次解析出的凭据刷新环境，
// 因此多张外表指向不同 bucket 时各自取到正确值。
static void SetS3Env(const S3Config& cfg) {
    setenv(kEnvS3Endpoint,  cfg.endpoint.c_str(),    1);
    setenv(kEnvS3AccessKey, cfg.access_key.c_str(),   1);
    setenv(kEnvS3SecretKey, cfg.secret_key.c_str(),   1);
    setenv(kEnvS3Region,    cfg.region.c_str(),       1);
    setenv(kEnvS3Bucket,    cfg.bucket.c_str(),       1);
}

// 公共 Python 头：从环境变量读 S3 配置并构造 SqlCatalog / boto3 client，
// 供 LoadManifest / ScanAll / Append / Delete 的脚本复用。
// 不再拼接任何凭据字面量，脚本文件本身不含敏感信息。
static const char* kPyEnvHeader = R"PY(
import os
_E = os.environ
_EP   = _E['ICEBERG_S3_ENDPOINT']
_AK   = _E['ICEBERG_S3_ACCESS_KEY_ID']
_SK   = _E['ICEBERG_S3_SECRET_ACCESS_KEY']
_RG   = _E.get('ICEBERG_S3_REGION', 'us-east-1')
_BKT  = _E['ICEBERG_S3_BUCKET']
from pyiceberg.catalog.sql import SqlCatalog
def _catalog():
    return SqlCatalog('x', **{
        'uri': 'sqlite:////tmp/_iceberg_lite_catalog.db',
        'warehouse': 's3://' + _BKT + '/',
        's3.endpoint': _EP,
        's3.access-key-id': _AK,
        's3.secret-access-key': _SK,
    })
def _boto():
    import boto3
    from botocore.client import Config
    return boto3.client('s3',
        endpoint_url=_EP,
        aws_access_key_id=_AK,
        aws_secret_access_key=_SK,
        config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}),
        region_name=_RG)
def _load_or_register(table_ident):
    cat = _catalog()
    try:
        return cat.load_table(table_ident)
    except Exception:
        _s3 = _boto()
        _tp = '/'.join(table_ident)
        _resp = _s3.list_objects_v2(Bucket=_BKT, Prefix=_tp + '/metadata/')
        _metas = sorted([o['Key'] for o in _resp.get('Contents', []) if o['Key'].endswith('.metadata.json')], reverse=True)
        if not _metas:
            raise RuntimeError('No metadata file found for table ' + _tp)
        _parts = _tp.rsplit('/', 1)
        _ns = tuple(_parts[0].split('/')) if len(_parts) > 1 else ()
        if _ns:
            try: cat.create_namespace(_ns)
            except Exception: pass
        return cat.register_table(table_ident, metadata_location='s3://' + _BKT + '/' + _metas[0])
)PY";

// ════════════════════════════════════════════
// Open — 从 S3 读取 metadata.json
// ════════════════════════════════════════════

IcebergTable IcebergTable::Open(S3Client& client, const std::string& table_path) {
    IcebergTable t;
    t.client_ = &client;
    t.table_path_ = table_path;

    std::string meta_key = table_path + "/metadata/" +
        [&]() -> std::string {
            // 先尝试读 version-hint.text（Iceberg v2 元数据）
            std::string hint_key = table_path + "/metadata/version-hint.text";
            auto hint = client.Get(hint_key);
            if (hint.ok && !hint.data.empty()) {
                auto v = hint.data;
                v.erase(v.find_last_not_of("\n\r ") + 1);
                // 列出 metadata 目录，找最新的 00001-*.metadata.json
                auto list_res = client.List(table_path + "/metadata/");
                if (list_res.ok) {
                    auto& data = list_res.data;
                    size_t pos = data.rfind(".metadata.json");
                    if (pos != std::string::npos) {
                        size_t start = data.rfind("<Key>", pos);
                        if (start != std::string::npos) {
                            start += 5;
                            size_t end = data.find("</Key>", start);
                            if (end != std::string::npos) {
                                auto full = data.substr(start, end - start);
                                auto prefix = table_path + "/metadata/";
                                if (full.find(prefix) == 0)
                                    return full.substr(prefix.size());
                                return full;
                            }
                        }
                    }
                }
            }
            // fallback: 列出 metadata 目录找最新 .metadata.json
            auto list_res = client.List(table_path + "/metadata/");
            if (list_res.ok) {
                // 简单字符串搜索找 .metadata.json
                auto& data = list_res.data;
                // 查找最后一个 v*.metadata.json
                size_t pos = data.rfind(".metadata.json");
                if (pos != std::string::npos) {
                    size_t start = data.rfind("<Key>", pos);
                    if (start != std::string::npos) {
                        start += 5;
                        size_t end = data.find("</Key>", start);
                        if (end != std::string::npos) {
                            // 提取相对路径（去掉 table_path/ 前缀）
                            auto full = data.substr(start, end - start);
                            auto prefix = table_path + "/metadata/";
                            if (full.find(prefix) == 0)
                                return full.substr(prefix.size());
                            return full;
                        }
                    }
                }
            }
            return std::string("");
        }();

    std::string meta_json = ReadFileToString(client, meta_key);
    t.metadata_ = TableMetadata::FromJson(meta_json);

    // 加载 manifest 中的数据文件列表
    t.LoadManifest();

    return t;
}

// ════════════════════════════════════════════
// Create — 创建新表
// ════════════════════════════════════════════

IcebergTable IcebergTable::Create(S3Client& client,
                                    const std::string& table_path,
                                    const Schema& schema,
                                    const PartitionSpec& partition) {
    IcebergTable t;
    t.client_ = &client;
    t.table_path_ = table_path;

    auto& m = t.metadata_;
    m.format_version = 2;
    m.table_uuid = GenerateUUID();
    m.location = std::string("s3://") + client.config().bucket + "/" + table_path;
    m.last_updated_ms = NowMs();

    // Schema
    Schema s0 = schema;
    s0.schema_id = 0;
    m.schemas_.push_back(s0);
    m.current_schema_id = 0;

    // Partition
    PartitionSpec p0 = partition;
    p0.spec_id = 0;
    m.partition_specs_.push_back(p0);
    m.default_spec_id = 0;

    // SortOrder (unsorted)
    SortOrder so;
    so.order_id = 0;
    m.sort_orders_.push_back(so);
    m.default_sort_order_id = 0;

    // 写入 metadata
    t.SaveMetadata();

    return t;
}

// ════════════════════════════════════════════
// LoadManifest — 解析 manifest list + manifest
// ════════════════════════════════════════════

void IcebergTable::LoadManifest() {
    const Snapshot* snap = metadata_.CurrentSnapshot();
    if (!snap) return;

    // 使用 Python 解析 Avro manifest
    // 凭据经 SetS3Env 注入子进程环境变量，脚本本身不含敏感信息
    SetS3Env(client_->config());

    // 构造 Python 脚本
    std::ostringstream py;
    py << kPyEnvHeader
       << "tbl = _load_or_register(" << PyicebergTableIdent(table_path_) << ")\n"
       << "result = tbl.scan().to_arrow()\n"
       << "print(json.dumps({'rows': len(result)}))\n";

    // 保存脚本到临时文件
    std::string tmp_path = "/tmp/_iceberg_lite_load_manifest.py";
    std::ofstream(tmp_path) << py.str();

    // 执行（继承当前进程环境变量）
    std::string cmd = "python3 " + tmp_path + " 2>/dev/null";
    FILE* pipe = popen(cmd.c_str(), "r");
    if (pipe) {
        char buf[4096];
        std::string output;
        while (fgets(buf, sizeof(buf), pipe)) output += buf;
        pclose(pipe);

        // 解析输出获取行数
        try {
            auto j = json::parse(output);
            int64_t rows = j.value("rows", 0);
            // 暂时不填充 data_files_，留空（简化）
            (void)rows;
        } catch (...) {}
    }
}

// ════════════════════════════════════════════
// ScanAll — 全表扫描
// ════════════════════════════════════════════

std::vector<Record> IcebergTable::ScanAll() {
    std::vector<Record> records;

    // 使用 Python PyIceberg 读取
    // 凭据经 SetS3Env 注入子进程环境变量
    SetS3Env(client_->config());

    std::ostringstream py;
    py << kPyEnvHeader
       << "tbl = _load_or_register(" << PyicebergTableIdent(table_path_) << ")\n"
       << "result = tbl.scan().to_arrow()\n"
       << "cols = result.column_names\n"
       << "data = []\n"
       << "for i in range(len(result)):\n"
       << "    row = {}\n"
       << "    for c in cols:\n"
       << "        v = result[c][i].as_py()\n"
       << "        row[c] = v\n"
       << "    data.append(row)\n"
       << "print(json.dumps({'columns': cols, 'data': data}))\n";

    std::string tmp_path = "/tmp/_iceberg_lite_scan.py";
    std::ofstream(tmp_path) << py.str();

    std::string cmd = "python3 " + tmp_path + " 2>/dev/null";
    FILE* pipe = popen(cmd.c_str(), "r");
    if (!pipe) return records;

    char buf[65536];
    std::string output;
    while (fgets(buf, sizeof(buf), pipe)) output += buf;
    pclose(pipe);

    try {
        auto j = json::parse(output);
        auto& schema = metadata_.CurrentSchema();
        auto fields = schema.fields();

        for (auto& row_j : j["data"]) {
            Record rec;
            for (auto& f : fields) {
                std::string name = f->name;
                if (row_j.contains(name)) {
                    auto& v = row_j[name];
                    if (v.is_null()) {
                        rec.values.emplace_back(nullptr);
                    } else if (v.is_boolean()) {
                        rec.values.emplace_back(v.get<bool>());
                    } else if (v.is_number_integer()) {
                        rec.values.emplace_back(v.get<int64_t>());
                    } else if (v.is_number_float()) {
                        rec.values.emplace_back(v.get<double>());
                    } else if (v.is_string()) {
                        rec.values.emplace_back(v.get<std::string>());
                    } else {
                        rec.values.emplace_back(nullptr);
                    }
                } else {
                    rec.values.emplace_back(nullptr);
                }
            }
            records.push_back(rec);
        }
    } catch (...) {}

    return records;
}

int64_t IcebergTable::TotalRowCount() const {
    int64_t total = 0;
    for (auto& df : data_files_) total += df.record_count;
    return total;
}

// ════════════════════════════════════════════
// Append — 追加数据（Python 桥接）
// ════════════════════════════════════════════

void IcebergTable::Append(const std::vector<Record>& records) {
    if (records.empty()) return;

    auto& schema = metadata_.CurrentSchema();
    auto fields = schema.fields();

    // 构建 Python 脚本
    // 凭据经 SetS3Env 注入子进程环境变量，脚本本身不含敏感信息
    SetS3Env(client_->config());

    std::ostringstream py;
    py << "import json, pyarrow as pa\n"
       << kPyEnvHeader
       << "tbl = _load_or_register(" << PyicebergTableIdent(table_path_) << ")\n\n"
       << "# 构建数据\n"
       << "data = {}\n";

    for (auto& f : fields) {
        py << "data['" << f->name << "'] = []\n";
    }

    for (auto& rec : records) {
        for (size_t i = 0; i < fields.size() && i < rec.values.size(); ++i) {
            auto& name = fields[i]->name;
            auto& val = rec.values[i];
            std::visit([&](auto&& v) {
                using T = std::decay_t<decltype(v)>;
                if constexpr (std::is_same_v<T, std::nullptr_t>) {
                    py << "data['" << name << "'].append(None)\n";
                } else if constexpr (std::is_same_v<T, bool>) {
                    py << "data['" << name << "'].append(" << (v ? "True" : "False") << ")\n";
                } else if constexpr (std::is_same_v<T, int32_t>) {
                    py << "data['" << name << "'].append(" << v << ")\n";
                } else if constexpr (std::is_same_v<T, int64_t>) {
                    py << "data['" << name << "'].append(" << v << ")\n";
                } else if constexpr (std::is_same_v<T, float>) {
                    py << "data['" << name << "'].append(" << v << ")\n";
                } else if constexpr (std::is_same_v<T, double>) {
                    py << "data['" << name << "'].append(" << v << ")\n";
                } else if constexpr (std::is_same_v<T, std::string>) {
                    py << "data['" << name << "'].append(" << std::quoted(v) << ")\n";
                }
            }, val);
        }
    }

    py << "table = pa.table(data)\n"
       << "# Cast to match Iceberg schema types\n"
       << "from pyiceberg.types import IntegerType as _Int, LongType as _Long, FloatType as _Float, DoubleType as _Double\n"
       << "from pyiceberg.types import DateType as _Date, TimeType as _Time, TimestampType as _Ts, TimestamptzType as _Tstz\n"
       << "_schema = tbl.schema()\n"
       << "_fields = []\n"
       << "for _f in _schema.fields:\n"
       << "    _name = _f.name\n"
       << "    _col = table[_name]\n"
       << "    if isinstance(_f.field_type, _Int):\n"
       << "        _col = _col.cast(pa.int32())\n"
       << "    elif isinstance(_f.field_type, _Long):\n"
       << "        _col = _col.cast(pa.int64())\n"
       << "    elif isinstance(_f.field_type, _Float):\n"
       << "        _col = _col.cast(pa.float32())\n"
       << "    elif isinstance(_f.field_type, _Double):\n"
       << "        # PyArrow may infer int for whole-number doubles\n"
       << "        _col = _col.cast(pa.float64())\n"
       << "    elif isinstance(_f.field_type, _Ts):\n"
       << "        # C++ passes timestamp as string like '2024-01-15 00:00:00'\n"
       << "        try:\n"
       << "            _col = pa.compute.strptime(_col, format='%Y-%m-%d %H:%M:%S', unit='us')\n"
       << "        except Exception:\n"
       << "            _col = pa.compute.strptime(_col, format='%Y-%m-%d', unit='us')\n"
       << "    elif isinstance(_f.field_type, _Tstz):\n"
       << "        try:\n"
       << "            _col = pa.compute.strptime(_col, format='%Y-%m-%d %H:%M:%S', unit='us', error_is_null=True)\n"
       << "        except Exception:\n"
       << "            try: _col = pa.compute.strptime(_col, format='%Y-%m-%d', unit='us')\n"
       << "            except Exception: pass\n"
       << "    elif isinstance(_f.field_type, _Date):\n"
       << "        _col = pa.compute.strptime(_col, format='%Y-%m-%d', unit='s').cast(pa.date32())\n"
       << "    elif isinstance(_f.field_type, _Time):\n"
       << "        _col = pa.compute.strptime(_col, format='%H:%M:%S', unit='us')\n"
       << "    _fields.append(pa.field(_name, _col.type, nullable=not _f.required))\n"
       << "table = pa.table({_f.name: table[_f.name] for _f in _schema.fields}, schema=pa.schema(_fields))\n"
       << "tbl.append(table)\n"
       << "print('OK')\n";

    std::string tmp_path = "/tmp/_iceberg_lite_append.py";
    std::ofstream(tmp_path) << py.str();

    std::string cmd = "python3 " + tmp_path + " 2>&1";
    FILE* pipe = popen(cmd.c_str(), "r");
    if (pipe) {
        char buf[1024];
        std::string output;
        while (fgets(buf, sizeof(buf), pipe)) output += buf;
        pclose(pipe);
    }

    // 跳过 LoadMetadata — pyiceberg 写入后 metadata 文件已更新，
    // 但 C++ 侧不需要立即同步（下次 Open 会重新加载）。
    // LoadMetadata();
}

// ════════════════════════════════════════════════════════════════════
// Delete — 删除满足 filter 的行（Python 桥接）
//
// 复用 Append 的 catalog / register_table 脚手架，核心调用
// pyiceberg 的 tbl.delete(filter)。filter 是 SQL 字符串（如
// "id == 1"、"score < 60 AND name == 'bob'"），通过 JSON 字符串
// 传递给 Python 脚本以避免引号/转义注入。
// ════════════════════════════════════════════════════════════════════

void IcebergTable::Delete(const std::string& filter) {
    if (filter.empty()) {
        // 空 filter 视为无操作，避免 delete(AlwaysTrue) 误删全表
        return;
    }

    // 将 filter 序列化为 JSON 字符串，脚本侧 json.loads 还原后再传给 delete()
    json filter_json = json::string_t(filter);
    std::string filter_json_str = filter_json.dump();

    // 构建 Python 脚本（catalog 配置经环境变量注入，与 Append 一致）
    SetS3Env(client_->config());

    std::ostringstream py;
    py << "import json\n"
       << kPyEnvHeader
       << "tbl = _load_or_register(" << PyicebergTableIdent(table_path_) << ")\n"
       << "_filter = json.loads(" << std::quoted(filter_json_str) << ")\n"
       << "tbl.delete(_filter)\n"
       << "print('OK')\n";

    std::string tmp_path = "/tmp/_iceberg_lite_delete.py";
    std::ofstream(tmp_path) << py.str();

    std::string cmd = "python3 " + tmp_path + " 2>&1";
    FILE* pipe = popen(cmd.c_str(), "r");
    std::string output;
    if (pipe) {
        char buf[1024];
        while (fgets(buf, sizeof(buf), pipe)) output += buf;
        int rc = pclose(pipe);
        if (rc != 0 || output.find("Traceback") != std::string::npos
                   || output.find("Error") != std::string::npos) {
            throw std::runtime_error("iceberg_lite Delete failed: " + output);
        }
    } else {
        throw std::runtime_error("iceberg_lite Delete: popen failed");
    }

    // pyiceberg 删除后 metadata 已更新，C++ 侧不主动同步（下次 Open 重新加载）
}

// ════════════════════════════════════════════
// SaveMetadata — 写入 metadata.json
// ════════════════════════════════════════════

void IcebergTable::SaveMetadata() {
    metadata_.last_updated_ms = NowMs();
    // Don't create an empty snapshot — let pyiceberg's first append handle it.

    std::string json_str = metadata_.ToJson();

    // 元数据文件名: <version>-<uuid>.metadata.json (Iceberg 规范)
    std::string meta_file = "00000-" + GenerateUUID() + ".metadata.json";
    std::string meta_key = table_path_ + "/metadata/" + meta_file;

    client_->Put(meta_key, json_str);

    // 写入 version-hint.text 让 pyiceberg 能找到最新版本
    std::string hint_key = table_path_ + "/metadata/version-hint.text";
    client_->Put(hint_key, "1");
}

void IcebergTable::LoadMetadata() {
    // 重新加载最新的 metadata.json（pyiceberg 写入 UUID 文件名）
    std::string meta_key = table_path_ + "/metadata/";
    auto list_res = client_->List(meta_key);
    std::string meta_file;
    if (list_res.ok) {
        auto& data = list_res.data;
        size_t pos = data.rfind(".metadata.json");
        if (pos != std::string::npos) {
            size_t start = data.rfind("<Key>", pos);
            if (start != std::string::npos) {
                start += 5;
                size_t end = data.find("</Key>", start);
                if (end != std::string::npos) {
                    auto full = data.substr(start, end - start);
                    auto prefix = table_path_ + "/metadata/";
                    if (full.find(prefix) == 0)
                        meta_file = full.substr(prefix.size());
                    else
                        meta_file = full;
                }
            }
        }
    }
    if (meta_file.empty()) {
        // fallback to v1.metadata.json (from Create)
        meta_file = "v1.metadata.json";
    }
    std::string meta_json = ReadFileToString(*client_, meta_key + meta_file);
    metadata_ = TableMetadata::FromJson(meta_json);
}

}  // namespace iceberg_lite
