# 黄金流水线：alibaba 真实交付

## Review 元数据

- caseId：`archive-delivery-jun`
- pipelineCode：`archive-delivery`
- 负责人：归档交付平台维护者
- 变更方式：本地逻辑门禁通过后，经生产环境审批执行真实用例
- 安全边界：凭据只从服务器受控 `.env` 注入，不进入本文件、Git 或证据

## 不可变 Pipeline 定义

```json pipeline-definition
{
  "pipelineCode": "archive-delivery",
  "version": 1,
  "nodeDefinitions": {
    "oss.download": {
      "enabled": true,
      "configSchema": {"type": "object", "required": ["endpoint", "accessKeyId", "accessKeySecret"]},
      "inputContract": {"type": "object"},
      "outputContract": {"type": "object"}
    },
    "package.merge": {
      "enabled": true,
      "configSchema": {"type": "object", "required": ["scriptPath"]},
      "inputContract": {"type": "object"},
      "outputContract": {"type": "object"}
    },
    "python.repair": {
      "enabled": true,
      "configSchema": {"type": "object", "required": ["scriptPath"]},
      "inputContract": {"type": "object"},
      "outputContract": {"type": "object"}
    },
    "manifest.qualify": {
      "enabled": true,
      "configSchema": {"type": "object"},
      "inputContract": {"type": "object"},
      "outputContract": {"type": "object"}
    },
    "oss.upload": {
      "enabled": true,
      "configSchema": {"type": "object", "required": ["endpoint", "bucket", "accessKeyId", "accessKeySecret"], "properties": {"useFtpFileName": {"type": "boolean", "description": "使用任务已分配的 FTP 实体日序号作为 OSS 对象名，前缀按日期、厂商和实体隔离"}}},
      "inputContract": {"type": "object"},
      "outputContract": {"type": "object"}
    },
    "ftp.download-verify": {
      "enabled": true,
      "configSchema": {"type": "object", "required": ["scriptPath", "deliveryEntityFrom", "ftpCredential"]},
      "inputContract": {"type": "object"},
      "outputContract": {"type": "object"}
    }
  },
  "config": {
    "businessTimezone": "Asia/Shanghai",
    "deliveryCutoffTime": "02:00:00",
    "rolloverStartNode": "targetUpload",
    "assignment": {
      "strategySource": "SUBMIT_TARGETS"
    },
    "concurrency": {"maxRunningTasks": 8},
    "retry": {"maxAttempts": 5}
  },
  "nodes": [
    {
      "id": "sourceDownload",
      "type": "oss.download",
      "stageCode": "ACQUIRE",
      "displayName": "下载源 OSS 并保留",
      "next": "mergePackages",
      "config": {
        "endpoint": "https://oss-ap-southeast-1-internal.aliyuncs.com",
        "accessKeyId": "replace-access-key",
        "accessKeySecret": "replace-secret"
      }
    },
    {
      "id": "mergePackages",
      "type": "package.merge",
      "stageCode": "MERGE",
      "displayName": "按批次规划合并来源包",
      "next": "repair",
      "config": {"scriptPath": "archive_merge.py"}
    },
    {
      "id": "repair",
      "type": "python.repair",
      "stageCode": "TRANSFORM",
      "displayName": "生产协议修复并重打包",
      "next": "qualify",
      "config": {"scriptPath": "archive_repair.py", "gzipCompressLevel": 5}
    },
    {
      "id": "qualify",
      "type": "manifest.qualify",
      "stageCode": "QUALIFY",
      "displayName": "校验修复产物",
      "next": "targetUpload",
      "config": {}
    },
    {
      "id": "targetUpload",
      "type": "oss.upload",
      "stageCode": "TRANSFER",
      "displayName": "OSS SDK 上传并 GET 回验",
      "next": "ftpDownloadVerify",
      "config": {
        "endpoint": "https://oss-ap-southeast-1-internal.aliyuncs.com",
        "bucket": "sg-storage-20261013-6vmlk-01",
        "prefix": "{accountName}/{deliveryDate}-{deliveryBatch}-{accountName}/{providerCode}/{entityCode}",
        "useFtpFileName": true,
        "accessKeyId": "replace-access-key",
        "accessKeySecret": "replace-secret"
      }
    },
    {
      "id": "ftpDownloadVerify",
      "type": "ftp.download-verify",
      "stageCode": "VERIFY",
      "displayName": "交付 FTP 上传下载核验",
      "next": null,
      "config": {
        "scriptPath": "ftp_download_verify.py",
        "deliveryEntityFrom": "TASK",
        "remotePathTemplate": "{deliveryDate}",
        "ftpCredential": {
          "june": "replace-ftp-password",
          "june-1": "replace-ftp-password",
          "june-2": "replace-ftp-password"
        }
      }
    }
  ]
}
```

## 黄金线上用例

```json golden-case
{
  "caseId": "archive-delivery-jun",
  "pipelineCode": "archive-delivery",
  "ossUri": "oss://sg-storage-20261013-6vmlk-01/internal/gpt-sse-wire-fix-20261112-v1/products/",
  "description": "消费 archive-batch 预规划的真实来源包，独立核对两组 OSS 与 FTP 成品同名及实际文件事实。",
  "targets": [
    {
      "targetCount": 50,
      "vendorCode": "alibaba",
      "entityCode": "june-2",
      "accountName": "root",
      "workerGroup": "group1",
      "host": "ftp-june",
      "hostRoot": "/srv/maas-sftp/maasData/archive/june-2",
      "port": 21,
      "rootPath": "/"
    },
    {
      "targetCount": 50,
      "vendorCode": "alibaba",
      "entityCode": "june",
      "accountName": "root",
      "workerGroup": "group2",
      "host": "replace-ftp-host",
      "hostRoot": "/srv/maas-sftp/maasData/archive/june",
      "port": 21,
      "rootPath": "/"
    }
  ],
  "expected": {
    "deliveryStatus": "DELIVERED",
    "taskStatus": "SUCCEEDED",
    "taskCount": 100,
    "nodeTypes": [
      "oss.download",
      "package.merge",
      "python.repair",
      "manifest.qualify",
      "oss.upload",
      "ftp.download-verify"
    ],
    "externalChecks": ["SOURCE_GET", "TARGET_GET", "FTP_GET", "SIZE_SHA", "NO_PARTIAL", "OSS_FTP_SAME_NAME"]
  }
}
```

## 人工 Review 检查

- DAG、节点配置、包大小、来源和交付路径是否改变，是否必须同步迁移和运维文档。
- 本地是否使用相同定义完成逻辑验证，未访问真实 OSS/FTP。
- 生产是否独立验证 SOURCE_GET、TARGET_GET、FTP_GET、SIZE_SHA 和 NO_PARTIAL。
- 是否保留实际 deliveryId/taskId、PipelineVersion、外部 URI、size/SHA 和证据目录。

北京时间 02:00–10:00，交付节点可发布全新文件并只读回验，已有同包暂存按窗口结束时间重试。旧日期维护由目标机在 10:00 起下一次提交前执行，核对业务日、同机账户锁、在途任务和文件身份。非日期目录及 OSS 历史保留。

本次 FTP 约束：每台 FTP 当日各自从 1 跨提交累计（不是两台共享序列），单台所有目录实际文件及在途最多 6000；包来源不重复。保留原始顺序和包边界，仅经已排空校验后的运维入口调整未领取包归属。编号修正逐包真实 GET/SHA，历史 Pipeline 和节点结果不改。
