# nodes 模块指南

## 模块职责

`nodes` 存放由 Java Worker 受监管调用的数据面节点，不是独立业务调度服务。

- `python/`：源 tar 安全解包、请求目录合并、repair、最终封包、token/SHA 和 FTP 验证。
- `shell/`：仅必要的受控本地辅助脚本；禁止 SSH 跳板机中继。

所有节点由 Pipeline 和 Java Worker 调用，不能自行发现任务、决定顺序、修改 PG 或改变来源请求 ID。核心链路是源 OSS 直下载、本地目录合并、一次修复封包、交付 OSS 上传和本地 FTP 下载验证。

## 共同边界

1. 输入输出通过明确参数、文件和结构化结果传递，不读取业务环境变量回退配置。
2. 新代码写业务注释，说明协议、输入输出和失败边界。
3. 稳定约束包括路径穿越防护、size/SHA、staging、原子 rename、幂等和禁止清理历史目录。
4. 外部节点至少执行一次，同 URI/路径同 SHA 幂等成功，不同 SHA 失败，不得覆盖。
5. artifacts 只输出七字段；Secret 不进入结果或 Manifest。
6. 修改参数或结果 Schema 时同步 Java NodeHandler、Pipeline Schema、部署、测试和文档。

## 合并节点

archive_merge.py 按 delivery_batch.source_seq 解包并汇聚请求目录，输出 workspacePath；不再生成中间 tar/gzip。archive_repair.py 直接消费该目录并只封存最终交付包一次。merge/repair 临时目录和 .tmp 必须在重试前及异常后清理，日志不得包含 Secret。

Java 中断或超时必须回收数据面进程子树并有界等待退出；repair 使用任务私有 `.repair.lock` 串行化旧尝试与重试，持锁后才能清理 staging/.tmp 或写最终包。锁文件不作为缓存删除，业务内容、目录和 ID 的保留约束不变。

## 授权日期保留例外

FTP 节点仅上传、下载核验和恢复本包暂存。历史目录的候选来自厂商波次策略，运维需另行授权并与 Worker 共享同机 FTP 账户锁。

merge 通过 gzip/TAR 流完整读取拼接 gzip 成员和拼接 TAR 段，只跨越合法结束零块，坏头、截断和非请求顶层文件必须失败；每个源包只解包一次。最终协议校验按 TAR 流建立直属文件与 metadata 索引，禁止 getmembers 后逐请求 gzip 回卷。保留独立的原始目录名和 requestId/request_id 字段及值；requestTime 保留源日期和时分秒，格式为 `yyyy-MM-dd HH:mm:ss`。缺失或冲突 ID、重复目录、非法时间、空包、重复文件、路径穿越和链接均拒绝交付。

生产独立 FTP `--verify-only` 流式读取真实远端字节并核对 size/SHA，不产生第二份本地包；正常交付节点仍执行 STOR/RETR 和本地原子封存。

repair 私有 staging 中仅 metadata.json 独立复制供修改；同任务、本机已完成 merge 的正文按只读硬链接复用，响应改名仅操作 staging 目录项，不改变原目录/内容。递归拒绝所有链接和非普通成员，跨文件系统或不支持硬链接时退回字节复制，其他错误直接失败。任何未来正文写入都必须先独立复制，禁止修改共享 inode；最终 TAR 不包含链接，仍只最终封包一次、gzip=5、100 MiB 上限。

FTP 上传和波次规划均按任务业务日期目录核对包数，成品与同包暂存占一个名额。02:00 至 07:00 保留已有远端文件，允许新增和回验。Alibaba 规划在北京时间 02:00 前和 07:00 起列出旧日期维护候选。

FTP 的 6,000 包业务上限按实体和交付日期目录累计。ftp_capacity 用同机包锁和短容量锁保护文件与预留，按日期子树的包名去重。满额返回 CAPACITY_WAIT，只读回验不申请上传容量。

北京时间 02:00 至 07:00 保留已存在的 FTP 文件，包括同包暂存。新文件允许校验后发布至空闲名称，需要替换或删除暂存时返回 DOWNLOAD_WINDOW_WAIT。日期清理每条 DELE/RMD 执行前复查下载保护窗口。

Alibaba FTP 的日期维护在生产提交前由 scripts 入口执行，节点只操作本包并持账户共享锁。两端复用同一账户锁路径，保护窗口为北京时间 02:00–07:00。
