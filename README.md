## zaimanhua

顺序从 `id=4` 开始递增抓取：

`https://m.zaimanhua.com/api/app/v1/comic/detail/{id}?_v=15`

并将响应 JSON 中 `data.data` 的漫画数据落地到本地 SQLite，供后续检索使用。

保存前会清洗并丢弃以下字段，并额外写入 `aliases`（从网页 keywords 解析出的别名列表）：
`chapters`、`dh_url_links`、`url_links`、`last_updatetime`、`last_update_chapter_name`、`last_update_chapter_id`、
`hot_num`、`hit_num`、`uid`、`subscribe_num`、`corner_mark`、`status`、`comicNotice`、`authorNotice`。

如需清洗历史数据（可选）：使用 `--clean-existing` 触发（同一清洗版本只会执行一次）。
默认启动会进行：
- 数据库维护：清理 `errors` 表中早于 30 天的记录，并执行 SQLite 优化/压缩（可用 `--no-db-maintenance` 关闭）。
- 自动更新历史数据：每次运行会先更新本地 `comics` 表中的一批记录（默认 1000 条，包含 `aliases`；可用 `--no-auto-update-history` 关闭）。
  - 批量大小：`--history-batch-size`（默认 1000；设为 `0` 表示从起点更新到最后一个 id）。
  - 起点：默认从 `meta.history_next_id` 继续；也可用 `--start-id` 覆盖本次起点。
  - 若连续错误达到 `--max-errors`：结束自动历史更新并休息 1 分钟，然后继续进入正常抓取。

手动更新模式（执行后退出，可搭配 `--start-id` 指定起始 id）：
- `--update-details`：仅更新详情（保留原有 `aliases`）
- `--update-all`：更新详情 + 更新 `aliases`
- `--update-aliases`：仅更新 `aliases`（不更新详情）

自动历史更新、`--update-details` 和 `--update-all` 遇到详情返回的 `data.id` 为零、负数、缺失或无法解析为整数（包括布尔值）时，会按原请求 ID 删除本地漫画，并在 `errors` 中保留响应与删除原因；正整数及其数字字符串有效，请求失败或仅标题为空仍保留旧记录。

### 随机休息

每次请求循环结束后会随机休息 `100ms~1s`（并可叠加 `--delay` 额外延迟）。

### 并发抓取

- `--aliases-workers`：aliases 并发抓取线程数（默认 2）
- `--detail-workers`：详情接口并发抓取线程数（默认 2，独立设置）

例如：

```powershell
uv run python main.py --aliases-workers 4 --detail-workers 4
```

### 使用

```powershell
uv sync
uv run python main.py
```

可选参数：

```powershell
uv run python main.py --help
```

默认数据库位置：`data/zaimanhua.sqlite3`  
断点续跑：`meta` 表中的 `next_id`（最后一次成功抓取的下一个 id）  
停止条件：
- 连续错误达到 `--max-errors`（默认 5，重试使用指数退让）
- 连续 `--max-zero-streak` 次命中 `data.id=0`（默认 20）  
- 若 `data.id!=0` 但 `title` 为空：跳过保存并记录到 `errors`（不计入连续错误）  
错误记录：`errors` 表（包含错误原因与返回文本）

### 并发运行提示

SQLite 允许多进程并发读，但同一时刻只能有一个写入者；当你同时运行多个实例时会产生写入竞争。
程序已设置 `busy_timeout=60s`，遇到锁会等待而不是立刻报 `database is locked`。
