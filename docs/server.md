# 服务器端构建与启动指南

服务A 是一个 websocket 中转服务：监听本机端口（默认 8080）的固定 URI，把客户端连接映射到火山引擎实时语音识别（websocket），完成 `X-Api-Key` 替换、请求透传、非 PCM 音频转码等工作。

## 1. 环境要求

| 项 | 要求 |
|---|---|
| Go | 1.19 及以上（`go.mod` 声明 `go 1.19`） |
| ffmpeg | 可选，但客户端上传非 PCM 音频（WebM/WAV/MP3/OGG 等）时必须可用；纯 PCM 透传不依赖 ffmpeg |
| 网络 | 服务器可访问上游地址，默认 `wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime` |
| 端口 | 默认 `:8080`（可通过配置修改） |

## 2. 配置

配置文件默认读取当前目录的 `config.yaml`，可参考 `config.example.yaml`：

```yaml
# 服务A监听地址，默认 ":8080"
websocket:
  listen: ":8080"
  # 服务A对外提供的 websocket URI，映射到 doubao.realtime.ws_url
  path: "/doubao/api/v3/speech-to-text/realtime"
  # ffmpeg 路径：客户端上传非 PCM 音频（webm/mp3/ogg/wav 等）时用于转码为 PCM
  ffmpeg: "ffmpeg"
  # 火山引擎实时语音识别上游配置
  doubao:
    realtime:
      ws_url: "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime"
      # 上游鉴权 key：转发时自动替换客户端传入的 X-Api-Key
      api_key: "your-volcengine-api-key"
```

配置项说明：

| 配置项 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `websocket.listen` | 否 | `":8080"` | 服务监听地址（`host:port` 或 `:port`） |
| `websocket.path` | 否 | `/doubao/api/v3/speech-to-text/realtime` | 服务对外提供的 websocket URI；其他路径返回 `404` |
| `websocket.ffmpeg` | 否 | `"ffmpeg"` | ffmpeg 可执行文件路径（在 `PATH` 中可直接写 `ffmpeg`，否则写绝对路径） |
| `websocket.doubao.realtime.ws_url` | 是 | — | 上游 websocket 地址（`websocket.path` 映射的目标） |
| `websocket.doubao.realtime.api_key` | 是 | — | 火山引擎 API Key；转发上游时用于替换客户端的 `X-Api-Key` |

> `config.yaml` 在 `.gitignore` 中，请勿把真实 `api_key` 提交到仓库。

## 3. 构建

在项目根目录执行：

```bash
# 下载依赖（可选，go build 会自动处理）
go mod download

# 构建服务器端可执行文件
go build -o bin/audio2text-server ./cmd/server
```

交叉编译到 Linux amd64 示例：

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/audio2text-server ./cmd/server
```

运行测试确认构建环境正常：

```bash
go vet ./...
go test -race ./...
```

## 4. 启动

```bash
./bin/audio2text-server -config config.yaml
```

- `-config`：配置文件路径，默认 `config.yaml`
- 启动成功后日志示例：

```
2026/12/31 14:09:32 server listening on :8080, uri=/doubao/api/v3/speech-to-text/realtime -> upstream=wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime
```

- 退出方式：`Ctrl+C`（SIGINT）或 `SIGTERM`。服务会先停止接收新连接，然后向所有活跃 websocket 发送关闭帧（code 1001）并等待处理结束（最多 5 秒）后退出，日志输出 `shutting down...` / `bye`。

### 后台启动示例

```bash
nohup ./bin/audio2text-server -config config.yaml > audio2text-server.log 2>&1 &
```

### systemd 示例

创建 `/etc/systemd/system/audio2text-server.service`（按实际路径调整）：

```ini
[Unit]
Description=audio2text realtime websocket proxy
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/audio2text_realtime
ExecStart=/opt/audio2text_realtime/bin/audio2text-server -config /opt/audio2text_realtime/config.yaml
Restart=on-failure
RestartSec=3
KillSignal=SIGTERM

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now audio2text-server
sudo journalctl -u audio2text-server -f
```

## 5. 对外接口与行为

### 5.1 地址映射

```
ws://<host>:8080/doubao/api/v3/speech-to-text/realtime
        └── 映射 ──▶ wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime
```

- 仅处理 `websocket.path` 配置的 URI；其他路径返回 `404`
- 非 websocket 请求返回 `426 Upgrade Required`
- 上游地址取自 `websocket.doubao.realtime.ws_url`；客户端 URL 上的查询参数会追加到上游 URL 查询参数后

### 5.2 鉴权

- 客户端必须携带请求头 `X-Api-Key: <自定义身份字符串>`，用于在日志中识别调用方；缺失返回 `401 Unauthorized`
- 连接上游时，服务A 自动把 `X-Api-Key` 替换为配置中的 `websocket.doubao.realtime.api_key`
- 其他请求头（如 `X-Api-Resource-Id`）、查询参数、子协议 `Sec-WebSocket-Protocol`、以及双向文本/二进制消息全部透传
- 上游握手失败（如 401）时，把上游状态码、响应体和响应头（如 `X-Tt-Logid`）返回给客户端；上游无法连接返回 `502`

### 5.3 音频转码（代理内置）

- 客户端发送的 `session.create` 中 `audio.input.format.type` 为 `pcm`：完全透传，不启动 ffmpeg
- 为其他格式（`webm`/`wav`/`mp3`/`ogg`/`m4a` 等）时：
  - 服务A 将 `session.create` 改写为 `pcm` 发给上游（采样率取 `session.create` 中的 `rate`，默认 16000）
  - 客户端 `input_audio_buffer.append` 中的音频交给 ffmpeg 解码为 PCM16 单声道，再按 40ms 一帧、实时节奏包装为新的 `input_audio_buffer.append` 发给上游
  - 每次 `input_audio_buffer.commit` 会结束当前分段（先排空已解码 PCM 再转发 commit），之后的新音频会启动新的 ffmpeg 进程，支持同一会话内连续上传多个音频文件
  - 收到 `session.close` 时同样先排空剩余 PCM 再转发
  - ffmpeg 不可用、启动失败或解码失败时，向客户端返回协议格式的 `error` 事件（`error.code = "transcode_error"`）并关闭连接；同时记录服务端日志

### 5.4 并发

- 每个客户端连接拥有独立的上游 websocket 连接、会话状态和（转码时的）ffmpeg 进程，多个客户端可同时连接互不冲突
- 大量并发转码时注意机器 CPU/内存消耗
- 上游并发额度受火山引擎账号/资源配额限制，超出时对应客户端会话失败，不影响其他客户端

## 6. 常见问题

| 现象 | 排查 |
|---|---|
| 返回 `404` | 客户端连接路径与 `websocket.path` 不一致（注意大小写和末尾斜杠） |
| 返回 `401` | 客户端未携带 `X-Api-Key` 请求头 |
| 客户端收到 `error` 且 `code=transcode_error`（ffmpeg not available） | 检查 `websocket.ffmpeg` 路径或系统是否安装 ffmpeg；纯 PCM 客户端不受影响 |
| 上游返回 `401` | 检查 `websocket.doubao.realtime.api_key` 是否有效、服务是否已开通 |
| 启动报 `bind: address already in use` | 8080 端口被占用，修改 `websocket.listen` 或停止占用进程 |
| 客户端一直等待 `session.closed` 超时 | 查看服务端日志与上游返回（如 `X-Tt-Logid`）；确认客户端按协议在音频全部发送后才发送 `session.close` |
| 长时间音频转码延迟高 | 转码按实时节奏发送给上游，等待时间约等于音频时长；可查看服务端 `transcode start/finish` 日志 |
