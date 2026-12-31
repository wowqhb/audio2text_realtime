// Package proxy 实现服务A：一个 websocket 中转服务，
// 把客户端连接转发到火山引擎实时语音识别（websocket）。
//
// 规则：
//   - 客户端通过 X-Api-Key 传入用于识别身份的字符串（必填，缺失返回 401）。
//   - 连接上游时，X-Api-Key 自动替换为配置文件中的 doubao.realtime.api_key。
//   - 其余请求头、查询参数、子协议以及双向消息全部透传。
//   - 客户端 session.create 中的音频格式不是 pcm 时（如 webm/mp3/ogg/wav），
//     代理用 ffmpeg 将 input_audio_buffer.append 中的音频解码为 PCM16 单声道，
//     改写 session.create 为 pcm 格式并按实时节奏转发给上游。
package proxy

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// recoverPanic 用作 defer，捕获 panic 并记录堆栈，执行可选清理逻辑，
// 避免单个连接/连接的转发协程 panic 导致整个 websocket 服务进程崩溃。
func recoverPanic(where string, cleanup func(r any)) {
	r := recover()
	if r == nil {
		return
	}
	log.Printf("proxy: PANIC recovered in %s: %v\n%s", where, r, debug.Stack())
	if cleanup != nil {
		cleanup(r)
	}
}

const (
	// HeaderAPIKey 客户端身份标识请求头；转发到上游时会被替换为配置中的 api_key。
	HeaderAPIKey = "X-Api-Key"

	// DefaultPath 服务A默认对外提供的 websocket URI，映射到配置中的上游 ws_url。
	DefaultPath = "/doubao/api/v3/speech-to-text/realtime"

	dialTimeout = 10 * time.Second
	writeWait   = 10 * time.Second
)

// hop-by-hop 请求头以及 websocket 握手专用头，不透传给上游。
var skipHeaders = map[string]struct{}{
	"Connection":               {},
	"Keep-Alive":               {},
	"Proxy-Authenticate":       {},
	"Proxy-Authorization":      {},
	"Proxy-Connection":         {},
	"Te":                       {},
	"Trailer":                  {},
	"Transfer-Encoding":        {},
	"Upgrade":                  {},
	"Host":                     {},
	"Content-Length":           {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Extensions": {},
	"Sec-Websocket-Protocol":   {},
	"Sec-Websocket-Accept":     {},
}

func skipHeader(name string) bool {
	_, ok := skipHeaders[http.CanonicalHeaderKey(name)]
	return ok
}

// Handler 实现 http.Handler，负责把 websocket 请求中转至上游。
type Handler struct {
	upstreamURL *url.URL
	apiKey      string
	ffmpegBin   string
	localPath   string
	funcAuth    func(token string) bool

	mu    sync.Mutex
	conns map[*websocket.Conn]struct{}
	wg    sync.WaitGroup
}

// New 创建代理处理器。wsURL 为火山引擎实时语音识别地址，apiKey 为上游鉴权 key，
// ffmpegBin 为 ffmpeg 可执行文件路径（为空时使用 PATH 中的 "ffmpeg"），
// localPath 为服务A对外提供 websocket 的 URI（为空时使用 DefaultPath），该 URI 映射到 wsURL。
func New(wsURL, apiKey, ffmpegBin, localPath string, funcAuth func(token string) bool) (*Handler, error) {
	u, err := url.Parse(strings.TrimSpace(wsURL))
	if err != nil {
		return nil, fmt.Errorf("parse upstream ws_url: %w", err)
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return nil, fmt.Errorf("upstream ws_url scheme must be ws or wss, got %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("upstream ws_url host is empty")
	}
	if strings.TrimSpace(apiKey) == "" {
		return nil, fmt.Errorf("upstream api_key is empty")
	}
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	localPath = strings.TrimSpace(localPath)
	if localPath == "" {
		localPath = DefaultPath
	}
	if !strings.HasPrefix(localPath, "/") {
		return nil, fmt.Errorf("local websocket path must start with '/', got %q", localPath)
	}
	return &Handler{
		upstreamURL: u,
		apiKey:      apiKey,
		ffmpegBin:   ffmpegBin,
		localPath:   localPath,
		funcAuth:    funcAuth,
		conns:       make(map[*websocket.Conn]struct{}),
	}, nil
}

// ServeHTTP 处理客户端 websocket 连接。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 在 hijack 之前计入活跃处理数，避免优雅退出时 Wait 与 Add 竞争
	h.wg.Add(1)
	defer h.wg.Done()

	// 兜底捕获处理器内的 panic：未升级前返回 500，已升级的连接由下方 defer 关闭
	upgraded := false
	defer recoverPanic("proxy handler", func(any) {
		if !upgraded {
			http.Error(w, "internal server error", http.StatusInternalServerError)
		}
	})

	// 只处理配置的 URI，映射到配置中的上游 ws_url
	if r.URL.Path != h.localPath {
		log.Printf("proxy: reject %s: unknown path %q (want %q)", r.RemoteAddr, r.URL.Path, h.localPath)
		http.NotFound(w, r)
		return
	}

	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "websocket upgrade required", http.StatusUpgradeRequired)
		return
	}

	identity := strings.TrimSpace(r.Header.Get(HeaderAPIKey))
	if identity == "" {
		log.Printf("proxy: reject %s: missing %s", r.RemoteAddr, HeaderAPIKey)
		http.Error(w, fmt.Sprintf("missing %s header", HeaderAPIKey), http.StatusUnauthorized)
		return
	}

	if !h.funcAuth(identity) {
		log.Printf("proxy: reject %s: invalid %s", r.RemoteAddr, HeaderAPIKey)
		http.Error(w, fmt.Sprintf("invalid %s", HeaderAPIKey), http.StatusUnauthorized)
		return
	}

	// 组装上游 URL：保留配置中的路径和查询参数，并追加客户端带来的查询参数。
	target := *h.upstreamURL
	if r.URL.RawQuery != "" {
		if target.RawQuery != "" {
			target.RawQuery += "&" + r.URL.RawQuery
		} else {
			target.RawQuery = r.URL.RawQuery
		}
	}

	// 构造透传给上游的请求头，并把 X-Api-Key 替换成配置中的 api_key。
	upstreamHeader := make(http.Header, len(r.Header))
	for name, values := range r.Header {
		if skipHeader(name) || strings.EqualFold(name, HeaderAPIKey) {
			continue
		}
		for _, v := range values {
			upstreamHeader.Add(name, v)
		}
	}
	upstreamHeader.Set(HeaderAPIKey, h.apiKey)

	subprotocols := websocket.Subprotocols(r)

	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = dialTimeout
	dialer.Subprotocols = subprotocols

	upstream, resp, err := dialer.DialContext(r.Context(), target.String(), upstreamHeader)
	if err != nil {
		h.writeUpstreamError(w, resp, identity, err)
		return
	}
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}

	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}
	if proto := upstream.Subprotocol(); proto != "" {
		upgrader.Subprotocols = []string{proto}
	}

	responseHeader := make(http.Header)
	if resp != nil {
		for name, values := range resp.Header {
			if skipHeader(name) || strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
				continue
			}
			for _, v := range values {
				responseHeader.Add(name, v)
			}
		}
	}

	client, err := upgrader.Upgrade(w, r, responseHeader)
	if err != nil {
		upstream.Close()
		log.Printf("proxy: upgrade client failed identity=%q remote=%s: %v", identity, r.RemoteAddr, err)
		return
	}

	upgraded = true
	h.track(client, upstream)
	defer func() {
		_ = client.Close()
		_ = upstream.Close()
		h.untrack(client, upstream)
	}()

	log.Printf("proxy: connected identity=%q remote=%s upstream=%s%s", identity, r.RemoteAddr, target.Host, target.RequestURI())

	relay(h, identity, client, upstream)

	log.Printf("proxy: closed identity=%q remote=%s", identity, r.RemoteAddr)
}

func (h *Handler) writeUpstreamError(w http.ResponseWriter, resp *http.Response, identity string, err error) {
	if resp == nil {
		log.Printf("proxy: dial upstream failed identity=%q: %v", identity, err)
		http.Error(w, "failed to connect upstream", http.StatusBadGateway)
		return
	}

	var body []byte
	if resp.Body != nil {
		body, _ = io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
	}
	log.Printf("proxy: upstream handshake failed identity=%q status=%d err=%v body=%s",
		identity, resp.StatusCode, err, strings.TrimSpace(string(body)))

	for name, values := range resp.Header {
		if skipHeader(name) || strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
			continue
		}
		for _, v := range values {
			w.Header().Add(name, v)
		}
	}
	status := resp.StatusCode
	if status < 100 || status > 999 {
		status = http.StatusBadGateway
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (h *Handler) track(conns ...*websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range conns {
		h.conns[c] = struct{}{}
	}
}

func (h *Handler) untrack(conns ...*websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range conns {
		delete(h.conns, c)
	}
}

// CloseAll 关闭所有活跃连接（用于服务优雅退出）。
func (h *Handler) CloseAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.conns {
		_ = c.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutting down"),
			time.Now().Add(time.Second),
		)
		_ = c.Close()
	}
}

// Wait 等待所有活跃连接处理完成，ctx 到期时返回 false。
func (h *Handler) Wait(ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		defer recoverPanic("wait connections", nil)
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// wsConn 封装 websocket 连接，串行化写操作（gorilla 连接只允许一个并发写者）。
type wsConn struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

func (w *wsConn) writeMessage(msgType int, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}
	return w.conn.WriteMessage(msgType, data)
}

func (w *wsConn) writeClose(code int, reason string) {
	_ = w.conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(code, reason),
		time.Now().Add(time.Second),
	)
}

func (w *wsConn) close() {
	_ = w.conn.Close()
}

// relay 双向转发消息，任意一侧结束则关闭另一侧。
func relay(h *Handler, identity string, client, upstream *websocket.Conn) {
	cw := &wsConn{conn: client}
	uw := &wsConn{conn: upstream}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer recoverPanic("relay upstream->client", func(any) {
			_ = client.Close()
			_ = upstream.Close()
		})
		pipe("upstream->client", uw, cw)
	}()
	go func() {
		defer wg.Done()
		defer recoverPanic("relay client->upstream", func(any) {
			_ = client.Close()
			_ = upstream.Close()
		})
		pipeClientToUpstream(h, identity, cw, uw)
	}()
	wg.Wait()
}

// pipe 把 src 上的消息原样转发到 dst（保留帧类型：文本/二进制）。
func pipe(dir string, src, dst *wsConn) {
	defer src.close()

	for {
		msgType, data, err := src.conn.ReadMessage()
		if err != nil {
			code := websocket.CloseInternalServerErr
			reason := ""
			var ce *websocket.CloseError
			if errors.As(err, &ce) {
				code = ce.Code
				reason = ce.Text
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived) {
				log.Printf("proxy: %s read error: %v", dir, err)
			}
			dst.writeClose(code, reason)
			dst.close()
			return
		}

		if err := dst.writeMessage(msgType, data); err != nil {
			log.Printf("proxy: %s write error: %v", dir, err)
			dst.close()
			return
		}
	}
}

// pipeClientToUpstream 处理客户端 -> 上游方向的消息。
// 对非 PCM 音频格式，拦截 session.create / input_audio_buffer.append / commit / session.close，
// 用 ffmpeg 转码成 PCM 后发给上游；PCM 格式则完全透传。
func pipeClientToUpstream(h *Handler, identity string, client, upstream *wsConn) {
	defer client.close()

	var tr *transcoder
	var tcfg *transcodeConfig
	sessionClosed := false
	defer func() {
		if tr != nil {
			tr.Abort()
		}
	}()

	writeUpstream := func(msgType int, data []byte) bool {
		if err := upstream.writeMessage(msgType, data); err != nil {
			log.Printf("proxy: client->upstream write error: %v", err)
			upstream.close()
			return false
		}
		return true
	}

	failAndClose := func(errMsg string) {
		sendProxyError(client, "transcode_error", errMsg)
		client.writeClose(websocket.CloseInternalServerErr, "audio transcode failed")
		upstream.writeClose(websocket.CloseInternalServerErr, "audio transcode failed")
		upstream.close()
	}

	for {
		msgType, data, err := client.conn.ReadMessage()
		if err != nil {
			code := websocket.CloseInternalServerErr
			reason := ""
			var ce *websocket.CloseError
			if errors.As(err, &ce) {
				code = ce.Code
				reason = ce.Text
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived) {
				log.Printf("proxy: client->upstream read error: %v", err)
			}
			upstream.writeClose(code, reason)
			upstream.close()
			return
		}

		if msgType != websocket.TextMessage {
			if !writeUpstream(msgType, data) {
				return
			}
			continue
		}

		var env struct {
			Type  string `json:"type"`
			Audio string `json:"audio"`
		}
		_ = json.Unmarshal(data, &env)

		switch env.Type {
		case "session.create":
			if tr != nil {
				tr.Abort()
				tr = nil
			}
			sessionClosed = false
			newCfg, rewritten, err := h.parseTranscodeConfig(data)
			if err != nil {
				log.Printf("proxy: transcode setup failed identity=%q: %v", identity, err)
				failAndClose(err.Error())
				return
			}
			tcfg = newCfg
			if !writeUpstream(websocket.TextMessage, rewritten) {
				return
			}

		case "input_audio_buffer.append":
			if tcfg == nil {
				if !writeUpstream(websocket.TextMessage, data) {
					return
				}
				continue
			}
			if sessionClosed {
				sendProxyError(client, "transcode_error", "audio uploaded after session.close")
				continue
			}
			if tr == nil {
				newTr, err := h.newTranscoder(identity, tcfg, upstream)
				if err != nil {
					log.Printf("proxy: transcode start failed identity=%q: %v", identity, err)
					failAndClose(err.Error())
					return
				}
				tr = newTr
			}
			raw, err := base64.StdEncoding.DecodeString(env.Audio)
			if err != nil {
				log.Printf("proxy: transcode invalid base64 audio identity=%q: %v", identity, err)
				sendProxyError(client, "transcode_error", "invalid base64 audio: "+err.Error())
				continue
			}
			if err := tr.WriteInput(raw); err != nil {
				log.Printf("proxy: transcode write input failed identity=%q: %v", identity, err)
				sendProxyError(client, "transcode_error", "write audio to ffmpeg: "+err.Error())
			}

		case "input_audio_buffer.commit":
			// 手动分句提交前必须先把当前分段已解码的 PCM 全部发给上游；
			// 结束后保留 tcfg，协议上后续的新音频（下一段/下一个文件）会启动新的 ffmpeg 进程。
			if tr != nil {
				if err := tr.Finish(); err != nil {
					log.Printf("proxy: transcode finish failed identity=%q: %v", identity, err)
					failAndClose("transcode audio: " + err.Error())
					return
				}
				tr = nil
			}
			if !writeUpstream(websocket.TextMessage, data) {
				return
			}

		case "session.close":
			if tr != nil {
				if err := tr.Finish(); err != nil {
					log.Printf("proxy: transcode finish failed identity=%q: %v", identity, err)
					failAndClose("transcode audio: " + err.Error())
					return
				}
				tr = nil
			}
			sessionClosed = true
			if !writeUpstream(websocket.TextMessage, data) {
				return
			}

		default:
			if !writeUpstream(websocket.TextMessage, data) {
				return
			}
		}
	}
}

func sendProxyError(dst *wsConn, code, msg string) {
	ev := map[string]any{
		"type":     "error",
		"event_id": fmt.Sprintf("evt_proxy_error_%d", time.Now().UnixNano()),
		"error": map[string]string{
			"type":    "server_error",
			"code":    code,
			"message": msg,
		},
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	if err := dst.writeMessage(websocket.TextMessage, data); err != nil {
		log.Printf("proxy: send error event to client failed: %v", err)
	}
}
