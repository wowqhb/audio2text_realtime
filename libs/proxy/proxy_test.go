package proxy

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func testServer(t *testing.T, upstream http.HandlerFunc, apiKey string) (*httptest.Server, string) {
	t.Helper()
	upstreamSrv := httptest.NewServer(upstream)
	t.Cleanup(upstreamSrv.Close)

	wsURL := "ws" + strings.TrimPrefix(upstreamSrv.URL, "http")
	h, err := New(wsURL, apiKey, "ffmpeg", DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	t.Cleanup(proxySrv.Close)
	return proxySrv, "ws" + strings.TrimPrefix(proxySrv.URL, "http") + DefaultPath
}

func TestMissingAPIKey(t *testing.T) {
	var upstreamCalled bool
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalled = true
	}))
	defer upstreamSrv.Close()

	h, err := New("ws"+strings.TrimPrefix(upstreamSrv.URL, "http"), "real-key", "ffmpeg", DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	defer proxySrv.Close()

	wsURL := "ws" + strings.TrimPrefix(proxySrv.URL, "http") + DefaultPath
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected dial error")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got resp=%v err=%v", resp, err)
	}
	if upstreamCalled {
		t.Fatal("upstream should not be dialed")
	}
}

func TestProxyPassthroughAndReplaceKey(t *testing.T) {
	type seen struct {
		apiKey     string
		resourceID string
		custom     string
		query      string
	}
	seenCh := make(chan seen, 1)
	upstreamDone := make(chan struct{})

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	_, wsURL := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		defer close(upstreamDone)
		seenCh <- seen{
			apiKey:     r.Header.Get("X-Api-Key"),
			resourceID: r.Header.Get("X-Api-Resource-Id"),
			custom:     r.Header.Get("X-Custom"),
			query:      r.URL.RawQuery,
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			if mt == websocket.BinaryMessage {
				if err := c.WriteMessage(websocket.BinaryMessage, append([]byte("echo:"), data...)); err != nil {
					return
				}
			} else {
				if err := c.WriteMessage(websocket.TextMessage, []byte("ok:"+string(data))); err != nil {
					return
				}
			}
		}
	}, "real-key")

	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-alice")
	hdr.Set("X-Api-Resource-Id", "volc.bigasr.sauc.duration")
	hdr.Set("X-Custom", "hello")

	c, resp, err := websocket.DefaultDialer.Dial(wsURL+"?model=bigmodel&sample_rate=16000", hdr)
	if err != nil {
		t.Fatalf("dial proxy: %v (resp=%v)", err, resp)
	}
	defer c.Close()

	select {
	case s := <-seenCh:
		if s.apiKey != "real-key" {
			t.Errorf("X-Api-Key = %q, want real-key", s.apiKey)
		}
		if s.resourceID != "volc.bigasr.sauc.duration" {
			t.Errorf("X-Api-Resource-Id = %q", s.resourceID)
		}
		if s.custom != "hello" {
			t.Errorf("X-Custom = %q", s.custom)
		}
		if s.query != "model=bigmodel&sample_rate=16000" {
			t.Errorf("query = %q", s.query)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not receive request")
	}

	// 二进制音频透传
	if err := c.WriteMessage(websocket.BinaryMessage, []byte{1, 2, 3}); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	if mt, data, err := c.ReadMessage(); err != nil || mt != websocket.BinaryMessage || string(data) != "echo:\x01\x02\x03" {
		t.Fatalf("binary echo got mt=%d data=%q err=%v", mt, data, err)
	}

	// 文本消息透传
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"finish"}`)); err != nil {
		t.Fatalf("write text: %v", err)
	}
	if mt, data, err := c.ReadMessage(); err != nil || mt != websocket.TextMessage || string(data) != `ok:{"type":"finish"}` {
		t.Fatalf("text echo got mt=%d data=%q err=%v", mt, data, err)
	}

	// 正常关闭应传播到上游
	_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "done"), time.Now().Add(time.Second))
	select {
	case <-upstreamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not close after client close")
	}
}

func TestProxyUpstreamClosePropagates(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	_, wsURL := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte("bye"))
		_ = c.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "upstream done"),
			time.Now().Add(time.Second))
		_ = c.Close()
	}, "real-key")

	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-bob")
	c, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer c.Close()

	mt, data, err := c.ReadMessage()
	if err != nil || mt != websocket.TextMessage || string(data) != "bye" {
		t.Fatalf("got mt=%d data=%q err=%v", mt, data, err)
	}
	_, _, err = c.ReadMessage()
	var ce *websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.CloseNormalClosure {
		t.Fatalf("expected normal close from upstream, got %v", err)
	}
}

func TestProxyUpstreamHandshakeError(t *testing.T) {
	var gotAPIKey string
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAPIKey = r.Header.Get("X-Api-Key")
		w.Header().Set("X-Tt-Logid", "log-123")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"invalid api key"}`)
	}))
	defer upstreamSrv.Close()

	h, err := New("ws"+strings.TrimPrefix(upstreamSrv.URL, "http"), "real-key", "ffmpeg", DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	defer proxySrv.Close()

	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-carol")
	_, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(proxySrv.URL, "http")+DefaultPath, hdr)
	if err == nil {
		t.Fatal("expected dial error")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected upstream 401, got resp=%v err=%v", resp, err)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "invalid api key") {
		t.Fatalf("body not passed through: %q", body)
	}
	if resp.Header.Get("X-Tt-Logid") != "log-123" {
		t.Fatalf("upstream response header not passed through: %v", resp.Header)
	}
	if gotAPIKey != "real-key" {
		t.Fatalf("upstream got X-Api-Key %q, want real-key", gotAPIKey)
	}
}

func TestProxySubprotocolPassthrough(t *testing.T) {
	upgrader := websocket.Upgrader{
		CheckOrigin:  func(*http.Request) bool { return true },
		Subprotocols: []string{"binary"},
	}
	gotProto := make(chan string, 1)
	_, wsURL := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotProto <- r.Header.Get("Sec-WebSocket-Protocol")
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}, "real-key")

	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-dave")
	d := *websocket.DefaultDialer
	d.Subprotocols = []string{"binary"}
	c, _, err := d.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer c.Close()

	if c.Subprotocol() != "binary" {
		t.Fatalf("client subprotocol = %q, want binary", c.Subprotocol())
	}
	select {
	case p := <-gotProto:
		if p != "binary" {
			t.Fatalf("upstream got subprotocol header %q", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not receive request")
	}
}

func TestConfigQueryMerged(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	gotQuery := make(chan string, 1)
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery <- r.URL.RawQuery
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer upstreamSrv.Close()

	u, err := url.Parse("ws" + strings.TrimPrefix(upstreamSrv.URL, "http"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	u.RawQuery = "resource_id=abc"
	h, err := New(u.String(), "real-key", "ffmpeg", DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	defer proxySrv.Close()

	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-eve")
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(proxySrv.URL, "http")+DefaultPath+"?model=bigmodel", hdr)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer c.Close()

	select {
	case q := <-gotQuery:
		if q != "resource_id=abc&model=bigmodel" {
			t.Fatalf("query = %q", q)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not receive request")
	}
}

func TestWrongPathNotFound(t *testing.T) {
	var upstreamCalled bool
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalled = true
	}))
	defer upstreamSrv.Close()

	h, err := New("ws"+strings.TrimPrefix(upstreamSrv.URL, "http"), "real-key", "ffmpeg", DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	defer proxySrv.Close()

	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-wrongpath")
	_, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(proxySrv.URL, "http")+"/wrong/path", hdr)
	if err == nil {
		t.Fatal("expected dial error")
	}
	if resp == nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404, got resp=%v err=%v", resp, err)
	}
	if upstreamCalled {
		t.Fatal("upstream should not be dialed for unknown path")
	}
}

func TestCustomLocalPath(t *testing.T) {
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer upstreamSrv.Close()

	h, err := New("ws"+strings.TrimPrefix(upstreamSrv.URL, "http"), "real-key", "ffmpeg", "/custom/path", func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	defer proxySrv.Close()

	// 默认路径此时应 404
	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-custom")
	_, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(proxySrv.URL, "http")+DefaultPath, hdr)
	if err == nil || resp == nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on DefaultPath when custom path configured, resp=%v err=%v", resp, err)
	}
}
