package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const baseURL = "http://pilot.local"
const capabilitiesPath = "/v1/source-capabilities"
const batchPath = "/v1/source-blobs/batch"
const fullPath = "/pilot/full"

type exchange struct {
	Method       string `json:"method"`
	Path         string `json:"path"`
	Status       int    `json:"status"`
	Up           int64  `json:"up_bytes"`
	Down         int64  `json:"down_bytes"`
	RequestBody  int64  `json:"request_body_bytes"`
	ResponseBody int64  `json:"response_body_bytes"`
	Payload      int64  `json:"file_bytes"`
	Elapsed      int64  `json:"elapsed_ns"`
	ack          []byte
}

func (e *exchange) classify() error {
	switch {
	case e.Path == fullPath:
		var ack struct {
			Bytes *int64 `json:"bytes"`
		}
		if err := json.Unmarshal(e.ack, &ack); err != nil || ack.Bytes == nil {
			return errors.New("missing extracted tar byte count")
		}
		e.Payload = *ack.Bytes
	case e.Path == batchPath:
		var ack struct {
			Stored *int64            `json:"stored"`
			Failed []json.RawMessage `json:"failed"`
		}
		if err := json.Unmarshal(e.ack, &ack); err != nil || ack.Stored == nil || len(ack.Failed) != 0 {
			return errors.New("batch was not fully acknowledged")
		}
		e.Payload = e.RequestBody - 40**ack.Stored
	case e.Method == http.MethodPut:
		e.Payload = e.RequestBody
	}
	if e.Elapsed <= 0 || e.Down <= 0 || e.Up <= 0 || e.RequestBody > e.Up || e.ResponseBody > e.Down || e.Payload < 0 || e.Payload > e.RequestBody {
		return fmt.Errorf("inconsistent HTTP counters for %s", e.Path)
	}
	return nil
}

type wireConn struct {
	net.Conn
	writeMu sync.Mutex
	up      int64
	down    atomic.Int64
}

func (c *wireConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	n, err := c.Conn.Write(p)
	c.up += int64(n)
	return n, err
}

func (c *wireConn) sent() int64 {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.up
}
func (c *wireConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.down.Add(int64(n))
	return n, err
}

type requestBody struct {
	io.ReadCloser
	n atomic.Int64
}

func (b *requestBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n.Add(int64(n))
	return n, err
}

type responseBody struct {
	io.ReadCloser
	read   int64
	ack    *bytes.Buffer
	finish func()
}

func (b *responseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)
	if b.ack != nil {
		b.ack.Write(p[:n])
	}
	if err == io.EOF {
		b.finish()
	}
	return n, err
}
func (b *responseBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish()
	return err
}

type recorder struct {
	conn      *wireConn
	transport *http.Transport
	trace     []exchange
}

func (m *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	e := exchange{Method: req.Method, Path: req.URL.RequestURI()}
	var sent requestBody
	if req.Body != nil && req.Body != http.NoBody {
		req = req.Clone(req.Context())
		sent.ReadCloser = req.Body
		req.Body = &sent
	}
	up, down := m.conn.sent(), m.conn.down.Load()
	start := time.Now()
	resp, err := m.transport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	b := &responseBody{ReadCloser: resp.Body}
	if e.Path == batchPath || e.Path == fullPath {
		b.ack = new(bytes.Buffer)
	}
	b.finish = sync.OnceFunc(func() {
		e.Elapsed = time.Since(start).Nanoseconds()
		e.Status = resp.StatusCode
		e.Up, e.Down = m.conn.sent()-up, m.conn.down.Load()-down
		e.RequestBody, e.ResponseBody = sent.n.Load(), b.read
		if b.ack != nil {
			e.ack = b.ack.Bytes()
		}
		m.trace = append(m.trace, e)
	})
	resp.Body = b
	return resp, nil
}

type oneListener struct {
	conn      net.Conn
	done      chan struct{}
	accepted  bool
	closeOnce sync.Once
}

func (l *oneListener) Addr() net.Addr { return l.conn.LocalAddr() }
func (l *oneListener) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l.conn, nil
	}
	<-l.done
	return nil, net.ErrClosed
}
func (l *oneListener) Close() error { l.closeOnce.Do(func() { close(l.done) }); return nil }

type unixEnd struct{ *os.File }

func (unixEnd) LocalAddr() net.Addr  { return &net.UnixAddr{Net: "unix"} }
func (unixEnd) RemoteAddr() net.Addr { return &net.UnixAddr{Net: "unix"} }

func socketPair(network string) (net.Conn, net.Conn, error) {
	if network == "tcp" {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, nil, err
		}
		defer l.Close()
		client, err := net.Dial("tcp4", l.Addr().String())
		if err != nil {
			return nil, nil, err
		}
		server, err := l.Accept()
		if err != nil {
			client.Close()
			return nil, nil, err
		}
		return client, server, nil
	}
	if network != "unix" {
		return nil, nil, fmt.Errorf("unknown transport %q", network)
	}
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC|syscall.SOCK_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	first, second := os.NewFile(uintptr(fds[0]), "pilot-client"), os.NewFile(uintptr(fds[1]), "pilot-server")
	return unixEnd{first}, unixEnd{second}, nil
}

func connect(network string, handler http.Handler) (*recorder, func(), error) {
	c, s, err := socketPair(network)
	if err != nil {
		return nil, nil, err
	}
	listener := &oneListener{conn: s, done: make(chan struct{})}
	server := &http.Server{Handler: handler}
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(listener) }()
	conn := &wireConn{Conn: c}
	var dialed atomic.Bool
	t := &http.Transport{DisableCompression: true, MaxConnsPerHost: 1,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			if dialed.Swap(true) {
				return nil, errors.New("unexpected reconnect in sequential pilot")
			}
			return conn, nil
		}}
	return &recorder{conn: conn, transport: t}, func() {
		t.CloseIdleConnections()
		c.Close()
		server.Close()
		listener.Close()
		s.Close()
		<-stopped
	}, nil
}
