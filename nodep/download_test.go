package nodep

import (
	"context"
	"net"
	"io"
	"fmt"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMeasureDownloadCapsBodyAndReportsThroughput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Range"); got != "bytes=0-262143" {
			t.Errorf("unexpected Range header: %q", got)
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(strings.Repeat("x", 256*1024)))
	}))
	defer server.Close()

	result, err := MeasureDownload(server.URL, "", 256*1024, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Success {
		t.Fatalf("expected accepted HTTP response: %+v", result)
	}
	if !result.Completed || result.BytesRead != 256*1024 || result.TargetBytes != 256*1024 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.TTFBMs <= 0 || result.TransferElapsedMs <= 0 || result.SpeedKbps <= 0 {
		t.Fatalf("missing timing/throughput fields: %+v", result)
	}
	if result.WarmupBytes != 64*1024 || result.MeasuredBytes != 192*1024 || result.WarmupElapsedMs <= 0 {
		t.Fatalf("warm-up was not excluded from steady-state throughput: %+v", result)
	}
}

func TestMeasureDownloadReportsShortBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("short"))
	}))
	defer server.Close()

	result, err := MeasureDownload(server.URL, "", 1024, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if result.Completed || result.BytesRead != 5 || result.Error == "" {
		t.Fatalf("unexpected partial result: %+v", result)
	}
}

func TestMeasureDownloadRejectsInvalidInput(t *testing.T) {
	if _, err := MeasureDownload("file:///tmp/test", "", 1024, time.Second, time.Second); err == nil {
		t.Fatal("expected invalid URL error")
	}
	if _, err := MeasureDownload("https://example.com", "", 0, time.Second, time.Second); err == nil {
		t.Fatal("expected invalid byte limit error")
	}
	if _, err := MeasureDownload("https://example.com", "ftp://localhost:21", 1024, time.Second, time.Second); err == nil {
		t.Fatal("expected invalid proxy error")
	}
}

func TestMeasureDownloadThroughSOCKS5Proxy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Range"); got != "bytes=0-1023" {
			t.Errorf("unexpected Range header: %q", got)
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(strings.Repeat("s", 1024)))
	}))
	defer server.Close()

	proxy := startSOCKS5TestProxy(t)
	result, err := MeasureDownload(server.URL, "socks5://"+proxy, 1024, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Completed || result.BytesRead != 1024 || result.HTTPStatus != http.StatusPartialContent {
		t.Fatalf("SOCKS5 download did not complete: %+v", result)
	}
}

func TestMeasureDownloadThroughSOCKS5ProxyReportsPartialBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1024")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("short"))
	}))
	defer server.Close()

	proxy := startSOCKS5TestProxy(t)
	result, err := MeasureDownload(server.URL, "socks5://"+proxy, 1024, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if result.Completed || result.BytesRead != 5 || result.Error == "" {
		t.Fatalf("expected partial-body result through SOCKS5: %+v", result)
	}
}

func TestMeasureDownloadThroughSOCKS5ProxyTransferTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1024")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("x"))
		w.(http.Flusher).Flush()
		time.Sleep(300 * time.Millisecond)
	}))
	defer server.Close()

	proxy := startSOCKS5TestProxy(t)
	result, err := MeasureDownload(server.URL, "socks5://"+proxy, 1024, time.Second, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !result.TimedOut || result.Completed || result.BytesRead == 0 {
		t.Fatalf("expected timed-out partial SOCKS5 transfer: %+v", result)
	}
}

func TestMeasureDownloadContextCancellationThroughSOCKS5Proxy(t *testing.T) {
	bodyStarted := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1024")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("x"))
		w.(http.Flusher).Flush()
		close(bodyStarted)
		<-release
	}))
	defer server.Close()
	defer close(release)

	proxy := startSOCKS5TestProxy(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	resultCh := make(chan DownloadMeasurement, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := MeasureDownloadContext(ctx, server.URL, "socks5://"+proxy, 1024, time.Second, time.Second)
		resultCh <- result
		errCh <- err
	}()

	select {
	case <-bodyStarted:
	case <-time.After(time.Second):
		t.Fatal("request did not reach the HTTP server through SOCKS5")
	}
	cancel()

	select {
	case result := <-resultCh:
		if result.Completed || result.Error == "" {
			t.Fatalf("expected cancelled, incomplete measurement: %+v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("download did not stop promptly after context cancellation")
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestMeasureDownloadThroughSOCKS5ProxyTLSHandshakeFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()

	proxy := startSOCKS5TestProxy(t)
	httpsURL := "https://" + strings.TrimPrefix(server.URL, "http://")
	result, err := MeasureDownload(httpsURL, "socks5://"+proxy, 1024, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if result.Completed || result.Error == "" {
		t.Fatalf("expected TLS handshake failure through SOCKS5: %+v", result)
	}
}

func startSOCKS5TestProxy(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			client, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go handleSOCKS5TestConnection(client)
		}
	}()
	return listener.Addr().String()
}

func handleSOCKS5TestConnection(client net.Conn) {
	defer client.Close()
	var greeting [2]byte
	if _, err := io.ReadFull(client, greeting[:]); err != nil || greeting[0] != 5 {
		return
	}
	methods := make([]byte, int(greeting[1]))
	if _, err := io.ReadFull(client, methods); err != nil {
		return
	}
	if _, err := client.Write([]byte{5, 0}); err != nil {
		return
	}

	var request [4]byte
	if _, err := io.ReadFull(client, request[:]); err != nil || request[0] != 5 || request[1] != 1 {
		_, _ = client.Write([]byte{5, 7, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}

	var host string
	switch request[3] {
	case 1:
		address := make([]byte, net.IPv4len)
		if _, err := io.ReadFull(client, address); err != nil {
			return
		}
		host = net.IP(address).String()
	case 3:
		var length [1]byte
		if _, err := io.ReadFull(client, length[:]); err != nil {
			return
		}
		address := make([]byte, int(length[0]))
		if _, err := io.ReadFull(client, address); err != nil {
			return
		}
		host = string(address)
	case 4:
		address := make([]byte, net.IPv6len)
		if _, err := io.ReadFull(client, address); err != nil {
			return
		}
		host = net.IP(address).String()
	default:
		_, _ = client.Write([]byte{5, 8, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	var portBytes [2]byte
	if _, err := io.ReadFull(client, portBytes[:]); err != nil {
		return
	}
	target := net.JoinHostPort(host, fmt.Sprint(binary.BigEndian.Uint16(portBytes[:])))
	remote, err := net.DialTimeout("tcp", target, time.Second)
	if err != nil {
		_, _ = client.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	defer remote.Close()
	if _, err := client.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0}); err != nil {
		return
	}

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(remote, client)
		if tcp, ok := remote.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(client, remote)
		if tcp, ok := client.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		done <- struct{}{}
	}()
	<-done
}
