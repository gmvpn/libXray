package nodep

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMeasureDownloadCapsBodyAndReportsThroughput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Range"); got != "bytes=0-1023" {
			t.Errorf("unexpected Range header: %q", got)
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(strings.Repeat("x", 4096)))
	}))
	defer server.Close()

	result, err := MeasureDownload(server.URL, "", 1024, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Success && result.Completed {
		t.Fatal("completed result cannot be unsuccessful")
	}
	if !result.Completed || result.BytesRead != 1024 || result.TargetBytes != 1024 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.TTFBMs <= 0 || result.TransferElapsedMs <= 0 || result.SpeedKbps <= 0 {
		t.Fatalf("missing timing/throughput fields: %+v", result)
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
