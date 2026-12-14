package libXray

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestInvokeDownloadTest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("0123456789"))
	}))
	defer server.Close()

	request := fmt.Sprintf(
		`{"apiVersion":3,"method":"downloadTest","payload":{"url":%q,"maxBytes":10,"responseTimeoutMs":1000,"transferTimeoutMs":1000}}`,
		server.URL,
	)
	var response struct {
		Success bool `json:"success"`
		Data    struct {
			Success   bool  `json:"success"`
			Completed bool  `json:"completed"`
			BytesRead int64 `json:"bytesRead"`
		} `json:"data"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(Invoke(request)), &response); err != nil {
		t.Fatal(err)
	}
	if !response.Success || !response.Data.Success || !response.Data.Completed || response.Data.BytesRead != 10 {
		t.Fatalf("unexpected Invoke response: %+v", response)
	}
}


func TestInvokeCancelDownloadTest(t *testing.T) {
	headersSent := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		close(headersSent)
		<-r.Context().Done()
	}))
	defer server.Close()

	const operationID = "cancel-test-operation"
	request := fmt.Sprintf(
		`{"apiVersion":3,"method":"downloadTest","payload":{"url":%q,"maxBytes":1024,"responseTimeoutMs":2000,"transferTimeoutMs":10000,"operationId":%q}}`,
		server.URL,
		operationID,
	)
	result := make(chan string, 1)
	go func() { result <- Invoke(request) }()

	select {
	case <-headersSent:
	case <-time.After(3 * time.Second):
		t.Fatal("download request did not reach test server")
	}

	cancelRequest := fmt.Sprintf(
		`{"apiVersion":3,"method":"cancelDownloadTest","payload":{"operationId":%q}}`,
		operationID,
	)
	var cancelResponse struct {
		Success bool `json:"success"`
		Data struct {
			Cancelled bool `json:"cancelled"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(Invoke(cancelRequest)), &cancelResponse); err != nil {
		t.Fatal(err)
	}
	if !cancelResponse.Success || !cancelResponse.Data.Cancelled {
		t.Fatalf("unexpected cancel response: %+v", cancelResponse)
	}

	select {
	case raw := <-result:
		var response struct {
			Success bool `json:"success"`
			Data struct {
				Completed bool `json:"completed"`
				TimedOut bool `json:"timedOut"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(raw), &response); err != nil {
			t.Fatal(err)
		}
		if !response.Success || response.Data.Completed || response.Data.TimedOut {
			t.Fatalf("unexpected cancelled download response: %s", raw)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled download did not return promptly")
	}
}
