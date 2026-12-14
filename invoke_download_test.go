package libXray

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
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
