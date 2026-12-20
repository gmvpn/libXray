package libXray

import (
	"context"
	"errors"
	"strings"
	"sync"
)

var activeDownloadTests = struct {
	sync.Mutex
	operations map[string]context.CancelFunc
}{operations: make(map[string]context.CancelFunc)}

func beginDownloadTest(operationID string) (context.Context, func(), error) {
	ctx, cancel := context.WithCancel(context.Background())
	id := strings.TrimSpace(operationID)
	if id == "" {
		return ctx, func() {
			cancel()
		}, nil
	}

	activeDownloadTests.Lock()
	if _, exists := activeDownloadTests.operations[id]; exists {
		activeDownloadTests.Unlock()
		cancel()
		return nil, nil, errors.New("download operationId is already active")
	}
	activeDownloadTests.operations[id] = cancel
	activeDownloadTests.Unlock()

	return ctx, func() {
		cancel()
		activeDownloadTests.Lock()
		delete(activeDownloadTests.operations, id)
		activeDownloadTests.Unlock()
	}, nil
}

func cancelDownloadTest(operationID string) bool {
	id := strings.TrimSpace(operationID)
	if id == "" {
		return false
	}
	activeDownloadTests.Lock()
	cancel, exists := activeDownloadTests.operations[id]
	activeDownloadTests.Unlock()
	if !exists {
		return false
	}
	cancel()
	return true
}
