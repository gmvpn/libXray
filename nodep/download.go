package nodep

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

type DownloadMeasurement struct {
	Success           bool    `json:"success"`
	Completed         bool    `json:"completed"`
	TimedOut          bool    `json:"timedOut"`
	HTTPStatus        int     `json:"httpStatus"`
	BytesRead         int64   `json:"bytesRead"`
	TargetBytes       int64   `json:"targetBytes"`
	ElapsedMs         int64   `json:"elapsedMs"`
	TTFBMs            int64   `json:"ttfbMs"`
	TransferElapsedMs int64   `json:"transferElapsedMs"`
	SpeedKbps         float64 `json:"speedKbps"`
	Error             string  `json:"error,omitempty"`
}

func MeasureDownload(
	targetURL string,
	proxy string,
	maxBytes int64,
	responseTimeout time.Duration,
	transferTimeout time.Duration,
) (DownloadMeasurement, error) {
	return MeasureDownloadContext(context.Background(), targetURL, proxy, maxBytes, responseTimeout, transferTimeout)
}

func MeasureDownloadContext(
	parent context.Context,
	targetURL string,
	proxy string,
	maxBytes int64,
	responseTimeout time.Duration,
	transferTimeout time.Duration,
) (DownloadMeasurement, error) {
	result := DownloadMeasurement{TargetBytes: maxBytes}
	if parent == nil {
		parent = context.Background()
	}
	parsedURL, err := url.ParseRequestURI(strings.TrimSpace(targetURL))
	if err != nil || parsedURL.Host == "" || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") {
		return result, errors.New("download URL must be an absolute HTTP or HTTPS URL")
	}
	if maxBytes <= 0 || maxBytes > 16*1024*1024 {
		return result, errors.New("download maxBytes must be between 1 and 16777216")
	}
	if responseTimeout <= 0 || responseTimeout > 2*time.Minute {
		return result, errors.New("download response timeout must be between 1ms and 2m")
	}
	if transferTimeout <= 0 || transferTimeout > 2*time.Minute {
		return result, errors.New("download transfer timeout must be between 1ms and 2m")
	}

	var proxyURL *url.URL
	if strings.TrimSpace(proxy) != "" {
		proxyURL, err = url.Parse(proxy)
		if err != nil || proxyURL.Host == "" ||
			(proxyURL.Scheme != "socks5" && proxyURL.Scheme != "socks5h" &&
				proxyURL.Scheme != "http" && proxyURL.Scheme != "https") {
			return result, errors.New("download proxy must be a valid SOCKS5, HTTP, or HTTPS proxy URL")
		}
	}

	dialer := &net.Dialer{Timeout: responseTimeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyURL(proxyURL),
		DialContext:           dialer.DialContext,
		DisableKeepAlives:     true,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   responseTimeout,
		ResponseHeaderTimeout: responseTimeout,
		ExpectContinueTimeout: time.Second,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{Transport: transport}
	ctx, cancel := context.WithTimeout(parent, responseTimeout+transferTimeout+time.Second)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, parsedURL.String(), nil)
	if err != nil {
		return result, err
	}
	request.Header.Set("User-Agent", "GoatVPN-Test/1.0")
	request.Header.Set("Accept", "*/*")
	request.Header.Set("Range", fmt.Sprintf("bytes=0-%d", maxBytes-1))

	started := time.Now()
	response, err := client.Do(request)
	if err != nil {
		result.ElapsedMs = positiveMillis(time.Since(started))
		result.TimedOut = isTimeout(err) || errors.Is(ctx.Err(), context.DeadlineExceeded)
		result.Error = err.Error()
		return result, nil
	}
	defer response.Body.Close()

	headersAt := time.Now()
	result.TTFBMs = positiveMillis(headersAt.Sub(started))
	result.HTTPStatus = response.StatusCode
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusPartialContent {
		result.ElapsedMs = positiveMillis(time.Since(started))
		result.Error = fmt.Sprintf("download HTTP status: %d", response.StatusCode)
		return result, nil
	}

	result.Success = true
	transferStarted := time.Now()
	var transferTimedOut atomic.Bool
	timer := time.AfterFunc(transferTimeout, func() {
		transferTimedOut.Store(true)
		cancel()
	})
	bytesRead, readErr := io.Copy(io.Discard, io.LimitReader(response.Body, maxBytes))
	timer.Stop()
	transferEnded := time.Now()

	result.BytesRead = bytesRead
	result.ElapsedMs = positiveMillis(transferEnded.Sub(started))
	result.TransferElapsedMs = positiveMillis(transferEnded.Sub(transferStarted))
	result.TimedOut = transferTimedOut.Load() || isTimeout(readErr) ||
		errors.Is(ctx.Err(), context.DeadlineExceeded)
	result.Completed = bytesRead == maxBytes && !result.TimedOut && readErr == nil
	if result.TransferElapsedMs > 0 && bytesRead > 0 {
		result.SpeedKbps = float64(bytesRead) / 1024 / (float64(result.TransferElapsedMs) / 1000)
		if math.IsNaN(result.SpeedKbps) || math.IsInf(result.SpeedKbps, 0) {
			result.SpeedKbps = 0
		}
	}
	if !result.Completed {
		switch {
		case result.TimedOut:
			result.Error = fmt.Sprintf("download transfer timed out after %s; received %d/%d bytes", transferTimeout, bytesRead, maxBytes)
		case readErr != nil:
			result.Error = readErr.Error()
		default:
			result.Error = fmt.Sprintf("download ended before receiving %d bytes; received %d", maxBytes, bytesRead)
		}
	}
	return result, nil
}

func positiveMillis(duration time.Duration) int64 {
	value := duration.Milliseconds()
	if value < 1 {
		return 1
	}
	return value
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	var networkError net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkError) && networkError.Timeout()
}
