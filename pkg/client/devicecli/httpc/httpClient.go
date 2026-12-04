package httpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"rainiot/pkg/errorx"
)

const (
	defaultHTTPTimeout     = 3 * time.Second
	defaultMaxIdleConns    = 100
	defaultMaxConnsPerHost = 200
)

type LoadBalancer interface {
	Pick(instances []string) string
}

type deviceHttpCli struct {
	fn            func() []string
	retryCount    int
	headers       map[string]string
	balancer      LoadBalancer
	client        *http.Client
	retryInterval time.Duration
}

// RoundRobin 轮询负载均衡
type RoundRobin struct {
	counter atomic.Uint64
}

func (lb *RoundRobin) Pick(instances []string) string {
	if len(instances) == 0 {
		return ""
	}
	n := lb.counter.Add(1) - 1 // 第一次取 0
	return instances[n%uint64(len(instances))]
}

func NewDeviceCli(currentServiceName string, fn func(serviceName string) []string) *deviceHttpCli {
	return &deviceHttpCli{
		fn: func() []string {
			return fn("httpc")
		},
		retryCount: 3,
		headers:    map[string]string{"Content-Type": "application/json", "ServiceName": currentServiceName},
		balancer:   &RoundRobin{},
		client: &http.Client{
			Timeout: defaultHTTPTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        defaultMaxIdleConns,
				MaxIdleConnsPerHost: defaultMaxIdleConns,
				MaxConnsPerHost:     defaultMaxConnsPerHost,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		retryInterval: 1 * time.Second,
	}
}

func (d *deviceHttpCli) PushSetServiceName(ctx context.Context, serviceName, connId string, message []byte) ([]byte, bool, error) {
	resp, err := d.do(ctx, http.MethodPost, "/device/connect", connId, bytes.NewBuffer(message), map[string]string{"Content-Type": "application/json", "ServiceName": serviceName})
	if err != nil {
		return nil, true, err
	}
	if resp == nil {
		return nil, true, nil
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return body, true, err
}

func (d *deviceHttpCli) Push(ctx context.Context, connId string, message []byte) ([]byte, bool, error) {
	resp, err := d.do(ctx, http.MethodPost, "/device/connect", connId, bytes.NewBuffer(message), d.headers)
	if err != nil {
		return nil, true, err
	}
	if resp == nil {
		return nil, true, nil
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return body, true, err
}

// Do 执行 HTTP 请求，自动故障转移
func (d *deviceHttpCli) do(ctx context.Context, method, path, connId string, body io.Reader, headers map[string]string) (*http.Response, error) {
	instances := d.fn()
	if len(instances) == 0 {
		return nil, fmt.Errorf("无可用服务实例")
	}

	var bodyBytes []byte
	if body != nil {
		var err error
		bodyBytes, err = io.ReadAll(body)
		if err != nil {
			return nil, fmt.Errorf("读取 body 失败: %w", err)
		}
	}
	// 尝试多个实例（最多 retryCount 次）
	tried := make(map[string]bool)
	for i := 0; i < d.retryCount; i++ {
		// 选择一个实例（负载均衡）
		addr := d.balancer.Pick(instances)
		// 避免重复尝试同一个实例（可能已被标记失败）
		if tried[addr] {
			continue
		}
		tried[addr] = true

		url := fmt.Sprintf("http://%s%s", addr, path)

		buf := bytes.NewBuffer(bodyBytes)
		req, err := http.NewRequestWithContext(ctx, method, url, buf)
		if err != nil {
			continue
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		req.Header.Set("ConnId", connId)

		resp, err := d.client.Do(req)
		if err == nil {
			switch {
			case resp.StatusCode < 400:
				return resp, nil
			case resp.StatusCode < 500 &&
				resp.StatusCode != http.StatusRequestTimeout &&
				resp.StatusCode != http.StatusTooManyRequests:
				// 4xx：业务错误，解析统一错误体后直接返回，不再重试/降级。
				// 408/429 例外，属于调用错误，继续尝试下一个实例。
				respBody, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				return nil, newLogicError(resp.StatusCode, respBody)
			}
			// 5xx/408/429：调用错误，继续尝试下一个实例
		}
		// 失败：记录错误，稍后重试下一个实例
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(d.retryInterval):
		}
	}
	return nil, fmt.Errorf("All instance requests failed")
}

// newLogicError 把 4xx 响应还原成业务错误。
// 服务端统一返回 {"code":N,"msg":"..."}，解析失败时退回 HTTP 状态码。
func newLogicError(statusCode int, body []byte) error {
	var e struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if json.Unmarshal(body, &e) == nil && e.Code != 0 {
		return errorx.NewMyError(e.Code, e.Msg)
	}
	return errorx.NewMyError(statusCode, strings.TrimSpace(string(body)))
}

func (d *deviceHttpCli) Information() string {
	return "deviceHttpCli"
}

func (d *deviceHttpCli) Close() error {
	return nil
}
