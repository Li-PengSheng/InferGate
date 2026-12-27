package gateway

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func resourceExhaustedWithReason(t *testing.T, reason, msg string) error {
	t.Helper()
	st := status.New(codes.ResourceExhausted, msg)
	if reason != "" {
		var err error
		st, err = st.WithDetails(&errdetails.ErrorInfo{
			Reason: reason,
			Domain: "infergate.worker",
		})
		if err != nil {
			t.Fatalf("attach ErrorInfo: %v", err)
		}
	}
	return st.Err()
}

func TestMapGRPCErrorTable(t *testing.T) {
	tests := []struct {
		name               string
		reqCtx             func() context.Context
		rpcCtx             func() context.Context
		err                error
		wantStatus         int
		wantCode           string
		wantClientCanceled bool
	}{
		{
			name:       "InvalidArgument -> 400",
			err:        status.Error(codes.InvalidArgument, "raw secret internal detail"),
			wantStatus: http.StatusBadRequest,
			wantCode:   "invalid_request",
		},
		{
			name:       "NotFound -> 404",
			err:        status.Error(codes.NotFound, "worker model missing"),
			wantStatus: http.StatusNotFound,
			wantCode:   "model_not_found",
		},
		{
			name:       "ResourceExhausted CAPACITY_FULL -> 429",
			err:        resourceExhaustedWithReason(t, "CAPACITY_FULL", "full"),
			wantStatus: http.StatusTooManyRequests,
			wantCode:   "capacity_full",
		},
		{
			name:       "ResourceExhausted GPU_GUARD -> 503",
			err:        resourceExhaustedWithReason(t, "GPU_GUARD", "paused"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "gpu_guard",
		},
		{
			name:       "ResourceExhausted GPU_STALE -> 503",
			err:        resourceExhaustedWithReason(t, "GPU_STALE", "stale"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "gpu_stale",
		},
		{
			name:       "ResourceExhausted 未知 reason -> 503",
			err:        resourceExhaustedWithReason(t, "OTHER_REASON", "other"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "resource_exhausted",
		},
		{
			name:       "ResourceExhausted 无 ErrorInfo -> 503",
			err:        resourceExhaustedWithReason(t, "", "plain exhausted"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "resource_exhausted",
		},
		{
			name:       "Unavailable -> 503",
			err:        status.Error(codes.Unavailable, "dial tcp 127.0.0.1:50051: connection refused"),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "worker_unavailable",
		},
		{
			name:       "DeadlineExceeded -> 504",
			err:        status.Error(codes.DeadlineExceeded, "deadline exceeded"),
			wantStatus: http.StatusGatewayTimeout,
			wantCode:   "request_timeout",
		},
		{
			name:       "Internal -> 500",
			err:        status.Error(codes.Internal, "panic stack trace"),
			wantStatus: http.StatusInternalServerError,
			wantCode:   "worker_internal_error",
		},
		{
			name:       "DataLoss -> 502",
			err:        status.Error(codes.DataLoss, "corrupt payload"),
			wantStatus: http.StatusBadGateway,
			wantCode:   "upstream_data_loss",
		},
		{
			name: "Canceled 且 HTTP 调用方已断开 -> clientCanceled",
			reqCtx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			err:                status.Error(codes.Canceled, "context canceled"),
			wantClientCanceled: true,
		},
		{
			name: "Canceled 且 Gateway 自身 deadline 到期 -> 504",
			rpcCtx: func() context.Context {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				t.Cleanup(cancel)
				return ctx
			},
			err:        status.Error(codes.Canceled, "context canceled"),
			wantStatus: http.StatusGatewayTimeout,
			wantCode:   "request_timeout",
		},
		{
			name:       "Canceled 且无客户端取消或超时 -> 502 异常中断",
			err:        status.Error(codes.Canceled, "upstream aborted"),
			wantStatus: http.StatusBadGateway,
			wantCode:   "upstream_canceled",
		},
		{
			name:       "未知 gRPC 状态码 -> 502",
			err:        status.Error(codes.Unimplemented, "method not implemented"),
			wantStatus: http.StatusBadGateway,
			wantCode:   "upstream_error",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reqCtx := context.Background()
			if tc.reqCtx != nil {
				reqCtx = tc.reqCtx()
			}
			rpcCtx := reqCtx
			if tc.rpcCtx != nil {
				rpcCtx = tc.rpcCtx()
			}

			apiErr, canceled := MapGRPCError(reqCtx, rpcCtx, tc.err)
			if canceled != tc.wantClientCanceled {
				t.Fatalf("clientCanceled = %v, want %v (apiErr=%+v)", canceled, tc.wantClientCanceled, apiErr)
			}
			if tc.wantClientCanceled {
				return
			}
			if apiErr.Status != tc.wantStatus {
				t.Fatalf("Status = %d, want %d (apiErr=%+v)", apiErr.Status, tc.wantStatus, apiErr)
			}
			if apiErr.Code != tc.wantCode {
				t.Fatalf("Code = %q, want %q", apiErr.Code, tc.wantCode)
			}
			// 绝不将 gRPC 原始内部细节或目标地址透传给客户端。
			if strings.Contains(apiErr.Message, "127.0.0.1") || strings.Contains(apiErr.Message, "raw secret") || strings.Contains(apiErr.Message, "panic stack") {
				t.Fatalf("error message %q leaked raw gRPC detail", apiErr.Message)
			}
		})
	}
}
