package grpc

import (
	"context"
	"time"

	"rainiot/pkg/client/devicecli/grpc/pb"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type deviceGrpcCli struct {
	client             pb.IotdeviceClient
	currentServiceName string
	retryCount         int
	retryInterval      time.Duration
}

const (
	DefaultDeviceServiceName = "iotdevice.grpc"
	defaultRetryCount        = 3
	defaultRetryInterval     = 1 * time.Second
)

func NewDeviceCli(currentServiceName string, zrpcConf zrpc.RpcClientConf) *deviceGrpcCli {
	conn := zrpc.MustNewClient(zrpcConf)
	return &deviceGrpcCli{
		client:             pb.NewIotdeviceClient(conn.Conn()),
		currentServiceName: currentServiceName,
		retryCount:         defaultRetryCount,
		retryInterval:      defaultRetryInterval,
	}
}

func (d *deviceGrpcCli) PushSetServiceName(ctx context.Context, serviceName, connId string, message []byte) ([]byte, bool, error) {
	req := &pb.DeviceConnectReq{}
	if err := protojson.Unmarshal(message, req); err != nil {
		return nil, true, err
	}
	req.ConnId = connId
	req.ServiceName = serviceName

	resp, err := d.client.DeviceConnect(ctx, req)
	if err == nil {
		return []byte(resp.Message), true, nil
	}
	if !isRetryable(err) {
		return nil, true, err
	}

	for i := 0; i < d.retryCount; i++ {
		select {
		case <-ctx.Done():
			return nil, true, ctx.Err()
		case <-time.After(d.retryInterval):
		}

		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err = d.client.DeviceConnect(callCtx, req)
		cancel()
		if err == nil {
			return []byte(resp.Message), true, nil
		}
		if !isRetryable(err) {
			return nil, true, err
		}
	}
	return nil, true, err
}

func (d *deviceGrpcCli) Push(ctx context.Context, connId string, message []byte) ([]byte, bool, error) {
	return d.PushSetServiceName(ctx, d.currentServiceName, connId, message)
}

func (d *deviceGrpcCli) Information() string {
	return "device grpc client, serviceName: " + d.currentServiceName
}

func isRetryable(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	default:
		return false
	}
}

func (d *deviceGrpcCli) Close() error {
	return nil
}
