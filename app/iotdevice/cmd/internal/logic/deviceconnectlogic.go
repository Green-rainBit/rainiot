package logic

import (
	"context"
	"strings"

	"rainiot/app/iotdevice/cmd/internal/svc"
	"rainiot/pkg/client/devicecli/grpc/pb"
	"rainiot/pkg/constant/cmd"
	cmde "rainiot/pkg/constant/cmd"

	"github.com/zeromicro/go-zero/core/logx"
)

type DeviceConnectLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewDeviceConnectLogic(ctx context.Context, svcCtx *svc.ServiceContext) *DeviceConnectLogic {
	return &DeviceConnectLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

// 定义一个 DeviceConnect 一元 rpc 方法，请求体和响应体必填。
func (l *DeviceConnectLogic) DeviceConnect(in *pb.DeviceConnectReq) IotdeviceLogic {
	if strings.HasSuffix(in.GetCmd(), cmde.CmdAck) {
		return newIotAckLogic(l.ctx, l.svcCtx)
	}
	switch in.GetCmd() {
	case cmd.Login:
		return newIotLoginLogic(l.ctx, l.svcCtx)
	case cmd.Sync:
		return newIotSyncLogic(l.ctx, l.svcCtx)
	default:
		return newIotErrorLogic(l.ctx, l.svcCtx)
	}
}
