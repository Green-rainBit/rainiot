// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"

	"rainiot/app/iotdevice/cmd/internal/svc"
	"rainiot/app/iotdevice/cmd/internal/types"
	"rainiot/pkg/cache/ctypes"

	"github.com/zeromicro/go-zero/core/logx"
)

type iotSyncLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func newIotSyncLogic(ctx context.Context, svcCtx *svc.ServiceContext) *iotSyncLogic {
	return &iotSyncLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *iotSyncLogic) Iotdevice(req types.IotdeviceReq) (*types.Response, error) {

	connectionStatus := ctypes.ConnectionStatus{
		SignalValue: "",
	}
	err := l.svcCtx.Cache.SetConnectionStatusBySn(l.ctx, req.GetConnId(), connectionStatus)
	if err != nil {
		return nil, err
	}
	return &types.Response{
		Message: "success",
	}, nil
}
