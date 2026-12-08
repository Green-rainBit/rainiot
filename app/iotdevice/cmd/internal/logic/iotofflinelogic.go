// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"

	"rainiot/app/iotdevice/cmd/internal/svc"
	"rainiot/app/iotdevice/cmd/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
)

type iotOfflineLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func newIotOfflineLogic(ctx context.Context, svcCtx *svc.ServiceContext) *iotOfflineLogic {
	return &iotOfflineLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *iotOfflineLogic) Iotdevice(req types.IotdeviceReq) (resp *types.Response, err error) {
	err = l.svcCtx.Cache.DelLoginBySn(l.ctx, req.GetSn())
	if err != nil {
		return
	}
	return &types.Response{
		Message: "ok",
	}, err
}
