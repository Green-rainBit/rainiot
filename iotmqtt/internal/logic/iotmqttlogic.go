// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"

	"rainiot/iotmqtt/internal/svc"
	"rainiot/iotmqtt/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
)

type IotmqttLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewIotmqttLogic(ctx context.Context, svcCtx *svc.ServiceContext) *IotmqttLogic {
	return &IotmqttLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *IotmqttLogic) Iotmqtt(req *types.Request) (resp *types.Response, err error) {
	// todo: add your logic here and delete this line

	return
}
