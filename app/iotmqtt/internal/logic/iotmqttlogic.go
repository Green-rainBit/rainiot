// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"

	"rainiot/app/iotmqtt/internal/svc"
	"rainiot/app/iotmqtt/internal/types"

	mqtt "github.com/eclipse/paho.mqtt.golang"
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

func (l *IotmqttLogic) Iotmqtt(cli mqtt.Client, msg mqtt.Message) (resp *types.Response, err error) {

	return
}
