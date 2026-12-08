// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"
	"log"
	"strings"

	"rainiot/app/iotmqtt/cmd/internal/svc"
	"rainiot/app/iotmqtt/cmd/internal/types"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/zeromicro/go-zero/core/logx"
)

type IotdisconnectedLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewIotdisconnectedLogic(ctx context.Context, svcCtx *svc.ServiceContext) *IotdisconnectedLogic {
	return &IotdisconnectedLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *IotdisconnectedLogic) Iotmqtt(cli mqtt.Client, msg mqtt.Message) (resp *types.Response, err error) {
	parts := strings.Split(msg.Topic(), "/")
	if len(parts) != 6 {
		log.Printf("Unresolved topic: %s", msg.Topic())
		return
	}

	err = l.svcCtx.Cache.DelLoginBySn(l.ctx, parts[4])
	return &types.Response{
		Message: "ok",
	}, nil
}
