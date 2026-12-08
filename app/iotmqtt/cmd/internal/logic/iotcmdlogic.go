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

type IotcmdLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewIotCmdLogic(ctx context.Context, svcCtx *svc.ServiceContext) *IotcmdLogic {
	return &IotcmdLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *IotcmdLogic) Iotmqtt(cli mqtt.Client, msg mqtt.Message) (*types.Response, error) {
	parts := strings.Split(msg.Topic(), "/")
	if len(parts) != 6 {
		log.Printf("Unresolved topic: %s", msg.Topic())
		return nil, nil
	}

	topicClientID := parts[0] // {clientid}
	_, _, err := l.svcCtx.DeviceCli.PushSetServiceName(l.ctx, "", topicClientID, msg.Payload())
	if err != nil {
		log.Printf("Unable to push message: %v", err)
		return nil, err
	}
	return &types.Response{
		Message: "ok",
	}, nil
}
