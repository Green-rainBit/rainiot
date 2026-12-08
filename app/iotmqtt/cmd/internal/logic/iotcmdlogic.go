// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"
	"encoding/json"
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
	_, ok, err := l.svcCtx.Cache.GetLoginBySn(l.ctx, topicClientID)
	if err != nil {
		log.Printf("Unable to get login: %v", err)
		return nil, err
	}
	if !ok {
		msge := struct {
			topic string
			sn    string
			cmd   string
		}{
			sn:    topicClientID,
			topic: msg.Topic(),
			cmd:   "login",
		}
		message, err := json.Marshal(msge)
		if err != nil {
			return nil, err
		}
		_, _, err = l.svcCtx.DeviceCli.PushSetServiceName(l.ctx, "mqtt", topicClientID, message)
	}
	_, _, err = l.svcCtx.DeviceCli.PushSetServiceName(l.ctx, "mqtt", topicClientID, msg.Payload())
	if err != nil {
		log.Printf("Unable to push message: %v", err)
		return nil, err
	}
	return &types.Response{
		Message: "ok",
	}, nil
}
