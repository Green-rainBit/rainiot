// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"
	"encoding/json"
	"log"
	"strings"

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
	parts := strings.Split(msg.Topic(), "/")
	if len(parts) != 6 {
		log.Printf("Unresolved topic: %s", msg.Topic())
		return
	}

	node := parts[2]          // {node}
	topicClientID := parts[4] // {clientid}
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
	_, _, err = l.svcCtx.DeviceCli.PushSetServiceName(l.ctx, node, topicClientID, message)
	if err != nil {
		log.Printf("Unable to push message: %v", err)
		return
	}
	return &types.Response{
		Message: "ok",
	}, nil
}
