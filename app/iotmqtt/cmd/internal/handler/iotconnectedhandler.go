// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package handler

import (
	"context"
	"rainiot/app/iotmqtt/cmd/internal/logic"
	"rainiot/app/iotmqtt/cmd/internal/svc"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func IotConnectedHandler(svcCtx *svc.ServiceContext) mqtt.MessageHandler {
	return func(cli mqtt.Client, msg mqtt.Message) {
		l := logic.NewIotconnectedLogic(context.Background(), svcCtx)
		l.Iotmqtt(cli, msg)
	}
}
