// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"

	"rainiot/app/iotmqtt/cmd/internal/svc"
	"rainiot/app/iotmqtt/cmd/internal/types"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/zeromicro/go-zero/core/logx"
)

type IotconnectedLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewIotconnectedLogic(ctx context.Context, svcCtx *svc.ServiceContext) *IotconnectedLogic {
	return &IotconnectedLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *IotconnectedLogic) Iotmqtt(cli mqtt.Client, msg mqtt.Message) (*types.Response, error) {
	parts := strings.Split(msg.Topic(), "/")
	if len(parts) != 6 {
		log.Printf("Unresolved topic: %s", msg.Topic())
		return nil, errors.New("Unresolved topic")
	}

	node := parts[2]          // {node}
	topicClientID := parts[4] // {clientid}
	fmt.Println("topicClientID: ", topicClientID)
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
		return nil, err
	}
	return &types.Response{
		Message: "ok",
	}, nil
}
