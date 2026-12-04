// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package handler

import (
	"fmt"
	"log"
	"rainiot/app/iotmqtt/internal/svc"
	"strings"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func IoLoginHandler(svcCtx *svc.ServiceContext) mqtt.MessageHandler {
	return func(_ mqtt.Client, msg mqtt.Message) {
		parts := strings.Split(msg.Topic(), "/")

		if len(parts) != 6 {
			log.Printf("无法解析的主题: %s", msg.Topic())
			return
		}

		node := parts[2]          // {node}
		topicClientID := parts[4] // {clientid}
		if topicClientID != "emqx_test" {
			return
		}
		fmt.Printf("[上线] 节点: %s | 客户端: %s\n", node, topicClientID)
	}
}
