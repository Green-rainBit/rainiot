// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"rainiot/app/iotmqtt/cmd/internal/config"
	"rainiot/app/iotmqtt/cmd/internal/handler"
	"rainiot/app/iotmqtt/cmd/internal/svc"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/zeromicro/go-zero/core/conf"
)

var configFile = flag.String("f", "etc/iotmqtt-api.json", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.Load(*configFile, &c)

	opts := mqtt.NewClientOptions().
		AddBroker("ssl://v74f1653.ala.cn-hangzhou.emqxsl.cn:8883").
		SetClientID("go-gateway-sys-monitor").
		SetUsername("major").
		SetPassword("major")

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		log.Fatalf("连接 EMQX 失败: %v", token.Error())
	}
	defer client.Disconnect(250)
	fmt.Println("已连接到 EMQX")

	ctx := svc.NewServiceContext(c)
	handler.RegisterMqttHandlers(client, ctx)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	fmt.Println("\n正在退出...")

}
