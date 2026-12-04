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

	"rainiot/app/iotmqtt/internal/config"
	"rainiot/app/iotmqtt/internal/handler"
	"rainiot/app/iotmqtt/internal/svc"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/zeromicro/go-zero/core/conf"
)

var configFile = flag.String("f", "etc/iotmqtt-api.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c)

	opts := mqtt.NewClientOptions().
		AddBroker("broker").
		SetClientID("go-gateway-sys-monitor").
		SetUsername("username").
		SetPassword("password")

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
