package mqttcli

import (
	"fmt"
	"log"

	MQTT "github.com/eclipse/paho.mqtt.golang"
)

type MqttCli struct {
	cli MQTT.Client
}

func NewMqttCli() *MqttCli {
	broker := "tcp://your-mqtt-broker.com:1883"
	clientID := "go-service-client-1"
	username := "your-username"
	password := "your-password"
	opts := MQTT.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(clientID)
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetAutoReconnect(true)
	// 设置连接丢失时的回调
	opts.OnConnectionLost = func(client MQTT.Client, err error) {
		log.Printf("连接丢失: %v", err)
	}
	// 设置默认的消息处理器
	opts.SetDefaultPublishHandler(messageHandler)
	client := MQTT.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		panic(token.Error())
	}
	log.Println("成功连接到MQTT Broker")
	return &MqttCli{
		cli: client,
	}
}

var messageHandler MQTT.MessageHandler = func(client MQTT.Client, msg MQTT.Message) {
	fmt.Printf("收到消息: 主题=%s, 消息=%s\n", msg.Topic(), string(msg.Payload()))
}

func (m *MqttCli) Publish(topic string, payload string) {
	if token := m.cli.Publish(topic, 0, false, payload); token.Wait() && token.Error() != nil {
		panic(token.Error())
	}
}
