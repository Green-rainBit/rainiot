// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package svc

import (
	"rainiot/app/iotmqtt/cmd/internal/config"
	"rainiot/pkg/alarm"
	"rainiot/pkg/cache"
	"rainiot/pkg/client/devicecli"
	"strings"

	goredis "github.com/redis/go-redis/v9"
)

type ServiceContext struct {
	Cache     cache.CacheCliMqtt
	Config    config.Config
	DeviceCli devicecli.DeviceCli
}

func NewServiceContext(c config.Config) *ServiceContext {
	instanceId := ""
	devCli := devicecli.NewDeviceCli(c.TransportModel, instanceId, &c.DeviCliConfig, alarm.New(c.AlarmConfig))
	client := goredis.NewClusterClient(&goredis.ClusterOptions{
		Addrs:    strings.Split(c.CacheRedis.Host, ","),
		Password: c.CacheRedis.Pass,
	})
	return &ServiceContext{
		Config:    c,
		Cache:     cache.NewCacheCliMqtt(client),
		DeviceCli: devCli,
	}
}
