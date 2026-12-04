// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package svc

import (
	"rainiot/app/iotmqtt/internal/config"
	"rainiot/pkg/cache"
	"rainiot/pkg/client/devicecli"
)

type ServiceContext struct {
	Cache     cache.CacheCliMqtt
	Config    config.Config
	DeviceCli devicecli.DeviceCli
}

func NewServiceContext(c config.Config) *ServiceContext {
	return &ServiceContext{
		Config: c,
	}
}
