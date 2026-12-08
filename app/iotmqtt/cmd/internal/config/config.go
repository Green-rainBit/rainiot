// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package config

import (
	"rainiot/pkg/alarm"
	"rainiot/pkg/openconfig"

	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
)

type Config struct {
	rest.RestConf

	TransportModel string                   `json:""`
	DeviCliConfig  openconfig.DeviCliConfig `json:",optional"`

	AlarmConfig alarm.Config `json:""`

	CacheRedis redis.RedisConf
}
