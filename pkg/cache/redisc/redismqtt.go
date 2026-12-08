package redisc

import (
	"context"

	goredis "github.com/redis/go-redis/v9"
)

type redisMqtt struct {
	redis *goredis.ClusterClient
}

func NewCacheMqttClient(redis *goredis.ClusterClient) *redisMqtt {
	return &redisMqtt{
		redis: redis,
	}
}

func (r *redisMqtt) DelLoginBySn(ctx context.Context, sn string) error {
	return nil
}
