package redisc

import (
	"context"
	"errors"
	"fmt"
	"rainiot/pkg/cache/consts"
	"rainiot/pkg/cache/ctypes"

	goredis "github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/core/logx"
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
	err := r.redis.Del(ctx, consts.GetCacheConn(sn)).Err()
	if err != nil {
		logx.WithContext(ctx).Error(fmt.Sprintf("del login by sn error: %v", err))
		return err
	}
	return nil
}

func (r *redisMqtt) GetLoginBySn(ctx context.Context, sn string) (ctypes.Login, bool, error) {
	var login ctypes.Login
	err := r.redis.HGetAll(ctx, consts.GetCacheConn(sn)).Scan(&login)
	if errors.Is(err, goredis.Nil) {
		return ctypes.Login{}, false, nil
	}
	if err != nil {
		logx.WithContext(ctx).Error(fmt.Sprintf("get login by sn error: %v", err))
		return ctypes.Login{}, false, err
	}
	return login, true, nil
}
