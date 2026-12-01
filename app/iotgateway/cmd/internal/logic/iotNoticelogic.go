// Code scaffolded by goctl. Safe to edit.
// goctl 1.9.2

package logic

import (
	"context"
	"errors"

	"rainiot/app/iotgateway/cmd/internal/svc"
	"rainiot/app/iotgateway/cmd/internal/types"
	"rainiot/pkg/client/wscli/cmd"

	"github.com/lxzan/gws"
	"github.com/zeromicro/go-zero/core/logx"
)

type IotNoticeLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewIotNoticeLogic(ctx context.Context, svcCtx *svc.ServiceContext) *IotNoticeLogic {
	return &IotNoticeLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *IotNoticeLogic) IotNotice(req *types.Notice) error {
	conn, ok := l.svcCtx.Connection.GetConnByConnId(req.ConnId)
	if !ok {
		return errors.New("object not connected")
	}
	switch co := conn.(type) {
	case *gws.Conn:
		return co.WriteMessage(gws.OpcodeText, req.Data)
	default:
		// return message, conn.(*gws.Conn).WriteMessage(gws.OpcodeText, message)
	}

	return nil

}

func (l *IotNoticeLogic) Handle(req *types.Notice) error {
	switch req.Event {
	case cmd.WsKill:
		killLogic := NewIotKillLogic(l.ctx, l.svcCtx)
		return killLogic.IotKill(req)
	default:
		return nil
	}
}
