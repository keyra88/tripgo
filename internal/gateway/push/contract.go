//go:generate mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}
package push

import (
	"context"

	"google.golang.org/grpc"

	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
)

type pushClient interface {
	SendPush(context.Context, *pushv1.SendPushRequest, ...grpc.CallOption) (*pushv1.SendPushResponse, error)
}
