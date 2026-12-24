package client

import (
	"errors"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

const (
	SuccessCode        = 200
	PartialSuccessCode = 204
	RedirectCode       = 300
)

var (
	// ErrSessionClosed is returned by every request issued on a session that is not open.
	ErrSessionClosed = errors.New("session is closed")
	// ErrPoolClosed is returned when a session is requested from a closed pool.
	ErrPoolClosed = errors.New("session pool is closed")
	// ErrPoolTimeout is returned when no session of the pool became available in time.
	ErrPoolTimeout = errors.New("timeout to get a session from the pool")
)

// StatusError is a request that reached IGinX and was answered with a failure status.
// The session is still usable afterwards, unlike when its connection failed.
type StatusError struct {
	Code    int32
	Message string
}

func (e *StatusError) Error() string {
	return "error occurs: " + e.Message
}

func verifyStatus(status *rpc.Status) error {
	if status == nil {
		return errors.New("resp has no status")
	}
	if status.Code != SuccessCode && status.Code != PartialSuccessCode {
		return &StatusError{Code: status.Code, Message: status.GetMessage()}
	}
	return nil
}
