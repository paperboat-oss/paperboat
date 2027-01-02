// Package ptytest gives tests a program that stops reading in the middle of its input.
package ptytest

import (
	"context"
	"errors"
	"os"
	"sync/atomic"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/pty"
)

// Half is a process that, once Next is set, takes only the first half of the next input longer than one byte.
type Half struct {
	*pty.Process
	Next *atomic.Bool
}

func (h Half) Write(data []byte) (int, error) { return h.WriteContext(context.Background(), data) }

func (h Half) WriteContext(ctx context.Context, data []byte) (int, error) {
	if len(data) < 2 || !h.Next.CompareAndSwap(true, false) {
		return h.Process.WriteContext(ctx, data)
	}
	n, err := h.Process.WriteContext(ctx, data[:len(data)/2])
	return n, errors.Join(err, os.ErrDeadlineExceeded)
}
