//go:build linux || darwin

package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/machineguard"
	"github.com/paperboat-oss/paperboat/shared/safego"
)

// machineGuardPAC registers hostd's PAC with the machine guard over one long-lived connection (the guard drops it when the
// connection closes).
func machineGuardPAC() guardPAC {
	var mu sync.Mutex
	var client *machineguard.Client
	set := func(ctx context.Context, body string) error {
		mu.Lock()
		defer mu.Unlock()
		if client == nil {
			c, err := machineguard.Connect(ctx, "")
			if err != nil {
				return fmt.Errorf("%w: %w", ErrMachineGuardUnavailable, err)
			}
			client = c
		}
		err := client.SetLeasePAC(ctx, body)
		if err != nil || body == "" {
			err = errors.Join(err, client.Close())
			client = nil // the next call reconnects, and registers again on the new connection
		}
		return err
	}
	leave := func(ctx context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		if client == nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second) // the next hostd waits 10 s for the proxy's port
		defer cancel()
		_ = client.HandOverLeasePAC(ctx) // unheard, the guard takes this hostd for lost: browsers are refused until the next one registers
		err := client.Close()
		client = nil
		return err
	}
	pac := newGuardPAC(set, leave, 0)
	pac.watch = func(ctx context.Context) <-chan struct{} {
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		watcher, err := machineguard.Connect(dialCtx, "")
		if err != nil {
			return nil
		}
		gone := make(chan struct{})
		go func() {
			defer safego.Report()
			defer close(gone)
			watcher.WaitClosed(ctx)
		}()
		return gone
	}
	return pac
}
