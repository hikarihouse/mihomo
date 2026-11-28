package listener

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/power"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/sing_tun"
	"github.com/stretchr/testify/require"
)

func TestTunWatchdogRequiresRepeatedFailures(t *testing.T) {
	failures, recover := nextTunWatchdogFailure(0, errors.New("adapter missing"))
	require.Equal(t, 1, failures)
	require.False(t, recover, "one transient route update must not restart TUN")

	failures, recover = nextTunWatchdogFailure(failures, errors.New("adapter still missing"))
	require.Equal(t, 2, failures)
	require.True(t, recover)

	failures, recover = nextTunWatchdogFailure(failures, nil)
	require.Zero(t, failures)
	require.False(t, recover, "a recovered interface resets the failure streak")
}

func TestTunWatchdogOnlyChecksAfterResume(t *testing.T) {
	require.False(t, isResumeEvent(power.SUSPEND))
	require.True(t, isResumeEvent(power.RESUME))
	require.True(t, isResumeEvent(power.RESUMEAUTOMATIC))
}

func TestTunWatchdogAccumulatesFailuresAcrossChecks(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("requires the Windows adapter health check")
	}

	// A listener with no adapter name fails HealthCheck without changing the
	// host network. A different active listener makes recovery exit before it
	// can recreate anything, just as when a reload replaces the old listener.
	expected := &sing_tun.Listener{}
	tunMux.Lock()
	previous := tunLister
	tunLister = &sing_tun.Listener{}
	tunMux.Unlock()

	stop := make(chan struct{})
	wakeEvents := make(chan power.Type, 2)
	done := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		<-done
		tunMux.Lock()
		tunLister = previous
		tunMux.Unlock()
	})
	go func() {
		defer close(done)
		runTunWatchdog(stop, wakeEvents, expected, LC.Tun{}, nil)
	}()
	wakeEvents <- power.RESUME
	wakeEvents <- power.RESUMEAUTOMATIC

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watchdog did not reach recovery after two failed checks")
	}
}
