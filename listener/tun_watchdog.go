package listener

import (
	"runtime"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/power"
	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/sing_tun"
	"github.com/metacubex/mihomo/log"
)

const (
	tunWatchdogInterval         = 5 * time.Second
	tunWatchdogFailureThreshold = 2
)

var tunWatchdog struct {
	sync.Mutex
	stop       chan struct{}
	unregister func()
}

func isResumeEvent(event power.Type) bool {
	return event == power.RESUME || event == power.RESUMEAUTOMATIC
}

func shouldRecoverTun(failures int) bool {
	return failures >= tunWatchdogFailureThreshold
}

func nextTunWatchdogFailure(failures int, healthErr error) (int, bool) {
	if healthErr == nil {
		return 0, false
	}
	failures++
	return failures, shouldRecoverTun(failures)
}

func stopTunWatchdog() {
	tunWatchdog.Lock()
	defer tunWatchdog.Unlock()
	if tunWatchdog.stop != nil {
		close(tunWatchdog.stop)
		tunWatchdog.stop = nil
	}
	if tunWatchdog.unregister != nil {
		tunWatchdog.unregister()
		tunWatchdog.unregister = nil
	}
}

func startTunWatchdog(lister *sing_tun.Listener, config LC.Tun, tunnel C.Tunnel) {
	if runtime.GOOS != "windows" {
		return
	}
	stopTunWatchdog()

	stop := make(chan struct{})
	wakeEvents := make(chan power.Type, 1)
	unregister, err := power.NewEventListener(func(event power.Type) {
		if !isResumeEvent(event) {
			return
		}
		select {
		case wakeEvents <- event:
		default:
		}
	})
	if err != nil {
		log.Warnln("[TUN] cannot register Windows resume notification: %s", err)
		unregister = nil
	}

	tunWatchdog.Lock()
	tunWatchdog.stop = stop
	tunWatchdog.unregister = unregister
	tunWatchdog.Unlock()

	go runTunWatchdog(stop, wakeEvents, lister, config, tunnel)
}

func runTunWatchdog(stop <-chan struct{}, wakeEvents <-chan power.Type, lister *sing_tun.Listener, config LC.Tun, tunnel C.Tunnel) {
	ticker := time.NewTicker(tunWatchdogInterval)
	defer ticker.Stop()
	failures := 0
	for {
		reason := "periodic check"
		select {
		case <-stop:
			return
		case event := <-wakeEvents:
			reason = event.String()
		case <-ticker.C:
		}

		healthErr := lister.HealthCheck()
		if healthErr != nil {
			failures, shouldRecover := nextTunWatchdogFailure(failures, healthErr)
			if failures == 1 {
				log.Warnln("[TUN] Windows adapter health check failed after %s: %s", reason, healthErr)
			}
			if !shouldRecover {
				continue
			}

			log.Warnln("[TUN] adapter is still unavailable; recreating TUN")
			next, active, restartErr := restartTunFromWatchdog(stop, lister, config, tunnel)
			if !active {
				return
			}
			if restartErr != nil {
				log.Errorln("[TUN] watchdog could not recreate TUN: %s", restartErr)
				failures = 0
				continue
			}
			lister = next
			failures = 0
			log.Infoln("[TUN] watchdog recreated the Windows TUN adapter")
			continue
		}

		if failures > 0 {
			log.Infoln("[TUN] Windows adapter is healthy again")
		}
		failures = 0
	}
}

func restartTunFromWatchdog(stop <-chan struct{}, expected *sing_tun.Listener, config LC.Tun, tunnel C.Tunnel) (*sing_tun.Listener, bool, error) {
	tunMux.Lock()
	defer tunMux.Unlock()
	select {
	case <-stop:
		return nil, false, nil
	default:
	}

	if tunLister != expected {
		if tunLister != nil || !LastTunConf.Equal(config) {
			return nil, false, nil
		}
	} else {
		closeTunListener()
	}

	next, err := sing_tun.New(config, tunnel)
	if err != nil {
		return expected, true, err
	}
	tunLister = next
	return next, true, nil
}
