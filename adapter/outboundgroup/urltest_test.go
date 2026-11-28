package outboundgroup

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/singledo"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/stretchr/testify/require"
)

type urlTestProxy struct {
	C.Proxy
	name    string
	alive   bool
	history []C.DelayHistory
}

func (p *urlTestProxy) Name() string { return p.name }

func (p *urlTestProxy) AliveForTestUrl(string) bool { return p.alive }

func (p *urlTestProxy) LastDelayForTestUrl(string) uint16 {
	if len(p.history) == 0 {
		return ^uint16(0)
	}
	return p.history[len(p.history)-1].Delay
}

func (p *urlTestProxy) ExtraDelayHistories() map[string]C.ProxyState {
	return map[string]C.ProxyState{"probe": {Alive: p.alive, History: append([]C.DelayHistory(nil), p.history...)}}
}

func (p *urlTestProxy) addSample(delay uint16) {
	sampleTime := time.Now()
	if len(p.history) > 0 {
		sampleTime = p.history[len(p.history)-1].Time.Add(time.Millisecond)
	}
	p.history = append(p.history, C.DelayHistory{Time: sampleTime, Delay: delay})
	if len(p.history) > defaultHistoryWindow {
		p.history = p.history[len(p.history)-defaultHistoryWindow:]
	}
	p.alive = delay > 0
}

const defaultHistoryWindow = 10

type urlTestProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
}

func (p *urlTestProvider) Name() string               { return "test" }
func (p *urlTestProvider) Version() uint32            { return 1 }
func (p *urlTestProvider) Proxies() []C.Proxy         { return p.proxies }
func (p *urlTestProvider) Touch()                     {}
func (p *urlTestProvider) VehicleType() P.VehicleType { return P.Inline }

func newTestURLTest(proxies ...C.Proxy) *URLTest {
	return &URLTest{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:          "test",
			Type:          C.URLTest,
			EmptyFallback: proxies[0],
			Providers:     []P.ProxyProvider{&urlTestProvider{proxies: proxies}},
		}),
		testUrl:    "probe",
		fastSingle: singledo.NewSingle[C.Proxy](time.Second * 10),
	}
}

func TestScoreURLTestProxyUsesMedianAndFailureRate(t *testing.T) {
	base := time.Now()
	proxy := &urlTestProxy{name: "p", alive: true}
	for i, delay := range []uint16{100, 105, 900, 100, 105} {
		proxy.history = append(proxy.history, C.DelayHistory{Time: base.Add(time.Duration(i) * time.Second), Delay: delay})
	}
	score := scoreURLTestProxy(proxy, "probe")
	require.Equal(t, uint16(105), score.delay)
	require.Equal(t, 100, score.successRate)
	require.Equal(t, 5, score.samples)

	proxy.history[2].Delay = 0
	score = scoreURLTestProxy(proxy, "probe")
	require.Equal(t, uint16(102), score.delay)
	require.Equal(t, 80, score.successRate)
	require.Greater(t, urlTestScoreValue(score), 100)
}

func TestURLTestDoesNotSwitchOnOneLatencySpike(t *testing.T) {
	current := &urlTestProxy{name: "current", alive: true}
	challenger := &urlTestProxy{name: "challenger", alive: true}
	for _, delay := range []uint16{100, 100, 100, 100, 1000} {
		current.addSample(delay)
	}
	for i := 0; i < 5; i++ {
		challenger.addSample(110)
	}

	group := newTestURLTest(current, challenger)
	group.fastNode = current
	group.fastSingle.Reset()
	require.Same(t, current, group.fast(false))
}

func TestURLTestRequiresRepeatedImprovementBeforeSwitch(t *testing.T) {
	current := &urlTestProxy{name: "current", alive: true}
	challenger := &urlTestProxy{name: "challenger", alive: true}
	for i := 0; i < 5; i++ {
		current.addSample(200)
		challenger.addSample(100)
	}

	group := newTestURLTest(current, challenger)
	group.fastNode = current
	group.fastSingle.Reset()
	require.Same(t, current, group.fast(false), "first better result must not switch")

	challenger.addSample(100)
	group.fastSingle.Reset()
	require.Same(t, challenger, group.fast(false), "second consecutive better result switches")
}

func TestURLTestImmediatelyLeavesFailedCurrentProxy(t *testing.T) {
	current := &urlTestProxy{name: "current"}
	challenger := &urlTestProxy{name: "challenger", alive: true}
	challenger.addSample(100)

	group := newTestURLTest(current, challenger)
	group.fastNode = current
	group.fastSingle.Reset()
	require.Same(t, challenger, group.fast(false))
}

func TestURLTestReliabilityCanOutweighSmallLatencyAdvantage(t *testing.T) {
	stable := &urlTestProxy{name: "stable", alive: true}
	flaky := &urlTestProxy{name: "flaky", alive: true}
	for _, delay := range []uint16{105, 105, 105, 105, 105} {
		stable.addSample(delay)
	}
	for _, delay := range []uint16{0, 0, 100, 100, 100} {
		flaky.history = append(flaky.history, C.DelayHistory{Time: time.Now(), Delay: delay})
	}
	flaky.alive = true

	stableScore := scoreURLTestProxy(stable, "probe")
	flakyScore := scoreURLTestProxy(flaky, "probe")
	require.False(t, urlTestScoreBetter(flakyScore, stableScore, 0))
}

func TestURLTestScoreBetterHonorsTolerance(t *testing.T) {
	fast := urlTestScore{delay: 90, successRate: 100, samples: 5}
	slow := urlTestScore{delay: 100, successRate: 100, samples: 5}
	require.False(t, urlTestScoreBetter(fast, slow, 10))
	require.True(t, urlTestScoreBetter(fast, slow, 9))
}
