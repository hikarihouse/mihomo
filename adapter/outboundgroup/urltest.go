package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type URLTestOption struct {
	Tolerance uint16 `group:"tolerance,omitempty"`
}

type URLTest struct {
	*GroupBase
	selected       string
	testUrl        string
	expectedStatus string
	tolerance      uint16
	disableUDP     bool
	fastNode       C.Proxy
	fastSingle     *singledo.Single[C.Proxy]
	challengerName string
	challengerRuns int
	challengerAt   time.Time
}

const (
	urlTestHistoryWindow = 5
	urlTestStableRuns    = 2
)

type urlTestScore struct {
	delay       uint16
	successRate int
	samples     int
	lastSample  time.Time
}

func scoreURLTestProxy(proxy C.Proxy, url string) urlTestScore {
	state, ok := proxy.ExtraDelayHistories()[url]
	if !ok || len(state.History) == 0 {
		return urlTestScore{delay: proxy.LastDelayForTestUrl(url)}
	}

	history := state.History
	if len(history) > urlTestHistoryWindow {
		history = history[len(history)-urlTestHistoryWindow:]
	}
	score := urlTestScore{samples: len(history), lastSample: history[len(history)-1].Time}
	delays := make([]int, 0, len(history))
	for _, record := range history {
		if record.Delay == 0 {
			continue
		}
		delays = append(delays, int(record.Delay))
	}
	if len(delays) == 0 {
		score.delay = ^uint16(0)
		return score
	}
	score.successRate = len(delays) * 100 / score.samples
	sort.Ints(delays)
	middle := len(delays) / 2
	if len(delays)%2 == 0 {
		score.delay = uint16((delays[middle-1] + delays[middle]) / 2)
	} else {
		score.delay = uint16(delays[middle])
	}
	return score
}

func urlTestScoreValue(score urlTestScore) int {
	if score.samples == 0 {
		return int(score.delay)
	}
	// Penalize intermittent failures while using the median to ignore isolated
	// latency spikes. The penalty scales with latency and is capped at 100%.
	penaltyBase := int(score.delay)
	if penaltyBase < 100 {
		penaltyBase = 100
	}
	return int(score.delay) + penaltyBase*(100-score.successRate)/100
}

func urlTestScoreBetter(candidate, current urlTestScore, tolerance uint16) bool {
	return urlTestScoreValue(candidate)+int(tolerance) < urlTestScoreValue(current)
}

func (u *URLTest) Now() string {
	return u.fast(false).Name()
}

func (u *URLTest) Set(name string) error {
	var p C.Proxy
	for _, proxy := range u.GetProxies(false) {
		if proxy.Name() == name {
			p = proxy
			break
		}
	}
	if p == nil {
		return errors.New("proxy not exist")
	}
	u.ForceSet(name)
	return nil
}

func (u *URLTest) ForceSet(name string) {
	u.selected = name
	u.resetChallenger()
	u.fastSingle.Reset()
}

// DialContext implements C.ProxyAdapter
func (u *URLTest) DialContext(ctx context.Context, metadata *C.Metadata) (c C.Conn, err error) {
	proxy := u.fast(true)
	c, err = proxy.DialContext(ctx, metadata)
	if err == nil {
		c.AppendToChains(u)
	} else {
		u.onDialFailed(proxy.Type(), err, u.healthCheck)
	}

	if N.NeedHandshake(c) {
		c = callback.NewFirstWriteCallBackConn(c, func(err error) {
			if err == nil {
				u.onDialSuccess()
			} else {
				u.onDialFailed(proxy.Type(), err, u.healthCheck)
			}
		})
	}

	return c, err
}

// ListenPacketContext implements C.ProxyAdapter
func (u *URLTest) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	proxy := u.fast(true)
	pc, err := proxy.ListenPacketContext(ctx, metadata)
	if err == nil {
		pc.AppendToChains(u)
	} else {
		u.onDialFailed(proxy.Type(), err, u.healthCheck)
	}

	return pc, err
}

// Unwrap implements C.ProxyAdapter
func (u *URLTest) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	return u.fast(touch)
}

func (u *URLTest) healthCheck() {
	u.fastSingle.Reset()
	u.GroupBase.healthCheck()
	u.fastSingle.Reset()
}

func (u *URLTest) fast(touch bool) C.Proxy {
	elm, _, shared := u.fastSingle.Do(func() (C.Proxy, error) {
		proxies := u.GetProxies(touch)
		if u.selected != "" {
			for _, proxy := range proxies {
				if !proxy.AliveForTestUrl(u.testUrl) {
					continue
				}
				if proxy.Name() == u.selected {
					u.fastNode = proxy
					return proxy, nil
				}
			}
		}

		var fast C.Proxy
		var fastScore urlTestScore
		for _, proxy := range proxies {
			if !proxy.AliveForTestUrl(u.testUrl) {
				continue
			}
			score := scoreURLTestProxy(proxy, u.testUrl)
			if fast == nil || urlTestScoreBetter(score, fastScore, 0) {
				fast, fastScore = proxy, score
			}
		}
		if fast == nil {
			fast = proxies[0]
		}

		var currentNode C.Proxy
		if u.fastNode != nil {
			for _, proxy := range proxies {
				if proxy.Name() == u.fastNode.Name() {
					currentNode = proxy
					break
				}
			}
		}
		if currentNode == nil || !currentNode.AliveForTestUrl(u.testUrl) {
			u.fastNode = fast
			u.resetChallenger()
			return u.fastNode, nil
		}
		if fast.Name() == currentNode.Name() {
			u.fastNode = currentNode
			u.resetChallenger()
			return u.fastNode, nil
		}

		currentScore := scoreURLTestProxy(currentNode, u.testUrl)
		if !urlTestScoreBetter(fastScore, currentScore, u.tolerance) {
			u.resetChallenger()
			return u.fastNode, nil
		}

		if u.challengerName != fast.Name() {
			u.challengerName = fast.Name()
			u.challengerRuns = 0
			u.challengerAt = time.Time{}
		}
		if fastScore.lastSample.After(u.challengerAt) {
			u.challengerRuns++
			u.challengerAt = fastScore.lastSample
		}
		if u.challengerRuns >= urlTestStableRuns {
			u.fastNode = fast
			u.resetChallenger()
		}
		return u.fastNode, nil
	})
	if shared && touch { // a shared fastSingle.Do() may cause providers untouched, so we touch them again
		u.Touch()
	}

	return elm
}

func (u *URLTest) resetChallenger() {
	u.challengerName = ""
	u.challengerRuns = 0
	u.challengerAt = time.Time{}
}

// SupportUDP implements C.ProxyAdapter
func (u *URLTest) SupportUDP() bool {
	if u.disableUDP {
		return false
	}
	return u.fast(false).SupportUDP()
}

// IsL3Protocol implements C.ProxyAdapter
func (u *URLTest) IsL3Protocol(metadata *C.Metadata) bool {
	return u.fast(false).IsL3Protocol(metadata)
}

// MarshalJSON implements C.ProxyAdapter
func (u *URLTest) MarshalJSON() ([]byte, error) {
	all := []string{}
	for _, proxy := range u.GetProxies(false) {
		all = append(all, proxy.Name())
	}
	return json.Marshal(map[string]any{
		"type":           u.Type().String(),
		"now":            u.Now(),
		"all":            all,
		"testUrl":        u.testUrl,
		"expectedStatus": u.expectedStatus,
		"fixed":          u.selected,
		"hidden":         u.Hidden(),
		"icon":           u.Icon(),
		"emptyFallback":  u.EmptyFallback().Name(),
	})
}

func (u *URLTest) Providers() []P.ProxyProvider {
	return u.providers
}

func (u *URLTest) Proxies() []C.Proxy {
	return u.GetProxies(false)
}

func (u *URLTest) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	return u.GroupBase.URLTest(ctx, u.testUrl, expectedStatus)
}

func NewURLTest(option GroupCommonOption, urlTestOption URLTestOption, emptyFallback C.Proxy, providers []P.ProxyProvider) (*URLTest, error) {
	if emptyFallback == nil {
		return nil, errors.New("empty fallback proxy not exist")
	}
	urlTest := &URLTest{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           option.Name,
			Type:           C.URLTest,
			Hidden:         option.Hidden,
			Icon:           option.Icon,
			Filter:         option.Filter,
			ExcludeFilter:  option.ExcludeFilter,
			ExcludeType:    option.ExcludeType,
			TestTimeout:    option.TestTimeout,
			MaxFailedTimes: option.MaxFailedTimes,
			EmptyFallback:  emptyFallback,
			Providers:      providers,
		}),
		fastSingle:     singledo.NewSingle[C.Proxy](time.Second * 10),
		disableUDP:     option.DisableUDP,
		testUrl:        option.URL,
		expectedStatus: option.ExpectedStatus,
		tolerance:      urlTestOption.Tolerance,
	}

	return urlTest, nil
}
