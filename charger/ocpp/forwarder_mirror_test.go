package ocpp

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lorenzodonini/ocpp-go/ocppj"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stopMirrorsAndWait stops the mirrors of a charger and waits for their goroutines, so they
// are gone before a test restores the package settings they read
func stopMirrorsAndWait(id string) {
	mirrorsMu.Lock()
	running := slices.Collect(maps.Values(mirrorSessions[id]))
	mirrorsMu.Unlock()

	stopMirrors(id)

	for _, ms := range running {
		<-ms.done
	}
}

// setMirrorRules installs a main upstream and the given reporting services for the charger and reconciles them
func setMirrorRules(t *testing.T, id string, reports ...ForwarderRule) {
	t.Helper()

	rules := []ForwarderRule{{StationID: id, UpstreamURL: "ws://main.invalid"}}
	for _, r := range reports {
		r.StationID = id
		r.Mode = ForwarderModeReport
		rules = append(rules, r)
	}

	forwarderMu.Lock()
	forwarderRules = rules
	forwarderMu.Unlock()

	startMirrors(id)
}

const testMeterFrame = `[2,"m-1","MeterValues",{"connectorId":1,"meterValue":[]}]`

func TestMirrorReceivesCopyAndRejectsCalls(t *testing.T) {
	const id = "mirror-copy-test"

	frames := make(chan []byte, 16)

	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"ocpp1.6"}})
		if err != nil {
			return
		}
		defer c.CloseNow()

		_ = c.Write(r.Context(), websocket.MessageText, []byte(`[2,"srv-1","TriggerMessage",{"requestedMessage":"Heartbeat"}]`))

		for {
			_, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			frames <- data
		}
	}))
	srv.Start()

	cleanup := forwarderTestSetup(t, id)
	defer cleanup()

	setMirrorRules(t, id, ForwarderRule{UpstreamURL: "ws" + strings.TrimPrefix(srv.URL, "http")})
	defer stopMirrorsAndWait(id)

	mirrorCall(id, "MeterValues", []byte(testMeterFrame))

	var boot, meter, rejected bool
	deadline := time.After(5 * time.Second)
	for !(boot && meter && rejected) {
		select {
		case data := <-frames:
			msgType, msgID, action, err := parseOCPPFrame(data)
			require.NoError(t, err)

			switch {
			case msgType == ocppj.CALL && action == "BootNotification":
				boot = true
			case msgType == ocppj.CALL && action == "MeterValues":
				meter = true
			case msgType == ocppj.CALL_ERROR && msgID == "srv-1":
				rejected = true
			}
		case <-deadline:
			t.Fatalf("timeout: boot=%v meter=%v rejected=%v", boot, meter, rejected)
		}
	}
}

func TestMirrorReconcile(t *testing.T) {
	const id = "mirror-reconcile-test"

	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"ocpp1.6"}})
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			if _, _, err := c.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	srv.Start()

	cleanup := forwarderTestSetup(t, id)
	defer cleanup()

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	a := ForwarderRule{UpstreamURL: url + "/a"}
	b := ForwarderRule{UpstreamURL: url + "/b"}

	setMirrorRules(t, id, a, b)
	defer stopMirrorsAndWait(id)

	count := func() int {
		mirrorsMu.Lock()
		defer mirrorsMu.Unlock()
		return len(mirrorSessions[id])
	}
	assert.Equal(t, 2, count())

	setMirrorRules(t, id, b)
	assert.Equal(t, 1, count())

	setMirrorRules(t, id)
	assert.Equal(t, 0, count())
}

func TestMirrorStatusConnector(t *testing.T) {
	connector, ok := statusConnector([]byte(`[2,"s-1","StatusNotification",{"connectorId":2,"status":"Available"}]`))
	assert.True(t, ok)
	assert.Equal(t, 2, connector)

	_, ok = statusConnector([]byte(`{}`))
	assert.False(t, ok)
}

func TestForwarderRedacted(t *testing.T) {
	rule := ForwarderRule{StationID: "s", UpstreamURL: "ws://a", Password: "secret", CaCert: "pem"}

	redacted := rule.Redacted()
	assert.NotEqual(t, "secret", redacted.Password)
	assert.NotEqual(t, "pem", redacted.CaCert)
	assert.Equal(t, "secret", rule.Password, "original must stay untouched")
}

func TestForwarderEffectiveMode(t *testing.T) {
	for _, tc := range []struct {
		rule ForwarderRule
		mode ForwarderMode
	}{
		{ForwarderRule{}, ForwarderModeControl},
		{ForwarderRule{ReadOnly: true}, ForwarderModeAuthorize},
		{ForwarderRule{Mode: ForwarderModeReport}, ForwarderModeReport},
		{ForwarderRule{Mode: ForwarderModeAuthorize}, ForwarderModeAuthorize},
		{ForwarderRule{Mode: ForwarderModeControl, ReadOnly: true}, ForwarderModeControl},
		{ForwarderRule{Mode: "bogus"}, ForwarderModeReport},
	} {
		assert.Equal(t, tc.mode, tc.rule.EffectiveMode(), "%+v", tc.rule)
	}

	assert.True(t, ForwarderRule{Mode: ForwarderModeReport}.Valid())
	assert.True(t, ForwarderRule{}.Valid())
	assert.False(t, ForwarderRule{Mode: "bogus"}.Valid())
}

type memMirrorStats struct {
	data map[string]mirrorStats
}

func (m *memMirrorStats) load() (map[string]mirrorStats, error) { return m.data, nil }
func (m *memMirrorStats) save(d map[string]mirrorStats) error {
	m.data = d
	return nil
}

func init() {
	mirrorStatsBackend = &memMirrorStats{}
}

func TestMeterEnergyWh(t *testing.T) {
	wh, ok := meterEnergyWh([]byte(`[2,"m","MeterValues",{"meterValue":[{"sampledValue":[{"value":"7.5","measurand":"Current.Import"},{"value":"15440.5","measurand":"Energy.Active.Import.Register","unit":"kWh"}]}]}]`))
	assert.True(t, ok)
	assert.InDelta(t, 15440500, wh, 1e-6)

	wh, ok = meterEnergyWh([]byte(`[2,"m","MeterValues",{"meterValue":[{"sampledValue":[{"value":"1200"}]}]}]`))
	assert.True(t, ok, "no measurand means the energy register")
	assert.Equal(t, 1200.0, wh)

	_, ok = meterEnergyWh([]byte(`[2,"m","MeterValues",{"meterValue":[{"sampledValue":[{"value":"5","phase":"L1","measurand":"Energy.Active.Import.Register"}]}]}]`))
	assert.False(t, ok, "per phase values are not the register")

	_, ok = meterEnergyWh([]byte(`[2,"m","MeterValues",{"meterValue":[{"sampledValue":[{"value":"NaN"}]}]}]`))
	assert.False(t, ok)
}

func TestMirrorRecord(t *testing.T) {
	ms := &mirrorSession{chargerID: "stats-test", rule: ForwarderRule{UpstreamURL: "ws://x"}}
	meter := func(wh string) []byte {
		return []byte(`[2,"m","MeterValues",{"meterValue":[{"sampledValue":[{"value":"` + wh + `"}]}]}]`)
	}

	now := time.Date(2026, 10, 15, 10, 5, 0, 0, time.UTC)
	ms.record(meter("1000"), now)
	ms.record(meter("1500"), now.Add(time.Minute))
	ms.record([]byte(`[2,"s","StatusNotification",{"connectorId":1}]`), now.Add(2*time.Minute))
	ms.record(meter("2000"), now.Add(time.Hour))
	ms.record(meter("10"), now.Add(time.Hour+time.Minute))

	mirrorsMu.Lock()
	defer mirrorsMu.Unlock()

	st := statsLocked(mirrorStatsKey("stats-test", ms.key()))
	require.Len(t, st.Hours, 2)

	assert.Equal(t, 3, st.Hours[0].Messages)
	assert.Equal(t, 2, st.Hours[0].MeterValues)
	assert.Equal(t, 500.0, st.Hours[0].EnergyWh, "the first sample has nothing to step from")

	assert.Equal(t, 2, st.Hours[1].Messages)
	assert.Equal(t, 500.0, st.Hours[1].EnergyWh, "a register reset adds no energy")
	assert.Equal(t, 10.0, st.LastWh)
}

func TestMirrorNotStartedForDisconnectedCharger(t *testing.T) {
	const id = "mirror-disconnected-test"

	forwarderMu.Lock()
	forwarderRules = []ForwarderRule{{StationID: id, UpstreamURL: "ws://copy.invalid", Mode: ForwarderModeReport}}
	forwarderMu.Unlock()
	defer func() {
		forwarderMu.Lock()
		forwarderRules = nil
		forwarderMu.Unlock()
	}()

	startMirrors(id)

	mirrorsMu.Lock()
	defer mirrorsMu.Unlock()
	assert.Empty(t, mirrorSessions[id])
}

func TestForwarderServices(t *testing.T) {
	rules := []ForwarderRule{
		{StationID: "EVB-1", UpstreamURL: "wss://main.example.com/", Mode: ForwarderModeAuthorize},
		{StationID: "EVB-1", UpstreamURL: "wss://main.example.com", UpstreamStationID: "EVB-1", Mode: ForwarderModeReport}, // the main connection under its effective id
		{StationID: "EVB-1", UpstreamURL: "wss://copy.example.com", Mode: ForwarderModeReport},
		{StationID: "EVB-1", UpstreamURL: "wss://copy.example.com/", UpstreamStationID: "EVB-1", Mode: ForwarderModeReport}, // the same station as the previous one
		{StationID: "EVB-1", UpstreamURL: "wss://copy.example.com", UpstreamStationID: "other", Mode: ForwarderModeReport},
		{StationID: "EVB-1", Mode: ForwarderModeReport}, // no URL
		{StationID: "EVB-1", UpstreamURL: "wss://second.example.com"},
		{StationID: "*", UpstreamURL: "wss://wildcard.example.com", Mode: ForwarderModeReport},
	}

	main, ok, reports := services(rules, "EVB-1")
	require.True(t, ok)
	assert.Equal(t, "wss://main.example.com/", main.UpstreamURL, "the first rule above reporting is the main upstream")
	require.Len(t, reports, 2)
	assert.Equal(t, "wss://copy.example.com", reports[0].UpstreamURL)
	assert.Equal(t, "other", reports[1].UpstreamStationID)

	_, ok, reports = services(rules, "EVB-2")
	assert.False(t, ok, "the wildcard only reports")
	require.Len(t, reports, 1)
	assert.Equal(t, "wss://wildcard.example.com", reports[0].UpstreamURL)

	_, ok, reports = services([]ForwarderRule{{StationID: "EVB-1", UpstreamURL: "wss://a", Mode: ForwarderModeReport}}, "EVB-1")
	assert.False(t, ok, "reporting services alone have no main upstream")
	assert.Len(t, reports, 1)
}

func TestForwarderStatusFlat(t *testing.T) {
	const id = "status-flat-test"

	forwarderMu.Lock()
	forwarderRules = []ForwarderRule{
		{StationID: id, UpstreamURL: "wss://billing.example.com/", ReadOnly: true},
		{StationID: id, UpstreamURL: "wss://reporting.example.com", Mode: ForwarderModeReport},
	}
	forwarderMu.Unlock()
	defer func() {
		forwarderMu.Lock()
		forwarderRules = nil
		forwarderMu.Unlock()
	}()

	status := GetForwarderStatus()
	require.Len(t, status, 2)

	assert.Equal(t, ForwarderSessionStatus{ChargerID: id, UpstreamURL: "wss://billing.example.com", Mode: ForwarderModeAuthorize}, status[0])
	assert.Equal(t, ForwarderSessionStatus{ChargerID: id, UpstreamURL: "wss://reporting.example.com", Mode: ForwarderModeReport}, status[1])
}

func TestMirrorFrameSuperseded(t *testing.T) {
	status := mirrorFrame{seq: 5, action: "StatusNotification"}
	assert.True(t, status.superseded(5), "covered by the snapshot")
	assert.True(t, status.superseded(9))
	assert.False(t, status.superseded(4), "newer than the snapshot")

	meter := mirrorFrame{seq: 3, action: "MeterValues"}
	assert.False(t, meter.superseded(9), "samples are never replayed")
}

type failingMirrorStats struct {
	loadErr error
	saveErr error
	saved   int
}

func (f *failingMirrorStats) load() (map[string]mirrorStats, error) { return nil, f.loadErr }
func (f *failingMirrorStats) save(map[string]mirrorStats) error {
	f.saved++
	return f.saveErr
}

func useMirrorStats(t *testing.T, backend mirrorStatsStore) {
	t.Helper()

	previous := mirrorStatsBackend

	mirrorsMu.Lock()
	mirrorStatsBackend = backend
	mirrorStatsData = make(map[string]*mirrorStats)
	mirrorStatsLoaded, mirrorStatsDirty, mirrorStatsReadOnly = false, false, false
	mirrorsMu.Unlock()

	t.Cleanup(func() {
		mirrorsMu.Lock()
		mirrorStatsBackend = previous
		mirrorStatsData = make(map[string]*mirrorStats)
		mirrorStatsLoaded, mirrorStatsDirty, mirrorStatsReadOnly = false, false, false
		mirrorsMu.Unlock()
	})
}

func TestMirrorStatsFailedSaveStaysDirty(t *testing.T) {
	backend := &failingMirrorStats{saveErr: assert.AnError}
	useMirrorStats(t, backend)

	ms := &mirrorSession{chargerID: "stats-save-test", rule: ForwarderRule{UpstreamURL: "ws://x"}}
	ms.record([]byte(`[2,"s","StatusNotification",{"connectorId":1}]`), time.Now())

	flushMirrorStats()
	assert.Equal(t, 1, backend.saved)

	backend.saveErr = nil
	flushMirrorStats()
	assert.Equal(t, 2, backend.saved, "the failed save is retried")

	flushMirrorStats()
	assert.Equal(t, 2, backend.saved, "nothing left to save")
}

func TestMirrorStatsUnreadableStoreIsNotOverwritten(t *testing.T) {
	backend := &failingMirrorStats{loadErr: assert.AnError}
	useMirrorStats(t, backend)

	ms := &mirrorSession{chargerID: "stats-corrupt-test", rule: ForwarderRule{UpstreamURL: "ws://x"}}
	ms.record([]byte(`[2,"s","StatusNotification",{"connectorId":1}]`), time.Now())

	flushMirrorStats()
	assert.Zero(t, backend.saved)
}

func TestMirrorStatsKeepLastSent(t *testing.T) {
	useMirrorStats(t, &memMirrorStats{})

	rule := ForwarderRule{UpstreamURL: "ws://x"}
	ms := &mirrorSession{chargerID: "stats-lastsent-test", rule: rule}
	at := time.Date(2026, 10, 15, 10, 5, 0, 0, time.UTC)
	ms.record([]byte(`[2,"s","StatusNotification",{"connectorId":1}]`), at)

	status := mirrorStatus("stats-lastsent-test", []ForwarderRule{rule})
	require.Len(t, status, 1)
	require.NotNil(t, status[0].LastSent, "without a running session")
	assert.True(t, status[0].LastSent.Equal(at))
}

func TestPruneMirrorStats(t *testing.T) {
	const id = "stats-prune-test"
	useMirrorStats(t, &memMirrorStats{})

	kept := ForwarderRule{StationID: id, UpstreamURL: "ws://kept", Mode: ForwarderModeReport}
	removed := ForwarderRule{StationID: id, UpstreamURL: "ws://removed", Mode: ForwarderModeReport}

	for _, r := range []ForwarderRule{kept, removed} {
		ms := &mirrorSession{chargerID: id, rule: r}
		ms.record([]byte(`[2,"s","StatusNotification",{"connectorId":1}]`), time.Now())
	}

	forwarderMu.Lock()
	forwarderRules = []ForwarderRule{{StationID: id, UpstreamURL: "ws://main.invalid"}, kept}
	forwarderMu.Unlock()
	defer func() {
		forwarderMu.Lock()
		forwarderRules = nil
		forwarderMu.Unlock()
	}()

	pruneMirrorStats()

	mirrorsMu.Lock()
	defer mirrorsMu.Unlock()
	assert.Contains(t, mirrorStatsData, mirrorStatsKey(id, kept.ConnectionKey(id)))
	assert.NotContains(t, mirrorStatsData, mirrorStatsKey(id, removed.ConnectionKey(id)))
}

func TestMirrorBacksOffOnInstantDrop(t *testing.T) {
	const id = "mirror-instant-drop-test"

	var conns atomic.Int32

	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"ocpp1.6"}})
		if err != nil {
			return
		}
		conns.Add(1)
		c.CloseNow()
	}))
	srv.Start()

	cleanup := forwarderTestSetup(t, id)
	defer cleanup()

	setMirrorRules(t, id, ForwarderRule{UpstreamURL: "ws" + strings.TrimPrefix(srv.URL, "http")})
	defer stopMirrorsAndWait(id)

	// a backoff that resets on every connect would re-dial about every 10ms
	time.Sleep(time.Second)

	assert.GreaterOrEqual(t, conns.Load(), int32(2))
	assert.Less(t, conns.Load(), int32(30))
}
