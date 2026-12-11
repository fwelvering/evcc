package ocpp

// Reporting services (mode report): every Call of the charger is copied to them.
// They never answer the charger, never take part in relaying and cannot send
// commands: Calls from their upstream are answered with a CallError.
//
// Design: docs/agents/ocpp-forwarder.md

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/coder/websocket"
	"github.com/lorenzodonini/ocpp-go/ocppj"
)

// mirrorBacklog bounds the frames kept for a mirror that is offline; the oldest are dropped first
const mirrorBacklog = 1000

// ConnectionKey identifies the upstream station the rule reaches for a charger. An
// omitted station id means the charger's own.
func (r ForwarderRule) ConnectionKey(chargerID string) string {
	return strings.TrimRight(r.UpstreamURL, "/") + "|" + strings.TrimLeft(r.upstreamPath(chargerID), "/")
}

// mirrorStatus returns the state of a charger's reporting services in the order of the rules.
func mirrorStatus(chargerID string, rules []ForwarderRule) []ForwarderSessionStatus {
	mirrorsMu.Lock()
	defer mirrorsMu.Unlock()

	out := make([]ForwarderSessionStatus, 0, len(rules))
	for _, r := range rules {
		key := r.ConnectionKey(chargerID)

		st := ForwarderSessionStatus{
			ChargerID:         chargerID,
			UpstreamURL:       strings.TrimRight(r.UpstreamURL, "/"),
			UpstreamStationID: r.UpstreamStationID,
			Mode:              ForwarderModeReport,
		}

		if ms, ok := mirrorSessions[chargerID][key]; ok && ms.connected {
			st.UpstreamConnected = true
		} else if msg, ok := mirrorErrors[chargerID][key]; ok {
			st.Error = msg
		}

		stats := statsLocked(mirrorStatsKey(chargerID, key))
		if !stats.LastSent.IsZero() {
			lastSent := stats.LastSent
			st.LastSent = &lastSent
		}

		hours := stats.Hours
		if len(hours) > mirrorStatusHours {
			hours = hours[len(hours)-mirrorStatusHours:]
		}
		st.History = slices.Clone(hours)

		out = append(out, st)
	}

	return out
}

// mirrorFrame is a Call of the charger waiting to be written to a mirror.
type mirrorFrame struct {
	seq    uint64
	action string
	data   []byte
}

// superseded reports whether the frame carries state that the replay snapshot taken
// at snapshot already represents, so sending it again would repeat it or reorder it.
func (f mirrorFrame) superseded(snapshot uint64) bool {
	return f.seq <= snapshot && (f.action == "BootNotification" || f.action == "StatusNotification")
}

type mirrorSession struct {
	chargerID string
	rule      ForwarderRule
	out       chan mirrorFrame
	stop      chan struct{}
	done      chan struct{} // closed when the session's goroutine has ended
	connected bool          // guarded by mirrorsMu

	// only used by the session's goroutine
	retry *mirrorFrame // frame whose write failed, sent first after the next connect
}

var (
	mirrorsMu sync.Mutex

	// running mirrors per charger id, then mirror key
	mirrorSessions = make(map[string]map[string]*mirrorSession)

	// last connection failure per charger id and mirror key
	mirrorErrors = make(map[string]map[string]string)

	// last StatusNotification frame per charger id and connector, replayed on (re)connect
	lastStatus = make(map[string]map[int][]byte)

	// number of the last frame copied to the mirrors
	mirrorSeq uint64
)

// startMirrors aligns the reporting services of a charger with its current rules. Rule lookup and
// installation happen under the connection-state locks, so a disconnected charger gets
// none and reconciliations cannot overwrite each other.
func startMirrors(chargerID string) {
	sidecarsMu.Lock()
	connected := connectedChargers[chargerID]

	mirrorsMu.Lock()
	var rules []ForwarderRule
	if connected {
		rules = resolveReports(chargerID)
	}
	stale, fresh := syncMirrorsLocked(chargerID, rules)
	mirrorsMu.Unlock()
	sidecarsMu.Unlock()

	for _, ms := range stale {
		close(ms.stop)
	}
	for _, ms := range fresh {
		// the delays are read here, so a test may restore them once the caller returns
		bo := backoff.NewExponentialBackOff(
			backoff.WithInitialInterval(reconnectInitialDelay),
			backoff.WithMaxInterval(reconnectMaxDelay),
			backoff.WithMaxElapsedTime(0),
		)
		go ms.run(bo)
	}

	notifyUpdated()
}

// syncMirrorsLocked installs the sessions for the wanted rules. Caller holds mirrorsMu.
func syncMirrorsLocked(chargerID string, rules []ForwarderRule) (stale, fresh []*mirrorSession) {
	wanted := make(map[string]ForwarderRule, len(rules))
	for _, r := range rules {
		wanted[r.ConnectionKey(chargerID)] = r
	}

	running := mirrorSessions[chargerID]
	if running == nil {
		running = make(map[string]*mirrorSession)
		mirrorSessions[chargerID] = running
	}

	for key, ms := range running {
		if r, ok := wanted[key]; !ok || !r.sameConnection(ms.rule) {
			stale = append(stale, ms)
			delete(running, key)
		}
	}
	for key := range mirrorErrors[chargerID] {
		if _, ok := wanted[key]; !ok {
			delete(mirrorErrors[chargerID], key)
		}
	}

	for key, r := range wanted {
		if _, ok := running[key]; ok {
			continue
		}

		ms := &mirrorSession{
			chargerID: chargerID,
			rule:      r,
			out:       make(chan mirrorFrame, mirrorBacklog),
			stop:      make(chan struct{}),
			done:      make(chan struct{}),
		}
		running[key] = ms
		fresh = append(fresh, ms)
	}

	return stale, fresh
}

// stopMirrors closes all mirrors of a charger.
func stopMirrors(chargerID string) {
	mirrorsMu.Lock()
	running := mirrorSessions[chargerID]
	delete(mirrorSessions, chargerID)
	delete(mirrorErrors, chargerID)
	delete(lastStatus, chargerID)
	mirrorsMu.Unlock()

	for _, ms := range running {
		close(ms.stop)
	}

	if len(running) > 0 {
		notifyUpdated()
	}
}

// mirrorCall copies a Call of the charger to its mirrors.
func mirrorCall(chargerID, action string, frame []byte) {
	mirrorsMu.Lock()
	defer mirrorsMu.Unlock()

	mirrorSeq++

	if action == "StatusNotification" {
		if connector, ok := statusConnector(frame); ok {
			if lastStatus[chargerID] == nil {
				lastStatus[chargerID] = make(map[int][]byte)
			}
			lastStatus[chargerID][connector] = slices.Clone(frame)
		}
	}

	for _, ms := range mirrorSessions[chargerID] {
		ms.enqueue(mirrorFrame{seq: mirrorSeq, action: action, data: slices.Clone(frame)})
	}
}

// enqueue queues a frame, dropping the oldest when the backlog is full.
func (ms *mirrorSession) enqueue(frame mirrorFrame) {
	for {
		select {
		case ms.out <- frame:
			return
		default:
		}

		select {
		case <-ms.out:
		default:
		}
	}
}

func statusConnector(frame []byte) (int, bool) {
	var msg []json.RawMessage
	if json.Unmarshal(frame, &msg) != nil || len(msg) < 4 {
		return 0, false
	}

	var payload struct {
		ConnectorID int `json:"connectorId"`
	}
	if json.Unmarshal(msg[3], &payload) != nil {
		return 0, false
	}

	return payload.ConnectorID, true
}

// replayFrames are the frames a freshly connected mirror gets first: the charger's boot
// and its last status per connector, with fresh message ids since backends expect a
// boot before anything else. The returned number is the last frame the snapshot covers.
func (ms *mirrorSession) replayFrames() ([][]byte, uint64) {
	bootMu.Lock()
	boot := lastBoot[ms.chargerID]
	bootMu.Unlock()

	mirrorsMu.Lock()
	snapshot := mirrorSeq
	statuses := make([][]byte, 0, len(lastStatus[ms.chargerID]))
	for _, frame := range lastStatus[ms.chargerID] {
		statuses = append(statuses, frame)
	}
	mirrorsMu.Unlock()

	var frames [][]byte
	if boot != nil {
		if frame, err := withMessageID(boot, fmt.Sprintf("evcc-mirror-boot-%d", time.Now().UnixNano())); err == nil {
			frames = append(frames, frame)
		}
	}
	for i, status := range statuses {
		if frame, err := withMessageID(status, fmt.Sprintf("evcc-mirror-status-%d-%d", time.Now().UnixNano(), i)); err == nil {
			frames = append(frames, frame)
		}
	}

	return frames, snapshot
}

func (ms *mirrorSession) key() string {
	return ms.rule.ConnectionKey(ms.chargerID)
}

func (ms *mirrorSession) stopped() bool {
	select {
	case <-ms.stop:
		return true
	default:
		return false
	}
}

func (ms *mirrorSession) setState(connected bool, err error) {
	if ms.stopped() {
		return
	}

	mirrorsMu.Lock()
	if ms.connected && !connected {
		ms.recordDisconnectLocked(time.Now())
	}
	ms.connected = connected

	if mirrorErrors[ms.chargerID] == nil {
		mirrorErrors[ms.chargerID] = make(map[string]string)
	}
	if err != nil {
		mirrorErrors[ms.chargerID][ms.key()] = err.Error()
	} else {
		delete(mirrorErrors[ms.chargerID], ms.key())
	}
	mirrorsMu.Unlock()

	notifyUpdated()
}

// run keeps the mirror connected until it is stopped, redialling with backoff.
func (ms *mirrorSession) run(bo backoff.BackOff) {
	defer close(ms.done)

	for !ms.stopped() {
		start := time.Now()

		// an upstream that accepts and drops at once must not cause a tight re-dial loop
		if ms.serve() && time.Since(start) >= stableSessionDuration {
			bo.Reset()
		}

		select {
		case <-ms.stop:
			return
		case <-time.After(bo.NextBackOff()):
		}
	}
}

// serve runs one connection and reports whether it got connected.
func (ms *mirrorSession) serve() bool {
	conn, err := dialUpstream(ms.chargerID, ms.rule)
	if err != nil {
		forwarderLog.WARN.Printf("mirror %s: dial %s: %v", ms.chargerID, ms.rule.UpstreamURL, err)
		ms.setState(false, err)
		return false
	}
	conn.SetReadLimit(-1)

	if ms.stopped() {
		conn.CloseNow()
		return false
	}

	forwarderLog.INFO.Printf("mirror %s → %s (report)", ms.chargerID, strings.TrimRight(ms.rule.UpstreamURL, "/")+ms.rule.upstreamPath(ms.chargerID))

	defer flushMirrorStats()

	// send writes a frame and tears the connection down on failure
	send := func(frame []byte) bool {
		if err := writeFrame(conn, frame); err != nil {
			forwarderLog.DEBUG.Printf("mirror %s: write: %v", ms.chargerID, err)
			conn.CloseNow()
			ms.setState(false, err)
			return false
		}
		ms.record(frame, time.Now())
		return true
	}

	frames, snapshot := ms.replayFrames()
	for _, frame := range frames {
		if !send(frame) {
			return true
		}
	}

	if retry := ms.retry; retry != nil && !retry.superseded(snapshot) && !send(retry.data) {
		return true
	}
	ms.retry = nil

	ms.setState(true, nil)

	readErr := make(chan error, 1)
	go func() { readErr <- ms.rejectCalls(conn) }()

	for {
		select {
		case <-ms.stop:
			conn.Close(websocket.StatusNormalClosure, "")
			return true

		case err := <-readErr:
			forwarderLog.DEBUG.Printf("mirror %s: upstream disconnected: %v", ms.chargerID, err)
			conn.CloseNow()
			ms.setState(false, err)
			return true

		case frame := <-ms.out:
			if frame.superseded(snapshot) {
				continue
			}

			if !send(frame.data) {
				ms.retry = &frame
				return true
			}
		}
	}
}

func writeFrame(conn *websocket.Conn, frame []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, frame)
}

// rejectCalls reads from the mirror's upstream until it fails. Calls are answered with a
// CallError, results and errors are discarded: the service only listens.
func (ms *mirrorSession) rejectCalls(conn *websocket.Conn) error {
	for {
		_, msg, err := conn.Read(context.Background())
		if err != nil {
			return err
		}

		msgType, msgID, _, err := parseOCPPFrame(msg)
		if err != nil || msgType != ocppj.CALL {
			continue
		}

		errFrame, _ := (&ocppj.CallError{
			MessageTypeId:    ocppj.CALL_ERROR,
			UniqueId:         msgID,
			ErrorCode:        ocppj.SecurityError,
			ErrorDescription: "Reporting service: commands are not accepted",
		}).MarshalJSON()
		_ = writeFrame(conn, errFrame)
	}
}
