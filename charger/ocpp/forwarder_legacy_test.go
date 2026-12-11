package ocpp

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFlattenLegacyRules(t *testing.T) {
	var stored []LegacyForwarderRule
	require.NoError(t, json.Unmarshal([]byte(`[
		{"stationId":"EVB-1","upstreamUrl":"ws://billing","readOnly":true,"mirrors":[
			{"upstreamUrl":"ws://reporting","password":"secret","upstreamStationId":"x"}
		]},
		{"stationId":"EVB-2","upstreamUrl":"ws://other"}
	]`), &stored))

	rules, migrated := FlattenLegacyRules(stored)
	assert.True(t, migrated)
	require.Len(t, rules, 3)

	assert.Equal(t, ForwarderModeAuthorize, rules[0].EffectiveMode(), "readOnly keeps its meaning")
	assert.Equal(t, ForwarderRule{StationID: "EVB-1", UpstreamURL: "ws://reporting", UpstreamStationID: "x", Password: "secret", Mode: ForwarderModeReport}, rules[1])
	assert.Equal(t, ForwarderModeControl, rules[2].EffectiveMode())

	_, migrated = FlattenLegacyRules(stored[1:])
	assert.False(t, migrated)
}
