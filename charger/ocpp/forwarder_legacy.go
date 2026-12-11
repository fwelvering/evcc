package ocpp

// LegacyForwarderRule is a rule as stored while read-only mirrors were nested in it.
type LegacyForwarderRule struct {
	ForwarderRule
	Mirrors []ForwarderRule `json:"mirrors,omitempty"`
}

// FlattenLegacyRules turns the nested mirrors of stored rules into reporting rules of their
// station and reports whether there were any.
func FlattenLegacyRules(stored []LegacyForwarderRule) (rules []ForwarderRule, migrated bool) {
	for _, l := range stored {
		rules = append(rules, l.ForwarderRule)

		for _, m := range l.Mirrors {
			m.StationID = l.StationID
			m.Mode = ForwarderModeReport
			rules = append(rules, m)
			migrated = true
		}
	}

	return rules, migrated
}
