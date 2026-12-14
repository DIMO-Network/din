package main

import (
	"testing"
	"time"

	"github.com/DIMO-Network/din/internal/config"
)

// maintConfig must copy every maintenance-tuning field from settings — in
// particular ConsumerStaleness (LAKE_CONSUMER_STALENESS), which was previously
// dropped, silently pinning the consumer-protection floor to its 1h default
// and making it impossible to widen the window for a lagging dq (SR-2).
func TestMaintConfigFromSettings(t *testing.T) {
	s := config.Settings{
		LakeMaintInterval:     5 * time.Minute,
		LakeSnapshotKeep:      48 * time.Hour,
		LakeConsumerStaleness: 2 * time.Hour,
	}
	got := maintConfig(s)
	if got.Interval != s.LakeMaintInterval {
		t.Errorf("Interval = %v, want %v", got.Interval, s.LakeMaintInterval)
	}
	if got.SnapshotKeep != s.LakeSnapshotKeep {
		t.Errorf("SnapshotKeep = %v, want %v", got.SnapshotKeep, s.LakeSnapshotKeep)
	}
	if got.ConsumerStaleness != s.LakeConsumerStaleness {
		t.Errorf("ConsumerStaleness = %v, want %v", got.ConsumerStaleness, s.LakeConsumerStaleness)
	}
}

func TestEraseConfigFromSettings(t *testing.T) {
	s := config.Settings{EraseInterval: 45 * time.Second, EraseSettle: 20 * time.Minute, LakeSnapshotKeep: 72 * time.Hour}
	got := eraseConfig(s)
	if got.Interval != s.EraseInterval || got.Settle != s.EraseSettle || got.SnapshotRetention != s.LakeSnapshotKeep {
		t.Errorf("eraseConfig = %+v, want interval %v settle %v retention %v", got, s.EraseInterval, s.EraseSettle, s.LakeSnapshotKeep)
	}
}

func TestCheckEraseNATS(t *testing.T) {
	if err := checkEraseNATS(config.Settings{EraseDirectoryURL: "https://d.example", NATSMode: "embedded"}); err == nil {
		t.Error("embedded NATS with the eraser on must be refused")
	}
	if err := checkEraseNATS(config.Settings{EraseDirectoryURL: "https://d.example", NATSMode: "external"}); err != nil {
		t.Errorf("external NATS refused: %v", err)
	}
	if err := checkEraseNATS(config.Settings{NATSMode: "embedded"}); err != nil {
		t.Errorf("eraser off must not constrain NATS: %v", err)
	}
}
