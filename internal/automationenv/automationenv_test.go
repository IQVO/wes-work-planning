package automationenv_test

import (
	"strings"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/automationenv"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

func env(kv map[string]string) func(string) string { return func(k string) string { return kv[k] } }

func TestLoad_DefaultIsOffAndNeedsNothing(t *testing.T) {
	s, err := automationenv.Load(env(nil), "localhost:9092")
	if err != nil || s.Mode != automation.ModeOff || s.Enabled() || s.Config.OpenWorkFactor != 0 {
		t.Fatalf("Load(empty) = %+v, %v; want off, factor 0, no error", s, err)
	}
}

func TestLoad_OffIgnoresGroupAndBrokers(t *testing.T) {
	if _, err := automationenv.Load(env(map[string]string{"AUTOMATION_CAPACITY_MODE": "off"}), ""); err != nil {
		t.Fatalf("off without brokers or group must boot: %v", err)
	}
}

func TestLoad_ObserveAndEnforceNeedAGroupAndBrokers(t *testing.T) {
	for _, mode := range []string{"observe", "enforce"} {
		_, err := automationenv.Load(env(map[string]string{"AUTOMATION_CAPACITY_MODE": mode}), "k:9092")
		if err == nil || !strings.Contains(err.Error(), "AUTOMATION_CAPACITY_CONSUMER_GROUP") {
			t.Errorf("%s without a group: err = %v, want one naming AUTOMATION_CAPACITY_CONSUMER_GROUP", mode, err)
		}
		_, err = automationenv.Load(env(map[string]string{"AUTOMATION_CAPACITY_MODE": mode, "AUTOMATION_CAPACITY_CONSUMER_GROUP": "g"}), " ")
		if err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
			t.Errorf("%s without brokers: err = %v, want one naming KAFKA_BROKERS", mode, err)
		}
		s, err := automationenv.Load(env(map[string]string{"AUTOMATION_CAPACITY_MODE": mode, "AUTOMATION_CAPACITY_CONSUMER_GROUP": "g", "AUTOMATION_OPEN_WORK_FACTOR": "2.5"}), "k:9092")
		if err != nil || !s.Enabled() || s.GroupID != "g" || s.Config.OpenWorkFactor != 2.5 || string(s.Mode) != mode {
			t.Errorf("%s = %+v, %v", mode, s, err)
		}
	}
}

func TestLoad_BadValuesNameTheVariable(t *testing.T) {
	_, err := automationenv.Load(env(map[string]string{"AUTOMATION_CAPACITY_MODE": "on"}), "k")
	if err == nil || !strings.Contains(err.Error(), "AUTOMATION_CAPACITY_MODE") {
		t.Errorf("bad mode: %v", err)
	}
	_, err = automationenv.Load(env(map[string]string{"AUTOMATION_OPEN_WORK_FACTOR": "-1"}), "k")
	if err == nil || !strings.Contains(err.Error(), "AUTOMATION_OPEN_WORK_FACTOR") {
		t.Errorf("bad factor (validated in every mode): %v", err)
	}
}

func TestLoadForRelease_NeedsNeitherGroupNorBrokers(t *testing.T) {
	s, err := automationenv.LoadForRelease(env(map[string]string{"AUTOMATION_CAPACITY_MODE": "enforce", "AUTOMATION_OPEN_WORK_FACTOR": "3"}))
	if err != nil || !s.Enabled() || s.Config.OpenWorkFactor != 3 {
		t.Fatalf("LoadForRelease = %+v, %v", s, err)
	}
	if _, err := automationenv.LoadForRelease(env(map[string]string{"AUTOMATION_CAPACITY_MODE": "bogus"})); err == nil {
		t.Fatal("a bad mode must fail in every binary")
	}
}
