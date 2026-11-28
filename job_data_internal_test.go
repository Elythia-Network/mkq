package mkq

import "testing"

// countingData counts UnmarshalJobData calls.
type countingData struct {
	calls int
}

func (d *countingData) UnmarshalJobData([]byte) error {
	d.calls++
	return nil
}

// TestBuildJob_SkipsUnmarshalerForEmptyData pins that a missing or empty data
// field leaves Data at its zero value, the same as the json.Unmarshal path.
func TestBuildJob_SkipsUnmarshalerForEmptyData(t *testing.T) {
	for name, m := range map[string]map[string]string{
		"missing": {},
		"empty":   {"data": ""},
	} {
		t.Run(name, func(t *testing.T) {
			job, err := buildJob[countingData]("1", m)
			if err != nil {
				t.Fatal(err)
			}
			if job.Data.calls != 0 {
				t.Fatalf("UnmarshalJobData called %d times for %s data", job.Data.calls, name)
			}
		})
	}
	job, err := buildJob[countingData]("1", map[string]string{"data": "{}"})
	if err != nil {
		t.Fatal(err)
	}
	if job.Data.calls != 1 {
		t.Fatalf("UnmarshalJobData called %d times, want 1", job.Data.calls)
	}
}
