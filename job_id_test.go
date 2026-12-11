package mkq

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
)

// jobIDCase is one row of testdata/job_ids.json: whether WithJobID
// accepts an id (mkq), and what BullMQ's Queue.add does with it
// (bullmq): "accepts", "refuses" (its own check), or "fails" (Redis
// rejects the script, because the id names a queue key of another
// type). tests/interop checks both columns against mkq and BullMQ.
type jobIDCase struct {
	ID     string `json:"id"`
	Mkq    bool   `json:"mkq"`
	BullMQ string `json:"bullmq"`
	Note   string `json:"note"`
}

func readJobIDCases(t *testing.T) []jobIDCase {
	t.Helper()
	b, err := os.ReadFile("testdata/job_ids.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []jobIDCase
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("testdata/job_ids.json has no cases")
	}
	return cases
}

func TestValidateJobID(t *testing.T) {
	t.Parallel()
	for _, c := range readJobIDCases(t) {
		err := validateJobID(c.ID)
		if c.Mkq {
			if err != nil {
				t.Errorf("validateJobID(%q) (%s) = %v, want nil", c.ID, c.Note, err)
			}
			continue
		}
		if !errors.Is(err, ErrInvalidJobID) {
			t.Errorf("validateJobID(%q) (%s) = %v, want ErrInvalidJobID", c.ID, c.Note, err)
		}
	}
}
