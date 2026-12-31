package logs

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

func TestParseBufferSize(t *testing.T) {
	if n, err := ParseBufferSize(""); err != nil || n != DefaultBufferSize {
		t.Fatalf("ParseBufferSize('') = (%d, %v), want (%d, nil)", n, err, DefaultBufferSize)
	}
	if n, err := ParseBufferSize("250"); err != nil || n != 250 {
		t.Fatalf("ParseBufferSize('250') = (%d, %v), want (250, nil)", n, err)
	}
	for _, raw := range []string{"0", "-5", "abc"} {
		if _, err := ParseBufferSize(raw); err == nil {
			t.Fatalf("ParseBufferSize(%q) expected error", raw)
		}
	}
}

func TestBufferWraparoundAndNewestLast(t *testing.T) {
	b := New(3)
	for i := 1; i <= 5; i++ {
		b.Append(Entry{
			TS:     int64(i),
			Level:  "info",
			EdgeID: "edge1",
			Msg:    fmt.Sprintf("msg-%d", i),
		})
	}

	got := b.Query(Query{Limit: 10})
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3", len(got))
	}
	wantMsgs := []string{"msg-3", "msg-4", "msg-5"}
	for i, want := range wantMsgs {
		if got[i].Msg != want {
			t.Fatalf("got[%d].Msg = %q, want %q", i, got[i].Msg, want)
		}
	}
}

func TestBufferFilterByEdgeAndLevel(t *testing.T) {
	b := New(20)
	b.Append(Entry{TS: 1, Level: "debug", EdgeID: "edge1", Msg: "d1"})
	b.Append(Entry{TS: 2, Level: "info", EdgeID: "edge1", Msg: "i1"})
	b.Append(Entry{TS: 3, Level: "warn", EdgeID: "edge1", Msg: "w1"})
	b.Append(Entry{TS: 4, Level: "error", EdgeID: "edge1", Msg: "e1"})
	b.Append(Entry{TS: 5, Level: "error", EdgeID: "edge2", Msg: "e2"})

	byEdge := b.Query(Query{EdgeID: "edge1"})
	if len(byEdge) != 4 {
		t.Fatalf("edge1 len = %d, want 4", len(byEdge))
	}

	warnUp := b.Query(Query{EdgeID: "edge1", MinLevel: slog.LevelWarn, HasLevel: true})
	if len(warnUp) != 2 || warnUp[0].Msg != "w1" || warnUp[1].Msg != "e1" {
		t.Fatalf("warn+ edge1 = %+v, want [w1 e1]", warnUp)
	}

	allErrors := b.Query(Query{MinLevel: slog.LevelError, HasLevel: true})
	if len(allErrors) != 2 || allErrors[0].EdgeID != "edge1" || allErrors[1].EdgeID != "edge2" {
		t.Fatalf("error+ all = %+v, want [edge1 edge2]", allErrors)
	}
}

func TestBufferLimitCap(t *testing.T) {
	b := New(700)
	for i := 1; i <= 600; i++ {
		b.Append(Entry{TS: int64(i), Level: "info", EdgeID: "edge1", Msg: fmt.Sprintf("m-%d", i)})
	}

	def := b.Query(Query{})
	if len(def) != DefaultLimit {
		t.Fatalf("default limit len = %d, want %d", len(def), DefaultLimit)
	}
	if def[0].Msg != "m-401" || def[len(def)-1].Msg != "m-600" {
		t.Fatalf("default limit range = [%s .. %s], want [m-401 .. m-600]", def[0].Msg, def[len(def)-1].Msg)
	}

	capped := b.Query(Query{Limit: 999})
	if len(capped) != MaxLimit {
		t.Fatalf("capped limit len = %d, want %d", len(capped), MaxLimit)
	}
	if capped[0].Msg != "m-101" || capped[len(capped)-1].Msg != "m-600" {
		t.Fatalf("capped range = [%s .. %s], want [m-101 .. m-600]", capped[0].Msg, capped[len(capped)-1].Msg)
	}
}

func TestBufferConcurrentReadWrite(t *testing.T) {
	b := New(100)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				b.Append(Entry{
					TS:     int64(id*1000 + i),
					Level:  "info",
					EdgeID: fmt.Sprintf("edge%d", (id%4)+1),
					Msg:    "concurrent",
				})
				if i%5 == 0 {
					_ = b.Query(Query{EdgeID: "edge1", Limit: 50})
				}
			}
		}(g)
	}
	wg.Wait()

	res := b.Query(Query{Limit: 200})
	if len(res) != 100 {
		t.Fatalf("expected buffer full at 100 entries, got %d", len(res))
	}
}

func TestDecodeLog(t *testing.T) {
	valid, vErr := DecodeLog(strings.NewReader(`{"ts":1712345678,"level":"WARN","msg":"cache miss"}`), "edge1")
	if vErr != nil {
		t.Fatalf("unexpected error: %v", vErr)
	}
	if valid.EdgeID != "edge1" || valid.Level != "warn" || valid.Msg != "cache miss" || valid.TS != 1712345678 {
		t.Fatalf("unexpected entry: %+v", valid)
	}

	cases := []struct {
		name string
		body string
	}{
		{"invalid json", `{bad`},
		{"trailing json", `{"ts":1,"level":"info","msg":"ok"}{}`},
		{"missing ts", `{"level":"info","msg":"ok"}`},
		{"missing level", `{"ts":1,"msg":"ok"}`},
		{"invalid level", `{"ts":1,"level":"trace","msg":"ok"}`},
		{"missing msg", `{"ts":1,"level":"info"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeLog(strings.NewReader(tc.body), "edge1"); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
