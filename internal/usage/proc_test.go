package usage

import (
	"strings"
	"testing"
)

func TestParseStatWithParenthesesAndSpace(t *testing.T) {
	fields := strings.Fields("S 11 15 1 0 0 0 5 0 2 0 24 13 0 0 0 0 0 0 982 0 3")
	s, err := parseStat("29 (name) with spaces) "+strings.Join(fields, " "), 100, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if s.Identity.PID != 29 || s.Identity.Group != 15 || s.Identity.Comm != "name) with spaces" ||
		s.Identity.StartTicks != 982 || s.UserNS != 240000000 || s.RSSBytes != 12288 {
		t.Fatalf("unexpected proc sample: %+v", s)
	}
}

func TestParseIORequiresAllCounters(t *testing.T) {
	const data = "syscr: 2\nrchar: 100\nwchar: 200\nsyscw: 3\nread_bytes: 0\nwrite_bytes: 4096\ncancelled_write_bytes: 0\n"
	io, err := parseIO(data)
	if err != nil || io.WriteBytes != 4096 || io.CharactersWritten != 200 {
		t.Fatalf("bad io %+v, %v", io, err)
	}
	if _, err := parseIO(strings.TrimSuffix(data, "cancelled_write_bytes: 0\n")); err == nil {
		t.Fatal("expected missing counter to fail")
	}
}
