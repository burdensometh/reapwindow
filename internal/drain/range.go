package drain

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var (
	ErrRangeSyntax      = errors.New("invalid bytes range")
	ErrRangeUnavailable = errors.New("range exceeds retained bytes")
)

type Selection struct {
	From  int64
	Until int64
}

func (s Selection) Length() int64 {
	return s.Until - s.From
}

func (s Selection) Header(total int64) string {
	return fmt.Sprintf("bytes %d-%d/%d", s.From, s.Until-1, total)
}

// Select checks a single HTTP byte range against the original stream length
// and the suffix still retained. A request for discarded data is explicit.
func Select(raw string, total, offset int64) (Selection, error) {
	if total < 0 || offset < 0 || offset > total {
		return Selection{}, ErrRangeSyntax
	}
	parts, ok := strings.CutPrefix(raw, "bytes=")
	if !ok || strings.Contains(parts, ",") {
		return Selection{}, ErrRangeSyntax
	}
	start, end, ok := strings.Cut(parts, "-")
	if !ok || start == "" && end == "" {
		return Selection{}, ErrRangeSyntax
	}
	var form Selection
	var err error
	if start == "" {
		form, err = selectSuffix(end, total)
	} else {
		form, err = selectFrom(start, end, total)
	}
	if err != nil {
		return Selection{}, err
	}
	if form.From < offset || form.Length() == 0 {
		return Selection{}, ErrRangeUnavailable
	}
	return form, nil
}

func selectFrom(start, end string, total int64) (Selection, error) {
	from, err := position(start)
	if err != nil {
		return Selection{}, err
	}
	if from >= total {
		return Selection{}, ErrRangeUnavailable
	}
	until := total
	if end != "" {
		last, err := position(end)
		if err != nil {
			return Selection{}, err
		}
		if last < from {
			return Selection{}, ErrRangeSyntax
		}
		until = min(last, total-1) + 1
	}
	return Selection{From: from, Until: until}, nil
}

func selectSuffix(suffix string, total int64) (Selection, error) {
	n, err := position(suffix)
	if err != nil {
		return Selection{}, err
	}
	if n == 0 || total == 0 {
		return Selection{}, ErrRangeUnavailable
	}
	return Selection{From: total - min(total, n), Until: total}, nil
}

func position(text string) (int64, error) {
	for _, char := range text {
		if char < '0' || char > '9' {
			return 0, ErrRangeSyntax
		}
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, ErrRangeSyntax
	}
	return n, nil
}
