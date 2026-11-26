package tiered

import "slices"

type interval struct {
	start int64
	end   int64
}

type intervalSet struct {
	ranges []interval
}

func (s *intervalSet) add(start, end int64) {
	if start >= end {
		return
	}

	i := 0
	for i < len(s.ranges) && s.ranges[i].end < start {
		i++
	}

	merged := interval{start: start, end: end}
	j := i
	for j < len(s.ranges) && s.ranges[j].start <= merged.end {
		if s.ranges[j].start < merged.start {
			merged.start = s.ranges[j].start
		}
		if s.ranges[j].end > merged.end {
			merged.end = s.ranges[j].end
		}
		j++
	}

	s.ranges = slices.Insert(s.ranges, i, merged)
	if j > i {
		s.ranges = slices.Delete(s.ranges, i+1, j+1)
	}
}

func (s *intervalSet) contains(offset int64) bool {
	_, ok := s.containing(offset)
	return ok
}

func (s *intervalSet) containing(offset int64) (int64, bool) {
	for _, r := range s.ranges {
		if offset < r.start {
			break
		}
		if offset < r.end {
			return r.end, true
		}
	}
	return 0, false
}

func (s *intervalSet) covers(start, end int64) bool {
	if start == end {
		return true
	}
	for _, r := range s.ranges {
		if r.start <= start && end <= r.end {
			return true
		}
	}
	return false
}

func (s *intervalSet) subtract(start, end int64) []interval {
	if start >= end {
		return nil
	}

	missing := make([]interval, 0, 1)
	cursor := start
	for _, r := range s.ranges {
		if r.end <= cursor {
			continue
		}
		if r.start >= end {
			break
		}
		if cursor < r.start {
			missing = append(missing, interval{start: cursor, end: min(r.start, end)})
		}
		if r.end > cursor {
			cursor = r.end
		}
		if cursor >= end {
			return missing
		}
	}
	if cursor < end {
		missing = append(missing, interval{start: cursor, end: end})
	}
	return missing
}

func (s *intervalSet) intersects(start, end int64) bool {
	if start >= end {
		return false
	}
	for _, r := range s.ranges {
		if r.end <= start {
			continue
		}
		if r.start >= end {
			return false
		}
		return true
	}
	return false
}
