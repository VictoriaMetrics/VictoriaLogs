package logstorage

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAppendPlacementElement(t *testing.T) {
	f := func(path, elem, resultExpected string) {
		t.Helper()

		result := AppendPlacementElement(path, elem)
		if result != resultExpected {
			t.Fatalf("unexpected result; got %q; want %q", result, resultExpected)
		}
	}

	f("", "h1", "h1")
	f("h1", "h2", "h1,h2")
	f("h1,h2", "h3", "h1,h2,h3")
	f(PlacementUnknown, "h1", PlacementUnknown)
}

func TestGetPlacementElements(t *testing.T) {
	a := GetPlacementElements("trace_id", 3)
	if !reflect.DeepEqual(a, []string{"trace_id@1/3#0", "trace_id@1/3#1", "trace_id@1/3#2"}) {
		t.Fatalf("unexpected placement elements: %q", a)
	}

	f := func(elem, fieldExpected string, nExpected, classExpected uint64, okExpected bool) {
		t.Helper()

		field, n, class, ok := parsePlacementElement(elem)
		if field != fieldExpected || n != nExpected || class != classExpected || ok != okExpected {
			t.Fatalf("unexpected result for %q; got (%q, %d, %d, %v); want (%q, %d, %d, %v)", elem, field, n, class, ok, fieldExpected, nExpected, classExpected, okExpected)
		}
	}

	f("trace_id@1/3#2", "trace_id", 3, 2, true)
	f("@1/1#0", "", 1, 0, true)
	f("trace_id@1/3#3", "", 0, 0, false)
	f("trace_id@1/0#0", "", 0, 0, false)
	f("trace_id@2/3#1", "", 0, 0, false)
	f("trace_id@0123456789abcdef#1", "", 0, 0, false)
	f("rerouted", "", 0, 0, false)
	f("", "", 0, 0, false)
}

func TestGetPlacementClass(t *testing.T) {
	for _, v := range []string{"", "foo", "0123456789abcdef0123456789abcdef"} {
		for _, n := range []uint64{1, 3, 4} {
			class := GetPlacementClass(v, n)
			if class != GetPlacementClass(v, 12)%n {
				t.Fatalf("unexpected placement class for %q modulo %d: %d", v, n, class)
			}
		}
	}
}

func TestTrimPlacements(t *testing.T) {
	f := func(paths, resultExpected []string) {
		t.Helper()

		result := TrimPlacements(paths)
		if !reflect.DeepEqual(result, resultExpected) {
			t.Fatalf("unexpected result; got %q; want %q", result, resultExpected)
		}
	}

	f(nil, []string{})
	f([]string{""}, []string{""})
	f([]string{"h1", "h2"}, []string{""})
	f([]string{"h1,h2", "h1,h5", "h3,h4"}, []string{"h1", "h3"})
	f([]string{"h1,h2", PlacementUnknown}, []string{PlacementUnknown, "h1"})
}

func TestGetPlacementClasses(t *testing.T) {
	f := func(nodesPlacements [][]string, requireRouting bool, pcsExpected *placementClasses) {
		t.Helper()

		pcs, ok := getPlacementClasses(nodesPlacements, requireRouting)
		if !ok {
			if pcsExpected != nil {
				t.Fatalf("unexpected failure for %q, requireRouting=%v", nodesPlacements, requireRouting)
			}
			return
		}
		if !reflect.DeepEqual(pcs, pcsExpected) {
			t.Fatalf("unexpected result for %q, requireRouting=%v\ngot\n%+v\nwant\n%+v", nodesPlacements, requireRouting, pcs, pcsExpected)
		}
	}

	// no logs
	f(nil, true, &placementClasses{})
	f([][]string{{}, {}}, true, &placementClasses{})

	// logs weren't spread by the inserting node
	f([][]string{{""}, {""}}, false, &placementClasses{})
	f([][]string{{""}, {""}}, true, nil)

	// logs spread by the inserting node
	f([][]string{{"a@1/2#0"}, {"a@1/2#1", "x,a@1/2#1"}}, true, &placementClasses{
		routingField: "a",
		isRouted:     true,
	})
	f([][]string{{"@1/2#0"}, {"@1/2#1"}}, false, &placementClasses{
		isRouted: true,
	})

	// the placement moved together with its logs to another node
	f([][]string{{}, {"a@1/2#0", "a@1/2#1"}}, true, &placementClasses{
		routingField: "a",
		isRouted:     true,
	})

	// logs rerouted from the first node to the second node
	f([][]string{{"a@1/3#0"}, {"a@1/3#1", "a@1/3#0"}, {"a@1/3#2"}}, true, &placementClasses{
		routingField: "a",
		isRouted:     true,
		n:            3,
		splitClasses: []uint64{0},
	})

	// the number of storage nodes changed from 2 to 4
	f([][]string{{"a@1/2#0", "a@1/4#0"}, {"a@1/2#1", "a@1/4#1"}, {"a@1/4#2"}, {"a@1/4#3"}}, true, &placementClasses{
		routingField: "a",
		isRouted:     true,
		n:            4,
		splitClasses: []uint64{2, 3},
	})

	// the number of storage nodes changed from 2 to 3
	f([][]string{{"a@1/2#0", "a@1/3#0"}, {"a@1/2#1", "a@1/3#1"}, {"a@1/3#2"}}, true, &placementClasses{
		routingField: "a",
		isRouted:     true,
		n:            6,
		splitClasses: []uint64{2, 3, 4, 5},
	})

	// all the logs were rerouted
	f([][]string{{"a@1/2#0", "a@1/2#1"}, {"a@1/2#0", "a@1/2#1"}}, true, &placementClasses{
		routingField: "a",
		isRouted:     true,
		n:            2,
		splitClasses: []uint64{0, 1},
		isAllSplit:   true,
	})

	// logs may be spread in unknown ways
	f([][]string{{"a@1/2#0"}, {"b@1/2#1"}}, false, nil)
	f([][]string{{"a@1/2#0"}, {""}}, false, nil)
	f([][]string{{"a@1/2#0"}, {PlacementUnknown}}, false, nil)
	f([][]string{{"a@1/2#0"}, {"a@0123456789abcdef#1"}}, false, nil)
	f([][]string{{"a@1/4093#0"}, {"a@1/4091#0"}}, false, nil)
}

func TestAddPlacementTimeRange(t *testing.T) {
	f := func(trs []placementTimeRange, tr placementTimeRange, resultExpected []placementTimeRange, okExpected bool) {
		t.Helper()

		result, ok := addPlacementTimeRange(trs, tr)
		if ok != okExpected {
			t.Fatalf("unexpected ok; got %v; want %v", ok, okExpected)
		}
		if !reflect.DeepEqual(result, resultExpected) {
			t.Fatalf("unexpected result\ngot\n%v\nwant\n%v", result, resultExpected)
		}
	}

	const g = placementTimeRangeMergeGap
	const u = 10 * g

	f(nil, placementTimeRange{u, 2 * u}, []placementTimeRange{{u, 2 * u}}, true)
	f([]placementTimeRange{{u, 5 * u}}, placementTimeRange{2 * u, 3 * u}, []placementTimeRange{{u, 5 * u}}, false)
	f([]placementTimeRange{{u, 5 * u}}, placementTimeRange{3 * u, 7 * u}, []placementTimeRange{{u, 7 * u}}, true)
	f([]placementTimeRange{{5 * u, 7 * u}}, placementTimeRange{u, 2 * u}, []placementTimeRange{{u, 2 * u}, {5 * u, 7 * u}}, true)
	f([]placementTimeRange{{u, 2 * u}, {5 * u, 7 * u}, {10 * u, 12 * u}}, placementTimeRange{2 * u, 10 * u}, []placementTimeRange{{u, 12 * u}}, true)

	// Time ranges with small gaps are merged
	f([]placementTimeRange{{u, 2 * u}}, placementTimeRange{2*u + g, 3 * u}, []placementTimeRange{{u, 3 * u}}, true)
	f([]placementTimeRange{{u, 2 * u}}, placementTimeRange{2*u + g + 1, 3 * u}, []placementTimeRange{{u, 2 * u}, {2*u + g + 1, 3 * u}}, true)
	f([]placementTimeRange{{u, 2 * u}, {2*u + g, 3 * u}}, placementTimeRange{4 * u, 5 * u}, []placementTimeRange{{u, 3 * u}, {4 * u, 5 * u}}, true)

	// The closest time ranges are merged when their number exceeds the limit
	var trs []placementTimeRange
	for i := range maxPlacementTimeRanges {
		trs = append(trs, placementTimeRange{int64(i) * 10 * u, int64(i)*10*u + u})
	}
	trs[1] = placementTimeRange{8 * u, 11 * u}
	result, ok := addPlacementTimeRange(trs, placementTimeRange{10000 * u, 10001 * u})
	if !ok {
		t.Fatalf("expecting the time range to be added")
	}
	if len(result) != maxPlacementTimeRanges {
		t.Fatalf("unexpected number of time ranges; got %d; want %d", len(result), maxPlacementTimeRanges)
	}
	if result[0] != (placementTimeRange{0, 11 * u}) {
		t.Fatalf("unexpected first time range; got %v; want %v", result[0], placementTimeRange{0, 11 * u})
	}
}

func TestStorageGetPlacements(t *testing.T) {
	t.Parallel()

	path := t.TempDir()
	cfg := &StorageConfig{
		Retention:      7 * 24 * time.Hour,
		MaxBackfillAge: 7 * 24 * time.Hour,
	}
	s := MustOpenStorage(path, cfg)

	day := time.Now().UnixNano()/nsecsPerDay - 1
	dayStart := day * nsecsPerDay
	addRows := func(timestamp int64, placement string) {
		lr := newTestLogRows(1, 1, 0)
		lr.timestamps[0] = timestamp
		lr.placement = placement
		s.MustAddRows(lr)
		PutLogRows(lr)
	}
	f := func(start, end int64, placementsExpected []string) {
		t.Helper()

		placements, err := s.GetPlacements(context.Background(), start, end)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(placements, placementsExpected) {
			t.Fatalf("unexpected placements; got %q; want %q", placements, placementsExpected)
		}
	}

	hour := int64(3600e9)
	addRows(dayStart+hour, "h1")
	addRows(dayStart+2*hour, "h1")
	addRows(dayStart+5*hour, "h1,h5")
	addRows(dayStart+nsecsPerDay+hour, "h2")

	f(dayStart, dayStart+3*hour, []string{"h1"})
	f(dayStart+5*hour, dayStart+5*hour, []string{"h1,h5"})
	f(dayStart+3*hour, dayStart+4*hour, []string{})
	f(dayStart, dayStart+2*nsecsPerDay-1, []string{"h1", "h1,h5", "h2"})

	// The placements must be written to disk when the logs are written to disk
	placementPath := filepath.Join(path, partitionsDirname, getPartitionNameFromDay(day), placementFilename)
	checkPlacementFile := func(dataExpected string) {
		t.Helper()

		data, err := os.ReadFile(placementPath)
		if err != nil {
			t.Fatalf("cannot read placements file: %s", err)
		}
		if !strings.Contains(string(data), dataExpected) {
			t.Fatalf("missing %s in %s", dataExpected, data)
		}
	}
	s.DebugFlush()
	checkPlacementFile(`{}`)
	s.partitionsLock.Lock()
	for _, ptw := range s.partitions {
		ptw.pt.ddb.mustFlushInmemoryPartsToFiles(true)
	}
	s.partitionsLock.Unlock()
	checkPlacementFile(`"h1,h5":[{"start":`)

	// The placements must persist across restarts
	s.MustClose()
	s = MustOpenStorage(path, cfg)
	f(dayStart, dayStart+2*nsecsPerDay-1, []string{"h1", "h1,h5", "h2"})
	f(dayStart+3*hour, dayStart+4*hour, []string{})

	// Partitions without placements have unknown placement for the existing logs
	s.MustClose()
	if err := os.Remove(filepath.Join(path, partitionsDirname, getPartitionNameFromDay(day), placementFilename)); err != nil {
		t.Fatalf("cannot remove placements file: %s", err)
	}
	s = MustOpenStorage(path, cfg)
	addRows(dayStart+6*hour, "h3")
	f(dayStart, dayStart+nsecsPerDay-1, []string{PlacementUnknown, "h3"})
	f(dayStart+hour, dayStart+hour, []string{PlacementUnknown})
	f(dayStart+6*hour, dayStart+7*hour, []string{"h3"})

	// The placements for the existing logs remain unknown after restart
	s.MustClose()
	s = MustOpenStorage(path, cfg)
	f(dayStart+hour, dayStart+hour, []string{PlacementUnknown})
	f(dayStart+6*hour, dayStart+7*hour, []string{"h3"})
	s.MustClose()
}
