package main

import (
	"encoding/binary"
	"math"
	"strings"
	"testing"
	"time"
)

const testNow = "2026-10-30T12:00:00Z"

func testNowTime(t *testing.T) time.Time {
	t.Helper()
	value, err := time.Parse(time.RFC3339, testNow)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestParseGPXTrack(t *testing.T) {
	t.Parallel()

	gpx := `<?xml version="1.0" encoding="UTF-8"?>
<gpx version="1.1" creator="test" xmlns="http://www.topografix.com/GPX/1/1">
  <trk><name>Ridge</name><trkseg>
    <trkpt lat="47.6000" lon="-122.3000"><ele>100</ele><time>2026-10-30T08:00:00Z</time></trkpt>
    <trkpt lat="47.6010" lon="-122.3000"><ele>110</ele><time>2026-10-30T08:01:00Z</time></trkpt>
    <trkpt lat="47.6020" lon="-122.3000"><ele>105</ele><time>2026-10-30T08:02:00Z</time></trkpt>
  </trkseg></trk>
</gpx>`
	summary, err := parseRouteFile([]byte(gpx), testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if summary.Format != "gpx" || len(summary.Points) != 3 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if summary.DurationSeconds != 120 {
		t.Fatalf("duration = %d, want 120", summary.DurationSeconds)
	}
	if math.Abs(summary.DistanceMeters-222.4) > 1 {
		t.Fatalf("distance = %.1f, want about 222.4", summary.DistanceMeters)
	}
	if summary.StartedAt.Format(time.RFC3339) != "2026-10-30T08:00:00Z" {
		t.Fatalf("start = %s", summary.StartedAt)
	}
	if summary.ElevationGainMeters <= 0 || summary.ElevationGainMeters > 10 {
		t.Fatalf("elevation gain = %.1f", summary.ElevationGainMeters)
	}
}

func TestParseGPXSegmentsDoNotAddGapDistance(t *testing.T) {
	t.Parallel()

	gpx := `<gpx><trk>
    <trkseg><trkpt lat="0" lon="0"/><trkpt lat="0.001" lon="0"/></trkseg>
    <trkseg><trkpt lat="40" lon="40"/><trkpt lat="40.001" lon="40"/></trkseg>
  </trk></gpx>`
	summary, err := parseRouteFile([]byte(gpx), testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if summary.DistanceMeters > 250 {
		t.Fatalf("segment gap added distance: %.1f", summary.DistanceMeters)
	}
	if len(summary.Points) != 4 {
		t.Fatalf("points = %d", len(summary.Points))
	}
}

func TestParseGPXWithoutTimesUsesUploadTime(t *testing.T) {
	t.Parallel()

	gpx := `<gpx><trk><trkseg>
    <trkpt lat="10" lon="20"></trkpt>
    <trkpt lat="10.001" lon="20"></trkpt>
  </trkseg></trk></gpx>`
	summary, err := parseRouteFile([]byte(gpx), testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if summary.DurationSeconds != 0 || summary.StartedAt.Format(time.RFC3339) != testNow {
		t.Fatalf("unexpected fallback: %+v", summary)
	}
	if len(summary.Points) != 2 {
		t.Fatalf("points = %d", len(summary.Points))
	}
}

func TestParseTCXWithLapTotals(t *testing.T) {
	t.Parallel()

	tcx := `<?xml version="1.0"?>
<TrainingCenterDatabase xmlns="http://www.garmin.com/xmlschemas/TrainingCenterDatabase/v2">
  <Activities><Activity Sport="Running">
    <Id>2026-10-30T07:30:00Z</Id>
    <Lap><TotalTimeSeconds>1800</TotalTimeSeconds><DistanceMeters>5000</DistanceMeters>
      <Track>
        <Trackpoint><Time>2026-10-30T07:30:00Z</Time><Position><LatitudeDegrees>40.0</LatitudeDegrees><LongitudeDegrees>-105.0</LongitudeDegrees></Position><AltitudeMeters>1600</AltitudeMeters></Trackpoint>
        <Trackpoint><Time>2026-10-30T07:31:00Z</Time><Position><LatitudeDegrees>40.001</LatitudeDegrees><LongitudeDegrees>-105.0</LongitudeDegrees></Position><AltitudeMeters>1610</AltitudeMeters></Trackpoint>
      </Track>
    </Lap>
  </Activity></Activities>
</TrainingCenterDatabase>`
	summary, err := parseRouteFile([]byte(tcx), testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if summary.Format != "tcx" || len(summary.Points) != 2 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if summary.DistanceMeters != 5000 {
		t.Fatalf("distance = %.1f, want 5000", summary.DistanceMeters)
	}
	if summary.DurationSeconds != 60 {
		t.Fatalf("duration = %d, want 60", summary.DurationSeconds)
	}
}

func TestParseTCXIndoorActivityHasNoMap(t *testing.T) {
	t.Parallel()

	tcx := `<TrainingCenterDatabase><Activities><Activity><Id>2026-10-30T07:30:00Z</Id>
    <Lap><TotalTimeSeconds>600</TotalTimeSeconds><DistanceMeters>2000</DistanceMeters><Track></Track></Lap>
  </Activity></Activities></TrainingCenterDatabase>`
	summary, err := parseRouteFile([]byte(tcx), testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.Points) != 0 || summary.DistanceMeters != 2000 || summary.DurationSeconds != 600 {
		t.Fatalf("unexpected indoor summary: %+v", summary)
	}
}

func TestParseFITRecordsAndCompressedTimestamp(t *testing.T) {
	t.Parallel()

	data := fitTestFile(t)
	summary, err := parseRouteFile(data, testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if summary.Format != "fit" || len(summary.Points) != 2 {
		t.Fatalf("unexpected FIT summary: %+v", summary)
	}
	if summary.DistanceMeters != 123.5 {
		t.Fatalf("distance = %.2f, want 123.5", summary.DistanceMeters)
	}
	if summary.DurationSeconds != 5 {
		t.Fatalf("duration = %d, want 5", summary.DurationSeconds)
	}
}

func TestParseFITIndoorSessionTotals(t *testing.T) {
	t.Parallel()

	data := fitTestIndoorFile(t)
	summary, err := parseRouteFile(data, testNowTime(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.Points) != 0 || summary.DistanceMeters != 2000 || summary.DurationSeconds != 600 {
		t.Fatalf("unexpected indoor FIT summary: %+v", summary)
	}
	if summary.StartedAt.Format(time.RFC3339) != "2026-10-30T07:30:00Z" {
		t.Fatalf("start = %s", summary.StartedAt)
	}
}

func TestParseRouteRejectsMalformedFiles(t *testing.T) {
	t.Parallel()

	now := testNowTime(t)
	for name, data := range map[string][]byte{
		"empty":         {},
		"random":        []byte("not an activity"),
		"wrong xml":     []byte(`<root><trkpt lat="1" lon="2"/></root>`),
		"bad gpx":       []byte(`<gpx><trk><trkseg><trkpt lat="100" lon="2"/></trkseg></trk></gpx>`),
		"truncated fit": append(fitTestFile(t)[:20:20], 0),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseRouteFile(data, now); err == nil {
				t.Fatal("malformed file was accepted")
			}
		})
	}
}

func TestSimplifyPositionsKeepsEndpoints(t *testing.T) {
	t.Parallel()

	points := make([]latLng, 5000)
	for i := range points {
		points[i] = latLng{Lat: float64(i) / 1000, Lng: -122 + float64(i)/10000}
	}
	out := simplifyPositions(points, maxMapPoints)
	if len(out) > maxMapPoints+1 {
		t.Fatalf("simplified to %d points", len(out))
	}
	if out[0] != points[0] || out[len(out)-1] != points[len(points)-1] {
		t.Fatal("endpoints were not preserved")
	}
}

func TestSimplifySegmentsPreservesBreaks(t *testing.T) {
	t.Parallel()

	points := make([]latLng, 0, 3000)
	for segment := 0; segment < 3; segment++ {
		for i := 0; i < 1000; i++ {
			points = append(points, latLng{Lat: float64(segment*10) + float64(i)/1000, Lng: float64(i) / 1000, Break: i == 0 && segment > 0})
		}
	}
	out := simplifySegments(points, maxMapPoints)
	if len(out) > maxMapPoints {
		t.Fatalf("simplified to %d points", len(out))
	}
	breaks := 0
	for _, point := range out {
		if point.Break {
			breaks++
		}
	}
	if breaks != 2 {
		t.Fatalf("breaks = %d, want 2", breaks)
	}
	if out[0] != points[0] || out[len(out)-1].Lat != points[len(points)-1].Lat {
		t.Fatal("segment endpoints were not preserved")
	}
}

func TestLatin1Reader(t *testing.T) {
	t.Parallel()

	reader, err := xmlCharsetReader("ISO-8859-1", strings.NewReader("caf\xe9"))
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	buf := make([]byte, 1)
	for {
		n, err := reader.Read(buf)
		b.Write(buf[:n])
		if err != nil {
			break
		}
	}
	if b.String() != "café" {
		t.Fatalf("decoded %q", b.String())
	}
}

func fitTestFile(t *testing.T) []byte {
	t.Helper()
	var data []byte
	definition := func(local byte, fields ...byte) {
		data = append(data, 0x40|local, 0, 0, 20, 0, byte(len(fields)/3))
		data = append(data, fields...)
	}
	definition(0,
		253, 4, 0x86,
		0, 4, 0x85,
		1, 4, 0x85,
		2, 2, 0x84,
		5, 4, 0x86,
	)
	timestamp := uint32(1_200_000_000)
	lat := fitSemicircles(47.6)
	lon := fitSemicircles(-122.3)
	record := make([]byte, 0, 18)
	record = binary.LittleEndian.AppendUint32(record, timestamp)
	record = binary.LittleEndian.AppendUint32(record, uint32(lat))
	record = binary.LittleEndian.AppendUint32(record, uint32(lon))
	record = binary.LittleEndian.AppendUint16(record, 2500) // 0 m
	record = binary.LittleEndian.AppendUint32(record, 12345)
	data = append(data, 0x00)
	data = append(data, record...)

	definition(1,
		0, 4, 0x85,
		1, 4, 0x85,
	)
	compressed := make([]byte, 0, 9)
	compressed = append(compressed, 0x80|(1<<5)|5)
	compressed = binary.LittleEndian.AppendUint32(compressed, uint32(lat+5965))
	compressed = binary.LittleEndian.AppendUint32(compressed, uint32(lon))
	data = append(data, compressed...)

	header := make([]byte, 14)
	header[0] = 14
	header[1] = 0x10
	binary.LittleEndian.PutUint16(header[2:4], 2100)
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(data)))
	copy(header[8:12], ".FIT")
	binary.LittleEndian.PutUint16(header[12:14], fitCRC(header[:12]))
	out := append(header, data...)
	out = binary.LittleEndian.AppendUint16(out, fitCRC(data))
	return out
}

func fitSemicircles(degrees float64) int32 {
	return int32(math.Round(degrees * (2147483648.0 / 180.0)))
}

func fitTestIndoorFile(t *testing.T) []byte {
	t.Helper()
	var data []byte
	data = append(data, 0x40, 0, 0, 18, 0, 4,
		2, 4, 0x86,
		7, 4, 0x86,
		8, 4, 0x86,
		9, 4, 0x86,
	)
	start := uint32(time.Date(2026, 10, 30, 7, 30, 0, 0, time.UTC).Unix() - fitEpochOffset)
	record := make([]byte, 0, 16)
	record = binary.LittleEndian.AppendUint32(record, start)
	record = binary.LittleEndian.AppendUint32(record, 610_000)
	record = binary.LittleEndian.AppendUint32(record, 600_000)
	record = binary.LittleEndian.AppendUint32(record, 200_000)
	data = append(data, 0x00)
	data = append(data, record...)
	header := make([]byte, 14)
	header[0] = 14
	header[1] = 0x10
	binary.LittleEndian.PutUint16(header[2:4], 2100)
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(data)))
	copy(header[8:12], ".FIT")
	binary.LittleEndian.PutUint16(header[12:14], fitCRC(header[:12]))
	out := append(header, data...)
	return binary.LittleEndian.AppendUint16(out, fitCRC(data))
}
