package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	gpxMIME = "application/gpx+xml"
	tcxMIME = "application/vnd.garmin.tcx+xml"
	fitMIME = "application/vnd.ant.fit"

	fitEpochOffset = 631065600 // seconds from the Unix epoch to 1989-12-31T00:00:00Z
	fitAbsoluteMin = 0x10000000
)

var sportNames = map[string]bool{
	"run": true, "ride": true, "hike": true, "walk": true,
	"swim": true, "workout": true, "other": true,
}

func validSport(sport string) bool { return sportNames[sport] }

func validRouteFormat(format string) bool {
	return format == "gpx" || format == "tcx" || format == "fit"
}

func routeMIME(format string) string {
	switch format {
	case "gpx":
		return gpxMIME
	case "tcx":
		return tcxMIME
	case "fit":
		return fitMIME
	default:
		return ""
	}
}

type latLng struct {
	Lat   float64 `json:"lat"`
	Lng   float64 `json:"lng"`
	Break bool    `json:"break,omitempty"`
}

type trackPoint struct {
	HasPos   bool
	Break    bool // first point of a new track segment
	Lat, Lon float64
	Ele      float64
	HasEle   bool
	At       time.Time
}

type routeSummary struct {
	Format              string
	StartedAt           time.Time
	DurationSeconds     int64
	DistanceMeters      float64
	ElevationGainMeters float64
	Points              []latLng
}

// parseRouteFile accepts the three file types Strava imports: GPX, TCX, and
// FIT. The content decides the format; a file extension is never trusted.
func parseRouteFile(data []byte, now time.Time) (routeSummary, error) {
	if len(data) == 0 {
		return routeSummary{}, errors.New("the file is empty")
	}
	if len(data) > maxRouteBytes {
		return routeSummary{}, fmt.Errorf("the file is larger than %d bytes", maxRouteBytes)
	}
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	if len(data) >= 12 && string(data[8:12]) == ".FIT" {
		return parseFIT(data, now)
	}
	root, err := xmlRoot(data)
	if err != nil {
		return routeSummary{}, errors.New("the file is not a GPX, TCX, or FIT activity")
	}
	switch strings.ToLower(root) {
	case "gpx":
		return parseGPX(data, now)
	case "trainingcenterdatabase":
		return parseTCX(data, now)
	default:
		return routeSummary{}, errors.New("the XML file is not a GPX or TCX activity")
	}
}

func xmlRoot(data []byte) (string, error) {
	decoder := xml.NewDecoder(bytes.NewReader(data))
	decoder.CharsetReader = xmlCharsetReader
	for {
		token, err := decoder.Token()
		if err != nil {
			return "", err
		}
		if start, ok := token.(xml.StartElement); ok {
			return start.Name.Local, nil
		}
	}
}

// xmlCharsetReader accepts UTF-8, US-ASCII, and ISO-8859-1. Other declared
// encodings are rejected instead of being guessed.
func xmlCharsetReader(label string, input io.Reader) (io.Reader, error) {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "utf-8", "utf8", "us-ascii", "ascii":
		return input, nil
	case "iso-8859-1", "iso8859-1", "latin1", "latin-1":
		return &latin1Reader{reader: bufio.NewReader(input)}, nil
	default:
		return nil, fmt.Errorf("unsupported XML encoding %q", label)
	}
}

type latin1Reader struct {
	reader  *bufio.Reader
	pending byte
	hasNext bool
}

func (l *latin1Reader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n := 0
	if l.hasNext {
		p[0] = l.pending
		l.hasNext = false
		n = 1
	}
	for n < len(p) {
		b, err := l.reader.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) && n > 0 {
				return n, nil
			}
			return n, err
		}
		if b < utf8.RuneSelf {
			p[n] = b
			n++
			continue
		}
		if n+2 > len(p) {
			p[n] = 0xC0 | (b >> 6)
			l.pending = 0x80 | (b & 0x3F)
			l.hasNext = true
			return n + 1, nil
		}
		p[n] = 0xC0 | (b >> 6)
		p[n+1] = 0x80 | (b & 0x3F)
		n += 2
	}
	return n, nil
}

type gpxDocument struct {
	XMLName  xml.Name
	Metadata struct {
		Time string `xml:"time"`
	} `xml:"metadata"`
	Tracks []struct {
		Segments []struct {
			Points []gpxPoint `xml:"trkpt"`
		} `xml:"trkseg"`
	} `xml:"trk"`
	Routes []struct {
		Points []gpxPoint `xml:"rtept"`
	} `xml:"rte"`
}

type gpxPoint struct {
	Lat  string `xml:"lat,attr"`
	Lon  string `xml:"lon,attr"`
	Ele  string `xml:"ele"`
	Time string `xml:"time"`
}

func parseGPX(data []byte, now time.Time) (routeSummary, error) {
	var document gpxDocument
	if err := decodeXML(data, &document); err != nil {
		return routeSummary{}, fmt.Errorf("read GPX: %w", err)
	}
	var points []trackPoint
	for _, track := range document.Tracks {
		for _, segment := range track.Segments {
			for index, raw := range segment.Points {
				point := gpxTrackPoint(raw)
				point.Break = index == 0
				points = append(points, point)
			}
		}
	}
	for _, route := range document.Routes {
		for index, raw := range route.Points {
			point := gpxTrackPoint(raw)
			point.Break = index == 0
			points = append(points, point)
		}
	}
	var fallbackStart time.Time
	if at, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(document.Metadata.Time)); err == nil {
		fallbackStart = at.UTC()
	}
	return summarizeTrack("gpx", points, nil, nil, fallbackStart, now)
}

func gpxTrackPoint(raw gpxPoint) trackPoint {
	lat, latErr := strconv.ParseFloat(strings.TrimSpace(raw.Lat), 64)
	lon, lonErr := strconv.ParseFloat(strings.TrimSpace(raw.Lon), 64)
	var point trackPoint
	if latErr == nil && lonErr == nil {
		point.HasPos, point.Lat, point.Lon = true, lat, lon
	}
	if ele, err := strconv.ParseFloat(strings.TrimSpace(raw.Ele), 64); err == nil {
		point.Ele, point.HasEle = ele, true
	}
	if at, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw.Time)); err == nil {
		point.At = at.UTC()
	}
	return point
}

type tcxDocument struct {
	XMLName    xml.Name
	Activities []struct {
		ID   string `xml:"Id"`
		Laps []struct {
			TotalTimeSeconds string `xml:"TotalTimeSeconds"`
			DistanceMeters   string `xml:"DistanceMeters"`
			Tracks           []struct {
				Points []tcxPoint `xml:"Trackpoint"`
			} `xml:"Track"`
		} `xml:"Lap"`
	} `xml:"Activities>Activity"`
}

type tcxPoint struct {
	Time     string `xml:"Time"`
	Position *struct {
		Latitude  string `xml:"LatitudeDegrees"`
		Longitude string `xml:"LongitudeDegrees"`
	} `xml:"Position"`
	AltitudeMeters string `xml:"AltitudeMeters"`
	DistanceMeters string `xml:"DistanceMeters"`
}

func parseTCX(data []byte, now time.Time) (routeSummary, error) {
	var document tcxDocument
	if err := decodeXML(data, &document); err != nil {
		return routeSummary{}, fmt.Errorf("read TCX: %w", err)
	}
	var points []trackPoint
	var totalDistance, totalDuration float64
	var fallbackStart time.Time
	for _, activity := range document.Activities {
		if fallbackStart.IsZero() {
			if at, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(activity.ID)); err == nil {
				fallbackStart = at.UTC()
			}
		}
		for _, lap := range activity.Laps {
			if value, err := strconv.ParseFloat(strings.TrimSpace(lap.TotalTimeSeconds), 64); err == nil && value > 0 {
				totalDuration += value
			}
			if value, err := strconv.ParseFloat(strings.TrimSpace(lap.DistanceMeters), 64); err == nil && value > 0 {
				totalDistance += value
			}
			for _, track := range lap.Tracks {
				for index, raw := range track.Points {
					point := tcxTrackPoint(raw)
					point.Break = index == 0
					points = append(points, point)
				}
			}
		}
	}
	var distance, duration *float64
	if totalDistance > 0 {
		distance = &totalDistance
	}
	if totalDuration > 0 {
		duration = &totalDuration
	}
	return summarizeTrack("tcx", points, distance, duration, fallbackStart, now)
}

func tcxTrackPoint(raw tcxPoint) trackPoint {
	var point trackPoint
	if raw.Position != nil {
		lat, latErr := strconv.ParseFloat(strings.TrimSpace(raw.Position.Latitude), 64)
		lon, lonErr := strconv.ParseFloat(strings.TrimSpace(raw.Position.Longitude), 64)
		if latErr == nil && lonErr == nil {
			point.HasPos, point.Lat, point.Lon = true, lat, lon
		}
	}
	if ele, err := strconv.ParseFloat(strings.TrimSpace(raw.AltitudeMeters), 64); err == nil {
		point.Ele, point.HasEle = ele, true
	}
	if at, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw.Time)); err == nil {
		point.At = at.UTC()
	}
	return point
}

func decodeXML(data []byte, target any) error {
	decoder := xml.NewDecoder(bytes.NewReader(data))
	decoder.CharsetReader = xmlCharsetReader
	return decoder.Decode(target)
}

func summarizeTrack(format string, points []trackPoint, totalDistance, totalDuration *float64, fallbackStart, now time.Time) (routeSummary, error) {
	if len(points) > maxTrackPoints {
		return routeSummary{}, errors.New("the file contains too many track points")
	}
	var positions []latLng
	var elevations []float64
	var distance float64
	var firstTime, lastTime time.Time
	haveLastPosition := false
	pendingBreak := false
	lastLat, lastLon := 0.0, 0.0
	for _, point := range points {
		if !point.At.IsZero() {
			if firstTime.IsZero() {
				firstTime = point.At
			}
			lastTime = point.At
		}
		if point.Break {
			haveLastPosition = false
			pendingBreak = true
		}
		if !point.HasPos || !validCoordinate(point.Lat, point.Lon) {
			continue
		}
		positions = append(positions, latLng{Lat: point.Lat, Lng: point.Lon, Break: pendingBreak})
		pendingBreak = false
		if haveLastPosition {
			distance += haversineMeters(lastLat, lastLon, point.Lat, point.Lon)
		}
		lastLat, lastLon, haveLastPosition = point.Lat, point.Lon, true
		if point.HasEle && finite(point.Ele) && point.Ele >= -500 && point.Ele <= 9000 {
			elevations = append(elevations, point.Ele)
		}
	}
	if totalDistance != nil && *totalDistance > 0 && finite(*totalDistance) {
		distance = *totalDistance
	}
	if !finite(distance) || distance < 0 || distance > 1e8 {
		return routeSummary{}, errors.New("the activity distance is not valid")
	}
	var duration float64
	if !firstTime.IsZero() && !lastTime.Before(firstTime) {
		duration = lastTime.Sub(firstTime).Seconds()
	} else if totalDuration != nil && *totalDuration > 0 && finite(*totalDuration) {
		duration = *totalDuration
	}
	if !finite(duration) || duration < 0 || duration > 10*365*24*3600 {
		return routeSummary{}, errors.New("the activity duration is not valid")
	}
	started := firstTime
	if started.IsZero() {
		started = fallbackStart
	}
	if started.IsZero() {
		started = now
	}
	if started.Year() < 0 || started.Year() > 9999 {
		return routeSummary{}, errors.New("the activity start time is out of range")
	}
	if len(positions) == 0 && distance == 0 && duration == 0 {
		return routeSummary{}, errors.New("the file has no GPS track or activity totals")
	}
	return routeSummary{
		Format: format, StartedAt: started.UTC(),
		DurationSeconds: int64(math.Round(duration)),
		DistanceMeters:  round1(distance), ElevationGainMeters: round1(elevationGain(elevations)),
		Points: positions,
	}, nil
}

func validCoordinate(lat, lon float64) bool {
	return finite(lat) && finite(lon) && lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180
}

func finite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }

func round1(value float64) float64 { return math.Round(value*10) / 10 }

func haversineMeters(lat1, lon1, lat2, lon2 float64) float64 {
	const radius = 6371008.8
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLon := (lon2 - lon1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	if a <= 0 {
		return 0
	}
	if a >= 1 {
		return math.Pi * radius
	}
	return 2 * radius * math.Asin(math.Sqrt(a))
}

// elevationGain smooths a five-sample window before summing positive changes.
// This keeps barometric and GPS altitude noise from inflating the total.
func elevationGain(elevations []float64) float64 {
	if len(elevations) < 2 {
		return 0
	}
	smoothed := elevations
	if len(elevations) >= 5 {
		smoothed = make([]float64, len(elevations))
		for i := range elevations {
			start, end := max(0, i-2), min(len(elevations), i+3)
			var sum float64
			for _, value := range elevations[start:end] {
				sum += value
			}
			smoothed[i] = sum / float64(end-start)
		}
	}
	var gain float64
	for i := 1; i < len(smoothed); i++ {
		if delta := smoothed[i] - smoothed[i-1]; delta > 0 {
			gain += delta
		}
	}
	return gain
}

// simplifyPositions keeps enough points for a readable map without shipping a
// full high-frequency GPS trace to the browser.
func simplifyPositions(points []latLng, limit int) []latLng {
	if len(points) <= limit {
		out := make([]latLng, len(points))
		copy(out, points)
		return out
	}
	stride := int(math.Ceil(float64(len(points)) / float64(limit)))
	out := make([]latLng, 0, limit)
	for i := 0; i < len(points); i += stride {
		out = append(out, points[i])
	}
	last := points[len(points)-1]
	if len(out) == 0 {
		return []latLng{last}
	}
	if len(out) < limit {
		if out[len(out)-1] != last {
			out = append(out, last)
		}
		return out
	}
	out[len(out)-1] = last
	return out
}

// simplifySegments simplifies each track segment separately so the map never
// draws a straight line across a pause or a gap between segments.
func simplifySegments(points []latLng, limit int) []latLng {
	if len(points) <= limit {
		out := make([]latLng, len(points))
		copy(out, points)
		return out
	}
	var segments [][]latLng
	start := 0
	for i := 1; i < len(points); i++ {
		if points[i].Break {
			segments = append(segments, points[start:i])
			start = i
		}
	}
	segments = append(segments, points[start:])
	if limit < len(segments) {
		limit = len(segments)
	}
	budgets := make([]int, len(segments))
	used := len(segments)
	for i := range budgets {
		budgets[i] = 1
	}
	for i, segment := range segments {
		if used >= limit {
			break
		}
		if len(segment) > 1 {
			budgets[i] = 2
			used++
		}
	}
	for used < limit {
		best, bestRatio := 0, 0.0
		for i, segment := range segments {
			if budgets[i] >= len(segment) {
				continue
			}
			ratio := float64(len(segment)) / float64(budgets[i])
			if ratio > bestRatio {
				best, bestRatio = i, ratio
			}
		}
		if bestRatio == 0 {
			break
		}
		budgets[best]++
		used++
	}
	out := make([]latLng, 0, used)
	for i, segment := range segments {
		simplified := simplifyPositions(segment, budgets[i])
		if len(simplified) > 0 {
			simplified[0].Break = i > 0
		}
		out = append(out, simplified...)
	}
	return out
}

type fitFieldDef struct {
	num, size, baseType byte
}

type fitTotals struct {
	start     time.Time
	duration  float64
	distance  float64
	haveTimer bool
}

type fitDefinition struct {
	global    uint16
	order     binary.ByteOrder
	fields    []fitFieldDef
	devFields []fitFieldDef
}

func (d fitDefinition) dataSize() int {
	size := 0
	for _, field := range d.fields {
		size += int(field.size)
	}
	for _, field := range d.devFields {
		size += int(field.size)
	}
	return size
}

func parseFIT(data []byte, now time.Time) (routeSummary, error) {
	if len(data) < 14 {
		return routeSummary{}, errors.New("the FIT file is too short")
	}
	headerSize := int(data[0])
	if headerSize != 12 && headerSize != 14 {
		return routeSummary{}, errors.New("the FIT header size is invalid")
	}
	if len(data) < headerSize+2 {
		return routeSummary{}, errors.New("the FIT file is truncated")
	}
	dataSize := int(binary.LittleEndian.Uint32(data[4:8]))
	dataEnd := headerSize + dataSize
	if dataSize <= 0 || dataEnd+2 > len(data) {
		return routeSummary{}, errors.New("the FIT data size is invalid")
	}
	if headerSize == 14 {
		if stored := binary.LittleEndian.Uint16(data[12:14]); stored != 0 && fitCRC(data[:12]) != stored {
			return routeSummary{}, errors.New("the FIT header checksum does not match")
		}
		if stored := binary.LittleEndian.Uint16(data[dataEnd : dataEnd+2]); stored != 0 && fitCRC(data[headerSize:dataEnd]) != stored {
			return routeSummary{}, errors.New("the FIT file checksum does not match")
		}
	} else {
		if stored := binary.LittleEndian.Uint16(data[dataEnd : dataEnd+2]); stored != 0 && fitCRC(data[:dataEnd]) != stored {
			return routeSummary{}, errors.New("the FIT file checksum does not match")
		}
	}
	// Keep every message inside the declared data section, not the CRC or any
	// concatenated bytes after this FIT sequence.
	data = data[:dataEnd]

	var definitions [16]fitDefinition
	var defined [16]bool
	var points []trackPoint
	var totals fitTotals
	var lastTimestamp uint32
	haveTimestamp := false
	var lastDistance float64
	haveDistance := false
	offset := headerSize
	for offset < dataEnd {
		header := data[offset]
		offset++
		if header&0x80 != 0 {
			local := (header >> 5) & 0x03
			if !defined[local] {
				return routeSummary{}, errors.New("the FIT file uses an undefined message")
			}
			definition := definitions[local]
			computed := lastTimestamp
			haveComputed := haveTimestamp
			if haveTimestamp {
				shift := uint32(header) & 0x1f
				computed = (lastTimestamp &^ 31) + shift
				if shift < lastTimestamp&31 {
					computed += 32
				}
			}
			next, err := fitDataMessage(data, offset, definition, computed, haveComputed, &lastTimestamp, &haveTimestamp, &lastDistance, &haveDistance, &totals, &points)
			if err != nil {
				return routeSummary{}, err
			}
			offset = next
			continue
		}
		if header&0x40 != 0 {
			local := header & 0x0f
			definition, next, err := fitDefinitionMessage(data, offset, header&0x20 != 0)
			if err != nil {
				return routeSummary{}, err
			}
			definitions[local], defined[local] = definition, true
			offset = next
			continue
		}
		local := header & 0x0f
		if !defined[local] {
			return routeSummary{}, errors.New("the FIT file uses an undefined message")
		}
		next, err := fitDataMessage(data, offset, definitions[local], 0, false, &lastTimestamp, &haveTimestamp, &lastDistance, &haveDistance, &totals, &points)
		if err != nil {
			return routeSummary{}, err
		}
		offset = next
	}
	var distance, duration *float64
	if haveDistance {
		distance = &lastDistance
	} else if totals.distance > 0 {
		distance = &totals.distance
	}
	if totals.duration > 0 {
		duration = &totals.duration
	}
	return summarizeTrack("fit", points, distance, duration, totals.start, now)
}

func fitDefinitionMessage(data []byte, offset int, developer bool) (fitDefinition, int, error) {
	if offset+5 > len(data) {
		return fitDefinition{}, 0, errors.New("the FIT definition is truncated")
	}
	offset++ // reserved
	architecture := data[offset]
	offset++
	var order binary.ByteOrder = binary.LittleEndian
	if architecture == 1 {
		order = binary.BigEndian
	} else if architecture != 0 {
		return fitDefinition{}, 0, errors.New("the FIT architecture is invalid")
	}
	offset += 2 // global message number; only record messages are interpreted
	global := order.Uint16(data[offset-2 : offset])
	fieldCount := int(data[offset])
	offset++
	if offset+fieldCount*3 > len(data) {
		return fitDefinition{}, 0, errors.New("the FIT field definitions are truncated")
	}
	definition := fitDefinition{global: global, order: order, fields: make([]fitFieldDef, 0, fieldCount)}
	for range fieldCount {
		definition.fields = append(definition.fields, fitFieldDef{num: data[offset], size: data[offset+1], baseType: data[offset+2]})
		offset += 3
	}
	if developer {
		if offset >= len(data) {
			return fitDefinition{}, 0, errors.New("the FIT developer definitions are truncated")
		}
		devCount := int(data[offset])
		offset++
		if offset+devCount*3 > len(data) {
			return fitDefinition{}, 0, errors.New("the FIT developer definitions are truncated")
		}
		definition.devFields = make([]fitFieldDef, 0, devCount)
		for range devCount {
			definition.devFields = append(definition.devFields, fitFieldDef{num: data[offset], size: data[offset+1], baseType: data[offset+2]})
			offset += 3
		}
	}
	return definition, offset, nil
}

func fitDataMessage(data []byte, offset int, definition fitDefinition, computed uint32, haveComputed bool, lastTimestamp *uint32, haveTimestamp *bool, lastDistance *float64, haveDistance *bool, totals *fitTotals, points *[]trackPoint) (int, error) {
	end := offset + definition.dataSize()
	if end > len(data) {
		return 0, errors.New("the FIT data message is truncated")
	}
	var lat, lon float64
	var altitude float64
	var hasAltitude, hasLat, hasLon bool
	var timestamp uint32
	var hasTimestampField bool
	var distance float64
	var hasDistanceField bool
	for _, field := range definition.fields {
		fieldData := data[offset : offset+int(field.size)]
		offset += int(field.size)
		value, valid := fitFieldValue(fieldData, field.baseType, definition.order)
		if !valid {
			continue
		}
		if field.num == 253 {
			if number, ok := value.(uint32); ok && number >= fitAbsoluteMin {
				timestamp, hasTimestampField = number, true
				*lastTimestamp, *haveTimestamp = number, true
			}
			continue
		}
		if definition.global == 18 {
			switch field.num {
			case 2:
				if number, ok := value.(uint32); ok && number >= fitAbsoluteMin {
					totals.start = time.Unix(int64(number)+fitEpochOffset, 0).UTC()
				}
			case 7:
				if number, ok := value.(uint32); ok && !totals.haveTimer {
					totals.duration = float64(number) / 1000
				}
			case 8:
				if number, ok := value.(uint32); ok {
					totals.duration = float64(number) / 1000
					totals.haveTimer = true
				}
			case 9:
				if number, ok := value.(uint32); ok {
					totals.distance = float64(number) / 100
				}
			}
			continue
		}
		if definition.global != 20 {
			continue
		}
		switch field.num {
		case 0:
			if number, ok := value.(int32); ok {
				lat = float64(number) * (180.0 / 2147483648.0)
				hasLat = true
			}
		case 1:
			if number, ok := value.(int32); ok {
				lon = float64(number) * (180.0 / 2147483648.0)
				hasLon = true
			}
		case 2:
			if number, ok := value.(uint16); ok {
				altitude = float64(number)/5 - 500
				hasAltitude = true
			}
		case 78:
			if number, ok := value.(uint32); ok {
				altitude = float64(number)/5 - 500
				hasAltitude = true
			}
		case 5:
			if number, ok := value.(uint32); ok {
				distance = float64(number) / 100
				hasDistanceField = true
			}
		}
	}
	offset = end
	if hasDistanceField {
		*lastDistance, *haveDistance = distance, true
	}
	// A compressed timestamp may either come from the header or from an
	// explicit timestamp field in the data message. A point without either
	// still contributes geometry; it just has no start time.
	var pointTime time.Time
	if hasTimestampField {
		*lastTimestamp, *haveTimestamp = timestamp, true
		pointTime = time.Unix(int64(timestamp)+fitEpochOffset, 0).UTC()
	} else if haveComputed {
		*lastTimestamp, *haveTimestamp = computed, true
		pointTime = time.Unix(int64(computed)+fitEpochOffset, 0).UTC()
	}
	if definition.global == 20 && hasLat && hasLon && validCoordinate(lat, lon) {
		point := trackPoint{HasPos: true, Lat: lat, Lon: lon, At: pointTime}
		if hasAltitude {
			point.Ele, point.HasEle = altitude, true
		}
		if len(*points) >= maxTrackPoints {
			return 0, errors.New("the FIT file contains too many track points")
		}
		*points = append(*points, point)
	}
	return offset, nil
}

func fitFieldValue(data []byte, baseType byte, order binary.ByteOrder) (any, bool) {
	switch baseType & 0x1F {
	case 0, 2, 10, 13:
		if len(data) != 1 {
			return nil, false
		}
		if data[0] == 0xFF || ((baseType&0x1F) == 10 && data[0] == 0) {
			return nil, false
		}
		return data[0], true
	case 1:
		if len(data) != 1 || data[0] == 0x7F {
			return nil, false
		}
		return int8(data[0]), true
	case 3:
		if len(data) != 2 {
			return nil, false
		}
		value := int16(order.Uint16(data))
		return value, value != 0x7FFF
	case 4, 11:
		if len(data) != 2 {
			return nil, false
		}
		value := order.Uint16(data)
		return value, value != 0xFFFF && ((baseType&0x1F) != 11 || value != 0)
	case 5:
		if len(data) != 4 {
			return nil, false
		}
		value := int32(order.Uint32(data))
		return value, value != 0x7FFFFFFF
	case 6, 12:
		if len(data) != 4 {
			return nil, false
		}
		value := order.Uint32(data)
		return value, value != 0xFFFFFFFF && ((baseType&0x1F) != 12 || value != 0)
	case 8:
		if len(data) != 4 || order.Uint32(data) == 0xFFFFFFFF {
			return nil, false
		}
		return math.Float32frombits(order.Uint32(data)), true
	case 9:
		if len(data) != 8 || order.Uint64(data) == 0xFFFFFFFFFFFFFFFF {
			return nil, false
		}
		return math.Float64frombits(order.Uint64(data)), true
	default:
		return nil, false
	}
}

func fitCRC(data []byte) uint16 {
	table := [16]uint16{0x0000, 0xCC01, 0xD801, 0x1400, 0xF001, 0x3C00, 0x2800, 0xE401, 0xA001, 0x6C00, 0x7800, 0xB401, 0x5000, 0x9C01, 0x8801, 0x4400}
	var crc uint16
	for _, b := range data {
		tmp := table[crc&0xF]
		crc = (crc >> 4) & 0x0FFF
		crc = crc ^ tmp ^ table[b&0xF]
		tmp = table[crc&0xF]
		crc = (crc >> 4) & 0x0FFF
		crc = crc ^ tmp ^ table[(b>>4)&0xF]
	}
	return crc
}
