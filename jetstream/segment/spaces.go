package segment

// spaceDictionary retains its buffers between flushes. ID 0 always denotes
// the public namespace, including blocks that contain only private rows.
type spaceDictionary struct {
	ids    []uint32
	table  []string
	byName map[string]uint32
}

func (s *spaceDictionary) init(capacity int) {
	s.ids = make([]uint32, 0, capacity)
	s.table = []string{""}
	s.byName = map[string]uint32{"": 0}
}

func (s *spaceDictionary) append(space string) {
	id, ok := s.byName[space]
	if !ok {
		id = uint32(len(s.table))
		s.table = append(s.table, space)
		s.byName[space] = id
	}
	s.ids = append(s.ids, id)
}

func (s *spaceDictionary) reset() {
	if s.byName == nil {
		return
	}
	s.ids = s.ids[:0]
	clear(s.table[1:])
	s.table = s.table[:1]
	clear(s.byName)
	s.byName[""] = 0
}
