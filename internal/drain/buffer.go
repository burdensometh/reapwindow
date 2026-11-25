package drain

// buffer keeps a suffix of a byte stream, including arbitrary binary bytes.
type buffer struct {
	data []byte
	pos  int
	size int
}

func (r *buffer) push(data []byte) {
	if len(r.data) == 0 {
		return
	}
	if len(data) >= len(r.data) {
		copy(r.data, data[len(data)-len(r.data):])
		r.pos = 0
		r.size = len(r.data)
		return
	}
	first := copy(r.data[r.pos:], data)
	copy(r.data, data[first:])
	r.pos = (r.pos + len(data)) % len(r.data)
	r.size = min(r.size+len(data), len(r.data))
}

func (r *buffer) read() []byte {
	result := make([]byte, r.size)
	if r.size < len(r.data) {
		copy(result, r.data[:r.size])
		return result
	}
	first := copy(result, r.data[r.pos:])
	copy(result[first:], r.data[:r.pos])
	return result
}
