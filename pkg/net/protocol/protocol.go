package protocol

var MaxFrameSize int = 1024 * 16 // 16 kB

// Frame types
const (
	FrameHeader uint32 = iota
	FrameData
	FrameClose
)

// TLV types
const (
	TlvMore uint16 = iota
)
