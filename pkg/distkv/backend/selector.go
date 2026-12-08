package backend

type Selector interface {
	selector()
}

type MultiKeySelector struct {
	Keys [][]byte
}

type RangeSelector struct {
	Start []byte
	End   []byte
	Limit uint
}

func (mks MultiKeySelector) selector() {}
func (rs RangeSelector) selector()     {}
