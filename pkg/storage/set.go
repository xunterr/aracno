package storage

type Set[K any, V any] interface {
	Get(key K) (V, error)
	Set(key K, val V) error
	Delete(key K) error
}

type InmemSet[K string, V any] struct {
	m map[K]V
}

func NewInmemSet[K string, V any]() *InmemSet[K, V] {
	return &InmemSet[K, V]{m: make(map[K]V)}
}

func (is *InmemSet[K, V]) Get(key K) (V, error) {
	v, ok := is.m[key]
	if !ok {
		return *new(V), &NoSuchKeyError{Key: string(key)}
	}
	return v, nil
}

func (is *InmemSet[K, V]) Set(key K, val V) error {
	is.m[key] = val
	return nil
}

func (is *InmemSet[K, V]) Delete(key K) error {
	delete(is.m, key)
	return nil
}
