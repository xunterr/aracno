package storage

type ForwardIterator[K, V any] interface {
	Key() (K, bool)
	Value() (V, bool)

	Valid() bool
	Err() error
	Close()

	Next()
}

type Iterator[K, V any] interface {
	ForwardIterator[K, V]
	Seek(K)
	First()
	Last()
}
