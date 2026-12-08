package storage

type Queue[T any] interface {
	Push(T) error
	Peek() (T, error)
	Pop() (T, error)
	Len() int
}

type InMemoryQueue[T any] []T

func NewInmemQueue[T any]() *InMemoryQueue[T] {
	return &InMemoryQueue[T]{}
}

func (q *InMemoryQueue[T]) Push(el T) error {
	*q = append(*q, el)
	return nil
}

func (q *InMemoryQueue[T]) Peek() (T, error) {
	if len(*q) == 0 {
		return *new(T), ErrNoNextItem
	}
	return (*q)[0], nil
}

func (q *InMemoryQueue[T]) Pop() (T, error) {
	if len(*q) == 0 {
		return *new(T), ErrNoNextItem
	}

	val := (*q)[0]

	*q = (*q)[1:len(*q)]

	return val, nil
}

func (q *InMemoryQueue[T]) Len() int {
	return len(*q)
}
