package db

import (
	"iter"
	"reflect"
	"unsafe"

	"github.com/pkg/errors"

	"github.com/outofforest/eclipse"
	"github.com/outofforest/iradix"
	"github.com/outofforest/magma/internal"
	"github.com/outofforest/memdb"
	"github.com/outofforest/memdb/indices"
)

// MissError returns error if entity does not exist.
func MissError[E any](e E, exists bool) (E, error) {
	if exists {
		return e, nil
	}

	t := reflect.TypeFor[E]()
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return e, errors.Errorf("entity of type %s not found", t)
}

// EntityRef encapsulates entity and exposes it as a value or pointer.
type EntityRef[E any] struct {
	e *E
}

// Value exposes entity by value.
func (er EntityRef[E]) Value() (E, bool) {
	if er.e == nil {
		var e E
		return e, false
	}
	return *er.e, true
}

// Pointer exposes entity by pointer.
func (er EntityRef[E]) Pointer() (*E, bool) {
	return er.e, er.e != nil
}

// EntityRefIterate iterates over entities.
type EntityRefIterate[E any] struct {
	v    *View
	opts Options
}

// Values iterates over entity values.
func (eri EntityRefIterate[E]) Values() iter.Seq[E] {
	it := eri.v.createIterator[E](eri.opts)

	var itf eclipse.IteratorFunc
	if eri.opts.filterFactory != nil {
		itf = eclipse.Iterator(eri.opts.filterFactory)(eri.opts.filterShift, it.Position())
	}

	if itf == nil {
		return func(yield func(e E) bool) {
			for pointer := it.Next(); pointer != defaultPointer; pointer = it.Next() {
				if !yield(*(*E)(pointer)) {
					return
				}
			}
		}
	}

	return func(yield func(e E) bool) {
		for {
			i, ok := itf()
			if !ok {
				return
			}
			if i > it.Position() {
				it.Forward(i - it.Position())
			}
			pointer := it.Next()
			if pointer == defaultPointer {
				return
			}

			if !yield(*(*E)(pointer)) {
				return
			}
		}
	}
}

// Pointers iterates over entity pointers.
func (eri EntityRefIterate[E]) Pointers() iter.Seq[*E] {
	it := eri.v.createIterator[E](eri.opts)

	var itf eclipse.IteratorFunc
	if eri.opts.filterFactory != nil {
		itf = eclipse.Iterator(eri.opts.filterFactory)(eri.opts.filterShift, it.Position())
	}

	if itf == nil {
		return func(yield func(e *E) bool) {
			for pointer := it.Next(); pointer != defaultPointer; pointer = it.Next() {
				if !yield((*E)(pointer)) {
					return
				}
			}
		}
	}

	return func(yield func(e *E) bool) {
		for {
			i, ok := itf()
			if !ok {
				return
			}
			if i > it.Position() {
				it.Forward(i - it.Position())
			}
			pointer := it.Next()
			if pointer == defaultPointer {
				return
			}

			if !yield((*E)(pointer)) {
				return
			}
		}
	}
}

// EntityRefIterator iterates over entities.
type EntityRefIterator[E any] struct {
	v    *View
	opts Options
}

// Values iterates over entity values.
func (eri EntityRefIterator[E]) Values() func() (E, bool) {
	it := eri.v.createIterator[E](eri.opts)

	var itf eclipse.IteratorFunc
	if eri.opts.filterFactory != nil {
		itf = eclipse.Iterator(eri.opts.filterFactory)(eri.opts.filterShift, it.Position())
	}

	if itf == nil {
		return func() (E, bool) {
			pointer := it.Next()
			if pointer == defaultPointer {
				var e E
				return e, false
			}
			return *(*E)(pointer), true
		}
	}

	return func() (E, bool) {
		i, ok := itf()
		if !ok {
			var e E
			return e, false
		}
		if i > it.Position() {
			it.Forward(i - it.Position())
		}

		pointer := it.Next()
		if pointer == defaultPointer {
			var e E
			return e, false
		}

		return *(*E)(pointer), true
	}
}

// Pointers iterates over entity pointers.
func (eri EntityRefIterator[E]) Pointers() func() (*E, bool) {
	it := eri.v.createIterator[E](eri.opts)

	var itf eclipse.IteratorFunc
	if eri.opts.filterFactory != nil {
		itf = eclipse.Iterator(eri.opts.filterFactory)(eri.opts.filterShift, it.Position())
	}

	if itf == nil {
		return func() (*E, bool) {
			pointer := it.Next()
			if pointer == defaultPointer {
				return nil, false
			}
			return (*E)(pointer), true
		}
	}

	return func() (*E, bool) {
		i, ok := itf()
		if !ok {
			return nil, false
		}
		if i > it.Position() {
			it.Forward(i - it.Position())
		}

		pointer := it.Next()
		if pointer == defaultPointer {
			return nil, false
		}

		return (*E)(pointer), true
	}
}

// View represents non-persistent view of the DB.
// It is possible to modify the entities inside view,
// but those changes cannot be committed. They are always loca
// to this view only.
type View struct {
	tx     *memdb.Txn
	byType map[reflect.Type]internal.TypeInfo
}

// NewView creates new viewable representation of DB.
func NewView(tx *memdb.Txn, byType map[reflect.Type]internal.TypeInfo) *View {
	return &View{
		tx:     tx,
		byType: byType,
	}
}

// Set sets the entity inside view.
func (v *View) Set(o any) {
	internal.Insert(v.tx, o, v.byType)
}

// Get returns entity by ID.
func (v *View) Get[E any, ID memdb.IDConstraint](id ID) EntityRef[E] {
	return v.first[E](Options{indexID: memdb.IDIndexID, indexArgs: []any{id}})
}

// First returns pointer to the first object matching indexed values.
func (v *View) First[E any](index indices.Index[E], args ...any) EntityRef[E] {
	return v.first[E](Options{indexID: index.ID(), indexArgs: args})
}

// Options stores iterator options.
type Options struct {
	indexID       uint64
	indexArgs     []any
	filterFactory eclipse.LabelSourceFactory
	filterShift   uint64
}

// OptionFunc defines function called to set options.
type OptionFunc func(opt *Options)

// WithIndex configures index for iterator.
func WithIndex[E any](index indices.Index[E], args ...any) OptionFunc {
	return func(opt *Options) {
		opt.indexID = index.ID()
		opt.indexArgs = args
	}
}

// WithFilter configures filter for iterator.
func WithFilter(filterFactory eclipse.LabelSourceFactory, shift uint64) OptionFunc {
	return func(opt *Options) {
		opt.filterFactory = filterFactory
		opt.filterShift = shift
	}
}

// Iterate iterates over pointers to entities matching index in forward direction.
func (v *View) Iterate[E any](optFuncs ...OptionFunc) EntityRefIterate[E] {
	return EntityRefIterate[E]{v: v, opts: buildOptions(optFuncs)}
}

// Iterator returns iterator iterating over pointers to entities matching index in forward direction.
func (v *View) Iterator[E any](optFuncs ...OptionFunc) EntityRefIterator[E] {
	return EntityRefIterator[E]{v: v, opts: buildOptions(optFuncs)}
}

var defaultPointer unsafe.Pointer

func (v *View) first[E any](opts Options) EntityRef[E] {
	t := reflect.TypeFor[E]()
	typeDef, exists := v.byType[t]
	if !exists {
		panic(errors.Errorf("type %s not defined", t))
	}

	pointer, err := v.tx.First(typeDef.TableID, opts.indexID, opts.indexArgs...)
	if err != nil {
		panic(errors.WithStack(err))
	}

	if pointer == defaultPointer {
		return EntityRef[E]{}
	}
	return EntityRef[E]{e: (*E)(pointer)}
}

func (v *View) createIterator[E any](opts Options) *iradix.Iterator[unsafe.Pointer] {
	t := reflect.TypeFor[E]()
	typeDef, exists := v.byType[t]
	if !exists {
		panic(errors.Errorf("type %s not defined", t))
	}

	it, err := v.tx.Iterator(typeDef.TableID, opts.indexID, opts.indexArgs...)
	if err != nil {
		panic(errors.WithStack(err))
	}

	return it
}

func buildOptions(optFuncs []OptionFunc) Options {
	opts := Options{
		indexID: memdb.IDIndexID,
	}
	for _, optFunc := range optFuncs {
		optFunc(&opts)
	}

	return opts
}
