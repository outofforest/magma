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
func (v *View) Get[E any, ID memdb.IDConstraint](id ID) (E, bool) {
	return v.first[E](Options{indexID: memdb.IDIndexID, indexArgs: []any{id}})
}

// First returns pointer to the first object matching indexed values.
func (v *View) First[E any](index memdb.Index, args ...any) (E, bool) {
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
func (v *View) Iterate[E any](optFuncs ...OptionFunc) iter.Seq[E] {
	opts := buildOptions(optFuncs)

	it, kind := v.createIterator[E](opts)
	var itf eclipse.IteratorFunc
	if opts.filterFactory != nil {
		itf = eclipse.Iterator(opts.filterFactory)(opts.filterShift, it.Position())
	}

	if itf == nil {
		if kind == reflect.Pointer {
			return func(yield func(e E) bool) {
				for pointer := it.Next(); pointer != defaultPointer; pointer = it.Next() {
					if !yield(*(*E)(unsafe.Pointer(&pointer))) {
						return
					}
				}
			}
		}
		return func(yield func(e E) bool) {
			for pointer := it.Next(); pointer != defaultPointer; pointer = it.Next() {
				if !yield(*(*E)(pointer)) {
					return
				}
			}
		}
	}

	if kind == reflect.Pointer {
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
				if !yield(*(*E)(unsafe.Pointer(&pointer))) {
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

// Iterator returns iterator iterating over pointers to entities matching index in forward direction.
func (v *View) Iterator[E any](optFuncs ...OptionFunc) func() (E, bool) {
	opts := buildOptions(optFuncs)

	it, kind := v.createIterator[E](opts)

	var itf eclipse.IteratorFunc
	if opts.filterFactory != nil {
		itf = eclipse.Iterator(opts.filterFactory)(opts.filterShift, it.Position())
	}

	if itf == nil {
		if kind == reflect.Pointer {
			return func() (E, bool) {
				pointer := it.Next()
				if pointer == defaultPointer {
					var e E
					return e, false
				}

				return *(*E)(unsafe.Pointer(&pointer)), true
			}
		}

		return func() (E, bool) {
			pointer := it.Next()
			if pointer == defaultPointer {
				var e E
				return e, false
			}

			return *(*E)(pointer), true
		}
	}

	if kind == reflect.Pointer {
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

			return *(*E)(unsafe.Pointer(&pointer)), true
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

var defaultPointer unsafe.Pointer

func (v *View) first[E any](opts Options) (E, bool) {
	t := reflect.TypeFor[E]()
	kind := t.Kind()
	if kind == reflect.Pointer {
		t = t.Elem()
	}

	typeDef, exists := v.byType[t]
	if !exists {
		panic(errors.Errorf("type %s not defined", t))
	}

	pointer, err := v.tx.First(typeDef.TableID, opts.indexID, opts.indexArgs...)
	if err != nil {
		panic(errors.WithStack(err))
	}

	if pointer == defaultPointer {
		var e E
		return e, false
	}

	if kind == reflect.Pointer {
		return *(*E)(unsafe.Pointer(&pointer)), true
	}
	return *(*E)(pointer), true
}

func (v *View) createIterator[E any](opts Options) (*iradix.Iterator[unsafe.Pointer], reflect.Kind) {
	t := reflect.TypeFor[E]()
	kind := t.Kind()
	if kind == reflect.Pointer {
		t = t.Elem()
	}
	typeDef, exists := v.byType[t]
	if !exists {
		panic(errors.Errorf("type %s not defined", t))
	}

	it, err := v.tx.Iterator(typeDef.TableID, opts.indexID, opts.indexArgs...)
	if err != nil {
		panic(errors.WithStack(err))
	}

	return it, kind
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
