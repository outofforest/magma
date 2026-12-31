package client

import (
	"strings"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/outofforest/eclipse"
	"github.com/outofforest/magma/db"
	"github.com/outofforest/magma/integration/entities"
	"github.com/outofforest/memdb"
	"github.com/outofforest/memdb/indices"
	"github.com/outofforest/qa"
)

var cfg = NewTestConfig(entities.NewMarshaller())

func withIndices(config Config, indices ...memdb.Index) Config {
	config.Indices = append(append([]memdb.Index{}, config.Indices...), indices...)
	return config
}

func TestEntityCreation(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)
	c := NewTestClient(t, cfg, 0, nil)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}
	acc2 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First2",
		LastName:  "Last2",
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		_, exists := tx.View().Get[entities.Account](acc1.ID).Value()
		requireT.False(exists)

		requireT.NoError(tx.Set(acc1))

		acc, exists := tx.View().Get[entities.Account](acc1.ID).Value()
		requireT.True(exists)
		requireT.Equal(acc1, acc)

		accP, exists := tx.View().Get[entities.Account](acc1.ID).Pointer()
		requireT.True(exists)
		requireT.Equal(acc1, *accP)

		return nil
	}))

	acc1.Revision = 1

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		acc, exists := tx.View().Get[entities.Account](acc1.ID).Value()
		requireT.True(exists)
		requireT.Equal(acc1, acc)

		requireT.NoError(tx.Set(acc2))

		acc, exists = tx.View().Get[entities.Account](acc2.ID).Value()
		requireT.True(exists)
		requireT.Equal(acc2, acc)

		return nil
	}))

	acc2.Revision = 1
	v := c.View()

	acc, exists := v.Get[entities.Account](acc1.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc, acc1)

	acc, exists = v.Get[entities.Account](acc2.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc, acc2)
}

func TestEntityUpdate(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)
	c := NewTestClient(t, cfg, 0, nil)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}
	acc2 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First2",
		LastName:  "Last2",
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.Set(acc2))

		return nil
	}))

	acc1.Revision = 1
	acc2.Revision = 1

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		acc, exists := tx.View().Get[entities.Account](acc1.ID).Value()
		requireT.True(exists)
		requireT.Equal(acc1, acc)

		acc.FirstName = "AAA"
		requireT.NoError(tx.Set(acc))

		accc, exists := tx.View().Get[entities.Account](acc1.ID).Value()
		requireT.True(exists)
		requireT.Equal(accc, acc)

		acc, exists = tx.View().Get[entities.Account](acc2.ID).Value()
		requireT.True(exists)
		requireT.Equal(acc2, acc)

		acc.FirstName = "BBB"
		requireT.NoError(tx.Set(acc))

		accc, exists = tx.View().Get[entities.Account](acc2.ID).Value()
		requireT.True(exists)
		requireT.Equal(accc, acc)

		return nil
	}))

	acc1.Revision = 2
	acc1.FirstName = "AAA"
	acc2.Revision = 2
	acc2.FirstName = "BBB"
	v := c.View()

	acc, exists := v.Get[entities.Account](acc1.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc1, acc)

	acc, exists = v.Get[entities.Account](acc2.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, acc)
}

func TestFailingTransaction(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	err := errors.New("error")
	requireT.ErrorIs(NewTestClient(t, cfg, 0, nil).NewTransactor().
		Tx(ctx, func(tx db.Tx) error {
			return err
		}), err)
}

func TestFieldIndexString(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewFieldIndex(&acc, &acc.LastName)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last21",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()
	acc, exists := v.First[entities.Account](indexLastName).Value()
	requireT.True(exists)
	requireT.Equal(accs[1], acc)

	accP, exists := v.First[entities.Account](indexLastName).Pointer()
	requireT.True(exists)
	requireT.Equal(accs[1], *accP)

	acc, exists = v.First[entities.Account](indexLastName, "Last2").Value()
	requireT.True(exists)
	requireT.Equal(accs[0], acc)

	_, exists = v.First[entities.Account](indexLastName, "La").Value()
	requireT.False(exists)

	i := 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName)).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[1], acc)
		case 1:
			requireT.Equal(accs[0], acc)
		case 2:
			requireT.Equal(accs[2], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(3, i)

	i = 0
	for accP := range v.Iterate[entities.Account](db.WithIndex(indexLastName)).Pointers() {
		switch i {
		case 0:
			requireT.Equal(accs[1], *accP)
		case 1:
			requireT.Equal(accs[0], *accP)
		case 2:
			requireT.Equal(accs[2], *accP)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(3, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName, "Last1")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[1], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(1, i)

	for range v.Iterate[entities.Account](db.WithIndex(indexLastName, "Missing")).Values() {
		requireT.Fail("nothing should be returned")
	}

	it := v.Iterator[entities.Account](db.WithIndex(indexLastName)).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)

	itP := v.Iterator[entities.Account](db.WithIndex(indexLastName)).Pointers()
	accP, ok = itP()
	requireT.True(ok)
	requireT.Equal(accs[1], *accP)
	accP, ok = itP()
	requireT.True(ok)
	requireT.Equal(accs[0], *accP)
	accP, ok = itP()
	requireT.True(ok)
	requireT.Equal(accs[2], *accP)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Missing")).Values()
	_, ok = it()
	requireT.False(ok)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName, memdb.From, "Last2")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[0], acc)
		case 1:
			requireT.Equal(accs[2], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(2, i)

	for range v.Iterate[entities.Account](db.WithIndex(indexLastName, memdb.From, "Missing")).Values() {
		requireT.Fail("nothing should be returned")
	}

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, memdb.From)).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, memdb.From, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, memdb.From, "Missing")).Values()
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexPrefix(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewFieldIndex(&acc, indices.Prefixed(&acc.LastName))

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last21",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last3",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()

	it := v.Iterator[entities.Account](db.WithIndex(indexLastName, "Las")).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[3], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexBool(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Bool)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:   memdb.NewID[memdb.ID](),
			Bool: true,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Bool: false,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[1], e)

	e, exists = v.First[entities.Fields](index, true).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	e, exists = v.First[entities.Fields](index, false).Value()
	requireT.True(exists)
	requireT.Equal(es[1], e)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, true)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From, true)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexTime(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Time)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	time0 := time.Unix(100, 10)
	time1 := time.Unix(10, 20)
	time2 := time.Unix(10, 10)
	time3 := time.Unix(0, 10)
	time4 := time.Unix(-10, 20)
	time5 := time.Unix(-10, 10)
	time6 := time.Unix(-100, 20)

	es := []entities.Fields{
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time0,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time1,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time2,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time3,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time4,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time5,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Time: time6,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[6], e)

	e, exists = v.First[entities.Fields](index, time4).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, time1).Value()
	requireT.True(exists)
	requireT.Equal(es[1], e)

	_, exists = v.First[entities.Fields](index, time.Time{}).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[6], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[5], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, time3)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[6], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[5], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From, time3)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexInt8(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = int8

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Int8)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:   memdb.NewID[memdb.ID](),
			Int8: 100,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Int8: 10,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Int8: 0,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Int8: -10,
		},
		{
			ID:   memdb.NewID[memdb.ID](),
			Int8: -100,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(-100)).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexInt16(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = int16

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Int16)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:    memdb.NewID[memdb.ID](),
			Int16: 100,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int16: 10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int16: 0,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int16: -10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int16: -100,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(-100)).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexInt32(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = int32

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Int32)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:    memdb.NewID[memdb.ID](),
			Int32: 100,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int32: 10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int32: 0,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int32: -10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int32: -100,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(-100)).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexInt64(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = int64

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Int64)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:    memdb.NewID[memdb.ID](),
			Int64: 100,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int64: 10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int64: 0,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int64: -10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Int64: -100,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(-100)).Value()
	requireT.True(exists)
	requireT.Equal(es[4], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[4], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[3], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexUInt8(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = uint8

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Uint8)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:    memdb.NewID[memdb.ID](),
			Uint8: 100,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Uint8: 10,
		},
		{
			ID:    memdb.NewID[memdb.ID](),
			Uint8: 0,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[2], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexUInt16(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = uint16

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Uint16)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint16: 100,
		},
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint16: 10,
		},
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint16: 0,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[2], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexUInt32(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = uint32

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Uint32)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint32: 100,
		},
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint32: 10,
		},
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint32: 0,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[2], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexUInt64(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	type intType = uint64

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.Uint64)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint64: 100,
		},
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint64: 10,
		},
		{
			ID:     memdb.NewID[memdb.ID](),
			Uint64: 0,
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[2], e)

	e, exists = v.First[entities.Fields](index, intType(100)).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, intType(1)).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From)).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, memdb.From, intType(10))).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)
}

func TestFieldIndexID(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var e entities.Fields
	index := indices.NewFieldIndex(&e, &e.EntityID)

	c := NewTestClient(t, withIndices(cfg, index), 0, nil)

	es := []entities.Fields{
		{
			ID:       memdb.NewID[memdb.ID](),
			EntityID: entities.AccountID{0x02},
		},
		{
			ID:       memdb.NewID[memdb.ID](),
			EntityID: entities.AccountID{0x00, 0x01},
		},
		{
			ID:       memdb.NewID[memdb.ID](),
			EntityID: entities.AccountID{0x00, 0x00},
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, e := range es {
			requireT.NoError(tx.Set(e))
		}
		return nil
	}))

	for i := range es {
		es[i].Revision = 1
	}

	v := c.View()
	e, exists := v.First[entities.Fields](index).Value()
	requireT.True(exists)
	requireT.Equal(es[2], e)

	e, exists = v.First[entities.Fields](index, entities.AccountID{0x02}).Value()
	requireT.True(exists)
	requireT.Equal(es[0], e)

	_, exists = v.First[entities.Fields](index, entities.AccountID{0x03}).Value()
	requireT.False(exists)

	it := v.Iterator[entities.Fields](db.WithIndex(index)).Values()
	e, ok := it()
	requireT.True(ok)
	requireT.Equal(es[2], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[0], e)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Fields](db.WithIndex(index, entities.AccountID{0x00, 0x01})).Values()
	e, ok = it()
	requireT.True(ok)
	requireT.Equal(es[1], e)
	_, ok = it()
	requireT.False(ok)
}

func TestIfIndex(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewIfIndex[entities.Account](
		indices.NewFieldIndex(&acc, &acc.LastName),
		func(acc *entities.Account) bool {
			return acc.FirstName == "First1"
		},
	)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last3",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last2",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()
	acc, exists := v.First[entities.Account](indexLastName).Value()
	requireT.True(exists)
	requireT.Equal(accs[2], acc)

	acc, exists = v.First[entities.Account](indexLastName, "Last2").Value()
	requireT.True(exists)
	requireT.Equal(accs[2], acc)

	_, exists = v.First[entities.Account](indexLastName, "Missing").Value()
	requireT.False(exists)

	i := 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName)).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[2], acc)
		case 1:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(2, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName, "Last3")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(1, i)

	for range v.Iterate[entities.Account](db.WithIndex(indexLastName, "Missing")).Values() {
		requireT.Fail("nothing should be returned")
	}

	it := v.Iterator[entities.Account](db.WithIndex(indexLastName)).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Missing")).Values()
	_, ok = it()
	requireT.False(ok)
}

func TestIfIndexWhenEntityIsExcludedAfterUpdate(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	acc := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}

	indexLastName := indices.NewIfIndex[entities.Account](
		indices.NewFieldIndex(&acc, &acc.LastName),
		func(acc *entities.Account) bool {
			return acc.FirstName == "First1"
		},
	)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc))
		return nil
	}))

	v := c.View()
	acc, exists := v.First[entities.Account](indexLastName).Value()
	requireT.True(exists)

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		acc.FirstName = "First2"
		requireT.NoError(tx.Set(acc))
		return nil
	}))

	v = c.View()
	_, exists = v.First[entities.Account](indexLastName).Value()
	requireT.False(exists)
}

func TestMultiIndex(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexName := indices.NewMultiIndex(
		indices.NewFieldIndex(&acc, &acc.LastName),
		indices.NewFieldIndex(&acc, &acc.FirstName),
	)

	c := NewTestClient(t, withIndices(cfg, indexName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First",
			LastName:  "Last",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "st",
			LastName:  "La",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()
	acc, exists := v.First[entities.Account](indexName).Value()
	requireT.True(exists)
	requireT.Equal(accs[4], acc)

	acc, exists = v.First[entities.Account](indexName, "Last2").Value()
	requireT.True(exists)
	requireT.Equal(accs[1], acc)

	acc, exists = v.First[entities.Account](indexName, "Last").Value()
	requireT.True(exists)
	requireT.Equal(accs[3], acc)

	acc, exists = v.First[entities.Account](indexName, "La").Value()
	requireT.True(exists)
	requireT.Equal(accs[4], acc)

	_, exists = v.First[entities.Account](indexName, "Las").Value()
	requireT.False(exists)

	acc, exists = v.First[entities.Account](indexName, "Last2", "First3").Value()
	requireT.True(exists)
	requireT.Equal(accs[0], acc)

	_, exists = v.First[entities.Account](indexName, "Last2", "Fir").Value()
	requireT.False(exists)

	i := 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexName)).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[4], acc)
		case 1:
			requireT.Equal(accs[3], acc)
		case 2:
			requireT.Equal(accs[2], acc)
		case 3:
			requireT.Equal(accs[1], acc)
		case 4:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(5, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexName, "Last2")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[1], acc)
		case 1:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(2, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexName, "Last2", "First2")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[1], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(1, i)

	for range v.Iterate[entities.Account](db.WithIndex(indexName, "Las")).Values() {
		requireT.Fail("nothing should be returned")
	}

	for range v.Iterate[entities.Account](db.WithIndex(indexName, "Last2", "Fir")).Values() {
		requireT.Fail("nothing should be returned")
	}

	it := v.Iterator[entities.Account](db.WithIndex(indexName)).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[4], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[3], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "Last2", "First3")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "Las")).Values()
	_, ok = it()
	requireT.False(ok)
}

func TestMultiIfIndex(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexName := indices.NewMultiIndex(
		indices.NewIfIndex[entities.Account](
			indices.NewFieldIndex(&acc, &acc.LastName), func(e *entities.Account) bool {
				return strings.HasPrefix(e.LastName, "A")
			}),
		indices.NewIfIndex[entities.Account](
			indices.NewFieldIndex(&acc, &acc.FirstName), func(e *entities.Account) bool {
				return strings.HasPrefix(e.FirstName, "B")
			}),
	)

	c := NewTestClient(t, withIndices(cfg, indexName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "C1",
			LastName:  "A1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "B2",
			LastName:  "C2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "B1",
			LastName:  "A1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "B2",
			LastName:  "A2",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()

	it := v.Iterator[entities.Account](db.WithIndex(indexName)).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[3], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "A1", "B1")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "A2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[3], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "B1", "A1")).Values()
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "B1")).Values()
	_, ok = it()
	requireT.False(ok)
}

func TestReverseIndex(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewReverseIndex(indices.NewFieldIndex(&acc, &acc.LastName))

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()
	acc, exists := v.First[entities.Account](indexLastName).Value()
	requireT.True(exists)
	requireT.Equal(accs[0], acc)

	acc, exists = v.First[entities.Account](indexLastName, "Last2").Value()
	requireT.True(exists)
	requireT.Equal(accs[1], acc)

	_, exists = v.First[entities.Account](indexLastName, "Missing").Value()
	requireT.False(exists)

	i := 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName)).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[0], acc)
		case 1:
			requireT.Equal(accs[1], acc)
		case 2:
			requireT.Equal(accs[2], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(3, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexLastName, "Last3")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(1, i)

	for range v.Iterate[entities.Account](db.WithIndex(indexLastName, "Missing")).Values() {
		requireT.Fail("nothing should be returned")
	}

	it := v.Iterator[entities.Account](db.WithIndex(indexLastName)).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexLastName, "Missing")).Values()
	_, ok = it()
	requireT.False(ok)
}

func TestAllFilterPointers(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accs := []entities.Account{
		{
			ID:        entities.AccountID{0x01},
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        entities.AccountID{0x02},
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        entities.AccountID{0x03},
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        entities.AccountID{0x04},
			FirstName: "First4",
			LastName:  "Last4",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	filter := func(startChunkIndex uint64) eclipse.LabelSource {
		requireT.Zero(startChunkIndex)
		var i uint64
		return func(r *eclipse.Chunk) bool {
			if i > 0 {
				return false
			}
			*r = eclipse.Chunk{0b0101}
			return true
		}
	}

	v := c.View()
	iteratedAccs := make([]*entities.Account, 0, len(accs))
	for a := range v.Iterate[entities.Account](db.WithFilter(filter, 0)).Pointers() {
		iteratedAccs = append(iteratedAccs, a)
	}

	requireT.Len(iteratedAccs, 2)
	requireT.Equal(accs[0].ID, iteratedAccs[0].ID)
	requireT.Equal(accs[2].ID, iteratedAccs[1].ID)
}

func TestAllIteratorFilterPointers(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accs := []entities.Account{
		{
			ID:        entities.AccountID{0x01},
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        entities.AccountID{0x02},
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        entities.AccountID{0x03},
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        entities.AccountID{0x04},
			FirstName: "First4",
			LastName:  "Last4",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	filter := func(startChunkIndex uint64) eclipse.LabelSource {
		requireT.Zero(startChunkIndex)
		var i uint64
		return func(r *eclipse.Chunk) bool {
			if i > 0 {
				return false
			}
			*r = eclipse.Chunk{0b0101}
			return true
		}
	}

	v := c.View()
	it := v.Iterator[entities.Account](db.WithFilter(filter, 0)).Pointers()

	a, exists := it()
	requireT.True(exists)
	requireT.NotNil(a)
	requireT.Equal(accs[0].ID, a.ID)

	a, exists = it()
	requireT.True(exists)
	requireT.NotNil(a)
	requireT.Equal(accs[2].ID, a.ID)

	a, exists = it()
	requireT.False(exists)
	requireT.Nil(a)
}

func TestIteratorFilterPointers(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewFieldIndex(&acc, &acc.LastName)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First4",
			LastName:  "Last4",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	filter := func(startChunkIndex uint64) eclipse.LabelSource {
		requireT.Zero(startChunkIndex)
		var i uint64
		return func(r *eclipse.Chunk) bool {
			if i > 0 {
				return false
			}
			*r = eclipse.Chunk{0b0101}
			return true
		}
	}

	v := c.View()
	it := v.Iterator[entities.Account](db.WithFilter(filter, 0), db.WithIndex(indexLastName)).Pointers()

	a, exists := it()
	requireT.True(exists)
	requireT.NotNil(a)
	requireT.Equal(accs[0].ID, a.ID)

	a, exists = it()
	requireT.True(exists)
	requireT.NotNil(a)
	requireT.Equal(accs[2].ID, a.ID)

	a, exists = it()
	requireT.False(exists)
	requireT.Nil(a)
}

func TestIteratorFilterPointersWithOffset(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewFieldIndex(&acc, &acc.LastName)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First4",
			LastName:  "Last4",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	filter := func(startChunkIndex uint64) eclipse.LabelSource {
		requireT.Zero(startChunkIndex)
		var i uint64
		return func(r *eclipse.Chunk) bool {
			if i > 0 {
				return false
			}
			*r = eclipse.Chunk{0b1010}
			return true
		}
	}

	v := c.View()
	it := v.Iterator[entities.Account](db.WithFilter(filter, 0), db.WithIndex(indexLastName, memdb.From, "Last2")).
		Pointers()

	a, exists := it()
	requireT.True(exists)
	requireT.NotNil(a)
	requireT.Equal(accs[1].ID, a.ID)

	a, exists = it()
	requireT.True(exists)
	requireT.NotNil(a)
	requireT.Equal(accs[3].ID, a.ID)

	a, exists = it()
	requireT.False(exists)
	requireT.Nil(a)
}

func TestIterateFilterPointers(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewFieldIndex(&acc, &acc.LastName)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First4",
			LastName:  "Last4",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	filter := func(startChunkIndex uint64) eclipse.LabelSource {
		requireT.Zero(startChunkIndex)
		var i uint64
		return func(r *eclipse.Chunk) bool {
			if i > 0 {
				return false
			}
			*r = eclipse.Chunk{0b0101}
			return true
		}
	}

	v := c.View()
	iteratedAccs := make([]*entities.Account, 0, len(accs))
	for a := range v.Iterate[entities.Account](db.WithFilter(filter, 0), db.WithIndex(indexLastName)).Pointers() {
		iteratedAccs = append(iteratedAccs, a)
	}

	requireT.Len(iteratedAccs, 2)
	requireT.Equal(accs[0].ID, iteratedAccs[0].ID)
	requireT.Equal(accs[2].ID, iteratedAccs[1].ID)
}

func TestIterateFilterPointersWithOffset(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	var acc entities.Account
	indexLastName := indices.NewFieldIndex(&acc, &acc.LastName)

	c := NewTestClient(t, withIndices(cfg, indexLastName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last3",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First4",
			LastName:  "Last4",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	filter := func(startChunkIndex uint64) eclipse.LabelSource {
		requireT.Zero(startChunkIndex)
		var i uint64
		return func(r *eclipse.Chunk) bool {
			if i > 0 {
				return false
			}
			*r = eclipse.Chunk{0b1010}
			return true
		}
	}

	v := c.View()
	iteratedAccs := make([]*entities.Account, 0, len(accs))
	for a := range v.Iterate[entities.Account](db.WithFilter(filter, 0),
		db.WithIndex(indexLastName, memdb.From, "Last2")).Pointers() {
		iteratedAccs = append(iteratedAccs, a)
	}

	requireT.Len(iteratedAccs, 2)
	requireT.Equal(accs[1].ID, iteratedAccs[0].ID)
	requireT.Equal(accs[3].ID, iteratedAccs[1].ID)
}

func TestFuncIndex(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	indexName := indices.NewFuncIndex2(func(acc *entities.Account) (*string, *string) {
		return &acc.LastName, &acc.FirstName
	})

	c := NewTestClient(t, withIndices(cfg, indexName), 0, nil)

	accs := []entities.Account{
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First3",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First2",
			LastName:  "Last2",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First1",
			LastName:  "Last1",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "First",
			LastName:  "Last",
		},
		{
			ID:        memdb.NewID[entities.AccountID](),
			FirstName: "st",
			LastName:  "La",
		},
	}

	requireT.NoError(c.NewTransactor().Tx(ctx, func(tx db.Tx) error {
		for _, acc := range accs {
			requireT.NoError(tx.Set(acc))
		}
		return nil
	}))

	for i := range accs {
		accs[i].Revision = 1
	}

	v := c.View()
	acc, exists := v.First[entities.Account](indexName).Value()
	requireT.True(exists)
	requireT.Equal(accs[4], acc)

	acc, exists = v.First[entities.Account](indexName, "Last2").Value()
	requireT.True(exists)
	requireT.Equal(accs[1], acc)

	acc, exists = v.First[entities.Account](indexName, "Last").Value()
	requireT.True(exists)
	requireT.Equal(accs[3], acc)

	acc, exists = v.First[entities.Account](indexName, "La").Value()
	requireT.True(exists)
	requireT.Equal(accs[4], acc)

	_, exists = v.First[entities.Account](indexName, "Las").Value()
	requireT.False(exists)

	acc, exists = v.First[entities.Account](indexName, "Last2", "First3").Value()
	requireT.True(exists)
	requireT.Equal(accs[0], acc)

	_, exists = v.First[entities.Account](indexName, "Last2", "Fir").Value()
	requireT.False(exists)

	i := 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexName)).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[4], acc)
		case 1:
			requireT.Equal(accs[3], acc)
		case 2:
			requireT.Equal(accs[2], acc)
		case 3:
			requireT.Equal(accs[1], acc)
		case 4:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(5, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexName, "Last2")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[1], acc)
		case 1:
			requireT.Equal(accs[0], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(2, i)

	i = 0
	for acc := range v.Iterate[entities.Account](db.WithIndex(indexName, "Last2", "First2")).Values() {
		switch i {
		case 0:
			requireT.Equal(accs[1], acc)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}
	requireT.Equal(1, i)

	for range v.Iterate[entities.Account](db.WithIndex(indexName, "Las")).Values() {
		requireT.Fail("nothing should be returned")
	}

	for range v.Iterate[entities.Account](db.WithIndex(indexName, "Last2", "Fir")).Values() {
		requireT.Fail("nothing should be returned")
	}

	it := v.Iterator[entities.Account](db.WithIndex(indexName)).Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[4], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[3], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[2], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "Last2")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "Last2", "First3")).Values()
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	it = v.Iterator[entities.Account](db.WithIndex(indexName, "Las")).Values()
	_, ok = it()
	requireT.False(ok)
}

func TestOverrideSingleNonExistingEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accID := memdb.NewID[entities.AccountID]()
	acc := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAA",
		LastName:  "Last",
	}
	acc2 := acc
	acc2.LastName = "Changed"

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc))
		requireT.NoError(tx.Set(acc2))
		return nil
	}))

	acc2.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)
}

func TestOverrideSingleExistingEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accID := memdb.NewID[entities.AccountID]()
	acc := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAA",
		LastName:  "Last",
	}
	acc2 := acc
	acc2.LastName = "BBBBBBBBBBBBB1"
	acc3 := acc
	acc3.LastName = "BBBBBBBBBBBBB2"

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc2))
		requireT.NoError(tx.Set(acc3))
		return nil
	}))

	acc3.Revision += 2

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc3, accAfter)
}

func TestOverrideLastEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First",
		LastName:  "Last",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.Set(acc2))
		requireT.NoError(tx.Set(acc3))
		return nil
	}))

	acc3.Revision++
	acc1.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc3, accAfter)

	accAfter, exists = v.Get[entities.Account](acc1.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc1, accAfter)
}

func TestOverrideFirstEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First",
		LastName:  "Last",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc2))
		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.Set(acc3))
		return nil
	}))

	acc3.Revision++
	acc1.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc3, accAfter)

	accAfter, exists = v.Get[entities.Account](acc1.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc1, accAfter)
}

func TestOverrideMiddleEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc11 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}
	acc12 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First2",
		LastName:  "Last2",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc11))
		requireT.NoError(tx.Set(acc2))
		requireT.NoError(tx.Set(acc12))
		requireT.NoError(tx.Set(acc3))
		return nil
	}))

	acc3.Revision++
	acc11.Revision++
	acc12.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc3, accAfter)

	accAfter, exists = v.Get[entities.Account](acc11.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc11, accAfter)

	accAfter, exists = v.Get[entities.Account](acc12.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc12, accAfter)
}

func TestManyOverrides(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First2",
		LastName:  "Last2",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.Set(acc2))
		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.Set(acc3))
		return nil
	}))

	acc1.Revision++
	acc3.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc3, accAfter)

	accAfter, exists = v.Get[entities.Account](acc1.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc1, accAfter)
}

func TestSetRevertToOriginalEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc11 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}
	acc12 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First2",
		LastName:  "Last2",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc11))
		requireT.NoError(tx.Set(acc2))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc3))
		requireT.NoError(tx.Set(acc12))
		requireT.NoError(tx.Set(acc2))
		return nil
	}))

	acc11.Revision++
	acc12.Revision++
	acc2.Revision += 2

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)

	accAfter, exists = v.Get[entities.Account](acc11.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc11, accAfter)

	accAfter, exists = v.Get[entities.Account](acc12.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc12, accAfter)
}

func TestSetOverwriteTx(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc2))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc3))
		requireT.NoError(tx.Set(acc2))
		return nil
	}))

	acc2.Revision += 2

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)
}

func TestSetEmptyTx(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accID := memdb.NewID[entities.AccountID]()
	acc := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		acc, exists := tx.View().Get[entities.Account](acc.ID).Value()
		requireT.True(exists)
		requireT.NoError(tx.Set(acc))
		return nil
	}))

	acc.Revision += 2

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc, accAfter)
}

func TestSoftSetRevertToOriginalEntity1(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc11 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}
	acc12 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First2",
		LastName:  "Last2",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc11))
		requireT.NoError(tx.Set(acc2))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc3))
		requireT.NoError(tx.Set(acc12))
		requireT.NoError(tx.SoftSet(acc2))
		return nil
	}))

	acc11.Revision++
	acc12.Revision++
	acc2.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)

	accAfter, exists = v.Get[entities.Account](acc11.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc11, accAfter)

	accAfter, exists = v.Get[entities.Account](acc12.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc12, accAfter)
}

func TestSoftSetRevertToOriginalEntity2(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc2))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc3))
		requireT.NoError(tx.SoftSet(acc2))
		return nil
	}))

	acc2.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)
}

func TestSoftSetEmptyTx(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	accID := memdb.NewID[entities.AccountID]()
	acc := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		acc, exists := tx.View().Get[entities.Account](acc.ID).Value()
		requireT.True(exists)
		requireT.NoError(tx.SoftSet(acc))
		return nil
	}))

	acc.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc, accAfter)
}

func TestSoftSetAndSetMix(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc2 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.SoftSet(acc2))
		return nil
	}))
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		acc1, exists := tx.View().Get[entities.Account](acc1.ID).Value()
		requireT.True(exists)
		acc2, exists := tx.View().Get[entities.Account](acc2.ID).Value()
		requireT.True(exists)

		requireT.NoError(tx.Set(acc1))
		requireT.NoError(tx.SoftSet(acc2))
		return nil
	}))

	acc1.Revision += 2
	acc2.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](acc1.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc1, accAfter)

	accAfter, exists = v.Get[entities.Account](acc2.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)
}

func TestTxSizeOutOfLimit(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	acc := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "First1",
		LastName:  "Last1",
	}
	accID := memdb.NewID[entities.AccountID]()
	acc2 := entities.Account{
		ID:        accID,
		FirstName: "AAAAAAAAAAAAAAA",
		LastName:  "BBBBBBBBBBBBBBB",
	}
	acc3 := entities.Account{
		ID:        accID,
		FirstName: strings.Repeat("A", maxMsgSize),
		LastName:  "BBBBBBBBBBBBBBBC",
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(acc2))
		return nil
	}))

	acc2.Revision++

	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.ErrorIs(tx.Set(acc3), db.ErrTxTooBig)

		accAfter, exists := tx.View().Get[entities.Account](accID).Value()
		requireT.True(exists)
		requireT.Equal(acc2, accAfter)

		requireT.NoError(tx.Set(acc))

		accAfter, exists = tx.View().Get[entities.Account](accID).Value()
		requireT.True(exists)
		requireT.Equal(acc2, accAfter)

		accAfter, exists = tx.View().Get[entities.Account](acc.ID).Value()
		requireT.True(exists)
		requireT.Equal(acc, accAfter)

		return nil
	}))

	acc.Revision++

	v := c.View()
	accAfter, exists := v.Get[entities.Account](accID).Value()
	requireT.True(exists)
	requireT.Equal(acc2, accAfter)

	accAfter, exists = v.Get[entities.Account](acc.ID).Value()
	requireT.True(exists)
	requireT.Equal(acc, accAfter)
}

func TestSetEntitiesOfDifferentTypeWithSameIDs(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	id := memdb.NewID[memdb.ID]()
	e1 := entities.Account{
		ID: entities.AccountID(id),
	}
	e2 := entities.Fields{
		ID: id,
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(e1))
		requireT.NoError(tx.Set(e2))
		return nil
	}))

	e1.Revision++
	e2.Revision++

	v := c.View()
	_, exists := v.Get[entities.Account](e1.ID).Value()
	requireT.True(exists)

	_, exists = v.Get[entities.Fields](e2.ID).Value()
	requireT.True(exists)
}

func TestIgnoredField(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	e := entities.Ignore{
		ID:      memdb.NewID[memdb.ID](),
		Ignored: 5,
		Value:   6,
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(e))
		return nil
	}))

	e.Revision++
	e.Ignored = 0

	v := c.View()
	e2, exists := v.Get[entities.Ignore](e.ID).Value()
	requireT.True(exists)
	requireT.Equal(e, e2)
}

func TestEmptyEntity(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	e := entities.Empty{
		ID: memdb.NewID[memdb.ID](),
	}

	tr := c.NewTransactor()
	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		requireT.NoError(tx.Set(e))
		return nil
	}))

	e.Revision++
	v := c.View()
	e2, exists := v.Get[entities.Empty](e.ID).Value()
	requireT.True(exists)
	requireT.Equal(e, e2)

	requireT.NoError(tr.Tx(ctx, func(tx db.Tx) error {
		e, exists := tx.View().Get[entities.Empty](e.ID).Value()
		requireT.True(exists)

		requireT.NoError(tx.Set(e))
		return nil
	}))

	e.Revision++
	v = c.View()
	e2, exists = v.Get[entities.Empty](e.ID).Value()
	requireT.True(exists)
	requireT.Equal(e, e2)
}
