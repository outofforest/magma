package client

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/outofforest/magma/client/wire"
	"github.com/outofforest/magma/db"
	"github.com/outofforest/magma/integration/entities"
	"github.com/outofforest/magma/types"
	"github.com/outofforest/memdb"
	"github.com/outofforest/qa"
)

func TestMetaLayout(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	metaT := reflect.TypeFor[wire.TxEntityMetadata]()

	idF, exists := metaT.FieldByName("ID")
	requireT.True(exists)
	requireT.Equal([]int{0}, idF.Index)
	requireT.EqualValues(0, idF.Offset)
	requireT.EqualValues(memdb.IDLength, idF.Type.Size())

	revisionF, exists := metaT.FieldByName("Revision")
	requireT.True(exists)
	requireT.Equal([]int{1}, revisionF.Index)
	requireT.EqualValues(memdb.IDLength, revisionF.Offset)
	requireT.EqualValues(types.RevisionLength, revisionF.Type.Size())
}

func TestIDIndex(t *testing.T) {
	t.Parallel()

	ctx := qa.NewContext(t)

	requireT := require.New(t)

	c := NewTestClient(t, cfg, 0, nil)

	id0 := entities.AccountID{0x02}
	id1 := entities.AccountID{0x01}

	accs := []entities.Account{
		{ID: id0},
		{ID: id1},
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
	acc, exists := v.Get[entities.Account](id0).Value()
	requireT.True(exists)
	requireT.Equal(accs[0], acc)

	accP, exists := v.Get[entities.Account](id0).Pointer()
	requireT.True(exists)
	requireT.Equal(accs[0], *accP)

	acc, exists = v.Get[entities.Account](id1).Value()
	requireT.True(exists)
	requireT.Equal(accs[1], acc)

	accP, exists = v.Get[entities.Account](id1).Pointer()
	requireT.True(exists)
	requireT.Equal(accs[1], *accP)

	_, exists = v.Get[entities.Account](entities.AccountID{0x09}).Value()
	requireT.False(exists)

	_, exists = v.Get[entities.Account](entities.AccountID{0x09}).Pointer()
	requireT.False(exists)

	i := 0
	for acc := range v.Iterate[entities.Account]().Values() {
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

	i = 0
	for accP := range v.Iterate[entities.Account]().Pointers() {
		switch i {
		case 0:
			requireT.Equal(accs[1], *accP)
		case 1:
			requireT.Equal(accs[0], *accP)
		default:
			requireT.Fail("wrong index")
		}
		i++
	}

	it := v.Iterator[entities.Account]().Values()
	acc, ok := it()
	requireT.True(ok)
	requireT.Equal(accs[1], acc)
	acc, ok = it()
	requireT.True(ok)
	requireT.Equal(accs[0], acc)
	_, ok = it()
	requireT.False(ok)

	itP := v.Iterator[entities.Account]().Pointers()
	accP, ok = itP()
	requireT.True(ok)
	requireT.Equal(accs[1], *accP)
	accP, ok = itP()
	requireT.True(ok)
	requireT.Equal(accs[0], *accP)
	_, ok = itP()
	requireT.False(ok)
}
