package db

import (
	"math/rand/v2"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/outofforest/magma/integration/entities"
	"github.com/outofforest/magma/integration/entities2"
	"github.com/outofforest/memdb"
)

func TestUpgrade(t *testing.T) {
	requireT := require.New(t)

	view, err := CreateView(entities.NewMarshaller())
	requireT.NoError(err)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "John",
		LastName:  "Smith",
	}
	acc2 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "Jane",
		LastName:  "Doe",
	}

	view.Set(acc1)
	view.Set(acc2)

	upgrade := Upgrade{
		Marshaller: entities2.NewMarshaller(),
		UpgradeFunc: func(view *View, set UpgradeSetFunc) error {
			for a := range view.Iterate[entities.Account]().Values() {
				set(entities2.Account{
					ID:        entities2.AccountID(a.ID),
					FirstName: a.FirstName,
					LastName:  a.LastName,
					Name:      a.FirstName + " " + a.LastName,
				})
			}
			return nil
		},
	}
	view2, err := ExecuteUpgrade(view, upgrade)
	requireT.NoError(err)

	acc, exists := view2.Get[entities2.Account](entities2.AccountID(acc1.ID)).Value()
	requireT.True(exists)
	requireT.Equal(entities2.Account{
		ID:        entities2.AccountID(acc1.ID),
		FirstName: acc1.FirstName,
		LastName:  acc1.LastName,
		Name:      acc1.FirstName + " " + acc1.LastName,
	}, acc)

	acc, exists = view2.Get[entities2.Account](entities2.AccountID(acc2.ID)).Value()
	requireT.True(exists)
	requireT.Equal(entities2.Account{
		ID:        entities2.AccountID(acc2.ID),
		FirstName: acc2.FirstName,
		LastName:  acc2.LastName,
		Name:      acc2.FirstName + " " + acc2.LastName,
	}, acc)
}

func TestUpgradeFailure(t *testing.T) {
	requireT := require.New(t)

	view, err := CreateView(entities.NewMarshaller())
	requireT.NoError(err)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "John",
		LastName:  "Smith",
	}
	acc2 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "Jane",
		LastName:  "Doe",
	}

	view.Set(acc1)
	view.Set(acc2)

	errUpgrade := errors.New("upgrade failed")
	upgrade := Upgrade{
		Marshaller: entities2.NewMarshaller(),
		UpgradeFunc: func(view *View, set UpgradeSetFunc) error {
			return errUpgrade
		},
	}
	view2, err := ExecuteUpgrade(view, upgrade)
	requireT.ErrorIs(err, errUpgrade)
	requireT.Nil(view2)
}

func TestUpgradePanics(t *testing.T) {
	requireT := require.New(t)

	view, err := CreateView(entities.NewMarshaller())
	requireT.NoError(err)

	acc1 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "John",
		LastName:  "Smith",
	}
	acc2 := entities.Account{
		ID:        memdb.NewID[entities.AccountID](),
		FirstName: "Jane",
		LastName:  "Doe",
	}

	view.Set(acc1)
	view.Set(acc2)

	errUpgrade := errors.New("upgrade failed")
	upgrade := Upgrade{
		Marshaller: entities2.NewMarshaller(),
		UpgradeFunc: func(view *View, set UpgradeSetFunc) error {
			panic(errUpgrade)
		},
	}
	view2, err := ExecuteUpgrade(view, upgrade)
	requireT.ErrorIs(err, errUpgrade)
	requireT.Nil(view2)
}

func TestUpgradeIndeterminismIsDetected(t *testing.T) {
	requireT := require.New(t)

	view, err := CreateView(entities.NewMarshaller())
	requireT.NoError(err)

	f := entities.Fields{
		ID:    memdb.NewID[memdb.ID](),
		Int32: 1,
	}

	view.Set(f)

	upgrade := Upgrade{
		Marshaller: entities2.NewMarshaller(),
		UpgradeFunc: func(view *View, set UpgradeSetFunc) error {
			for f := range view.Iterate[entities.Fields]().Values() {
				f.Int32 = rand.Int32()
				set(f)
			}
			return nil
		},
	}
	view2, err := ExecuteUpgrade(view, upgrade)
	requireT.Error(err)
	requireT.Nil(view2)
}
