package integration

import (
	paxocache "paxocache/src"
	"paxocache/tests"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Defer cache shutdown, since garbage collection doesn't stop unreachable goroutines
// and thus we have to manually stop the HTTP server

func TestCacheInits(t *testing.T) {
	cache := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	assert.Nil(t, cache.Init())
	defer cache.Shutdown()

	assert.NotNil(t, cache.GetAddress())
}

func TestCacheGetNonExisting(t *testing.T) {
	cache := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	require.Nil(t, cache.Init())
	defer cache.Shutdown()

	val, err := cache.Get[any]("test")

	assert.Nil(t, val)
	assert.Nil(t, err)
}

func TestCacheSetAndGet(t *testing.T) {
	cache := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	require.Nil(t, cache.Init())
	defer cache.Shutdown()

	key := "test"
	expected := 123

	require.Nil(t, cache.Set(key, &expected))

	val, err := cache.Get[int](key)

	assert.Nil(t, err)
	require.NotNil(t, val)
	assert.Equal(t, expected, *val)
}

func TestCacheSetAndGetTwoNodes(t *testing.T) {
	cacheA := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	require.Nil(t, cacheA.Init())
	defer cacheA.Shutdown()

	cacheB := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger()).
																			WithKnownHost(cacheA.GetAddress())

	require.Nil(t, cacheB.Init())
	defer cacheB.Shutdown()

	key := "test"
	expectedA := 123
	expectedB := 321

	// A -> B
	require.Nil(t, cacheA.Set(key, &expectedA))

	require.Eventually(t, func() bool {
		val, err := cacheB.Get[int](key)

		require.Nil(t, err)

		return err == nil && val != nil && *val == expectedA
	}, tests.TIMEOUT, tests.INITIAL_WAIT)

	// B -> A
	require.Nil(t, cacheB.Set(key, &expectedB))

	require.Eventually(t, func() bool {
		val, err := cacheA.Get[int](key)

		require.Nil(t, err)

		return err == nil && val != nil && *val == expectedB
	}, tests.TIMEOUT, tests.INITIAL_WAIT)
}

func TestCacheCreatingPartitionClonesItOnOtherNodes(t *testing.T) {
	cacheA := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	require.Nil(t, cacheA.Init())
	defer cacheA.Shutdown()

	cacheB := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger()).
																			WithKnownHost(cacheA.GetAddress())

	require.Nil(t, cacheB.Init())
	defer cacheB.Shutdown()

	key := "key"
	val := 123
	
	require.Nil(t, cacheA.Set(key, &val))

	require.Eventually(t, func() bool {
		known := cacheB.GetKnownKeys()
		local := cacheB.GetLocalKeys()
		diff := known.Difference(local)

		return diff.Cardinality() == 0 && known.Cardinality() == local.Cardinality() && slices.Contains(local.ToSlice(), key)
	}, tests.TIMEOUT, tests.INITIAL_WAIT)
}

func TestCacheContinuesIfNodeFailsBeforeSet(t *testing.T) {
	cacheA := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	require.Nil(t, cacheA.Init())
	defer cacheA.Shutdown()

	cacheB := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger()).
																			WithKnownHost(cacheA.GetAddress())

	require.Nil(t, cacheB.Init())
	defer cacheB.Shutdown()

	cacheC := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger()).
																			WithKnownHost(cacheA.GetAddress())

	require.Nil(t, cacheC.Init())
	defer cacheC.Shutdown()

	require.Nil(t, cacheA.Shutdown())

	key := "key"
	val := 123

	require.Nil(t, cacheB.Set(key, &val))

	require.Eventually(t, func() bool {
		actual, err := cacheC.Get[int](key)

		require.Nil(t, err)

		return actual != nil && *actual == val
	}, tests.TIMEOUT, tests.INITIAL_WAIT)
}

func TestCacheContinuesIfNodeFailsBetweenSets(t *testing.T) {
	cacheA := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger())

	require.Nil(t, cacheA.Init())
	defer cacheA.Shutdown()

	cacheB := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger()).
																			WithKnownHost(cacheA.GetAddress())

	require.Nil(t, cacheB.Init())
	defer cacheB.Shutdown()

	cacheC := paxocache.NewCache().
																			WithBasePath(t.TempDir()).
																			WithLogger(tests.SilentLogger()).
																			WithKnownHost(cacheA.GetAddress())

	require.Nil(t, cacheC.Init())
	defer cacheC.Shutdown()

	key := "key"
	valA := 123
	valB := 321

	require.Nil(t, cacheA.Set(key, &valA))

	require.Eventually(t, func() bool {
		actual, err := cacheC.Get[int](key)

		require.Nil(t, err)

		return actual != nil && *actual == valA
	}, tests.TIMEOUT, tests.INITIAL_WAIT)

	// Make sure B and C have joined the pool before shutting A down
	client := paxocache.Http("", tests.SilentLogger())
	require.Eventually(t, func() bool {
		var snapshotB paxocache.PaxosCoreData[paxocache.CacheOp, string]
		_, err := client.Get(cacheB.GetAddress(), paxocache.PAXOS_PULL_ROUTE + "/" + key, nil, &snapshotB)
		if err != nil {
				return false
		}

		poolB := snapshotB.GetPoolForSlot(snapshotB.HighestSlot)

		var snapshotC paxocache.PaxosCoreData[paxocache.CacheOp, string]
		_, err = client.Get(cacheC.GetAddress(), paxocache.PAXOS_PULL_ROUTE + "/" + key, nil, &snapshotC)
		if err != nil {
				return false
		}

		poolC := snapshotC.GetPoolForSlot(snapshotC.HighestSlot)

		return poolB != nil && poolC != nil &&
				poolB.Contains(cacheB.GetAddress(), cacheC.GetAddress()) &&
				poolC.Contains(cacheB.GetAddress(), cacheC.GetAddress()) &&
				2 >= poolB.Cardinality() / 2 + 1 && 2 >= poolC.Cardinality() / 2 + 1
	}, tests.TIMEOUT, tests.INITIAL_WAIT)

	require.Nil(t, cacheA.Shutdown())

	require.Nil(t, cacheC.Set(key, &valB))

	require.Eventually(t, func() bool {
		actual, err := cacheB.Get[int](key)

		require.Nil(t, err)

		return actual != nil && *actual == valB
	}, tests.TIMEOUT, tests.INITIAL_WAIT)
}