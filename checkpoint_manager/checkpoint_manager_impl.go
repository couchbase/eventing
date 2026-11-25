package checkpointManager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/couchbase/eventing/application"
	"github.com/couchbase/eventing/common"
	"github.com/couchbase/eventing/common/utils"
	dcpConn "github.com/couchbase/eventing/dcp_connection"
	"github.com/couchbase/eventing/logging"
	"github.com/couchbase/eventing/notifier"
	pc "github.com/couchbase/eventing/point_connection"
	"github.com/couchbase/gocb/v2"
)

const (
	ownershipCheckInterval = 1 * time.Second
	onDeployStatusCheck    = 1 * time.Second
	failoverCheck          = 1 * time.Minute
	updateInterval         = 20 * time.Second
)

var (
	errKeyspaceNotFound = errors.New("keyspace not found")
	errOwnerNotGivenUp  = errors.New("some other node owns this")
	errOwnerUnreachable = errors.New("unable to contact owner node")
	errOwnerNoResponse  = errors.New("node is alive but no response received for getOwnership call")
)

var (
	upsertOptions = &gocb.UpsertSpecOptions{CreatePath: true}
)

type collectionHandle interface {
	GetCollectionHandle() *gocb.Collection
	GetGocbMutateIn() []gocb.MutateInSpec
}

// This will persist the checkpoint blob
// and keep it sync with the metadata holder
type vbBlobInternal struct {
	sync.RWMutex

	vb                uint16
	key               string
	collectionHandler collectionHandle
	checkpointConfig  *CheckpointConfig
	observer          notifier.Observer

	// These have single writer single reader
	vbBlob       *VbBlob
	dirty        bool
	dirtyField   []interface{}
	dirtyVersion uint64

	ownedTime time.Time
}

func (vbi *vbBlobInternal) MarshalJSON() ([]byte, error) {
	vbBlob, _ := json.Marshal(vbi.vbBlob)
	return []byte(fmt.Sprintf("{ \"key\": \"%s\", \"vb_blob\": %s, \"owned_time\": \"%s\" }", vbi.key, vbBlob, vbi.ownedTime)), nil
}

func (vbi *vbBlobInternal) Copy() *vbBlobInternal {
	vbBlob := vbi.vbBlob.Copy()
	return &vbBlobInternal{
		vb:                vbi.vb,
		key:               vbi.key,
		vbBlob:            &vbBlob,
		ownedTime:         vbi.ownedTime,
		collectionHandler: vbi.collectionHandler,
		checkpointConfig:  vbi.checkpointConfig,
		observer:          vbi.observer,
	}
}

// Get the ownership of the blob
func NewVbBlobInternal(key string, vb uint16, observer notifier.Observer, checkpointConfig *CheckpointConfig, collectionHandler collectionHandle, forced bool) (*vbBlobInternal, string, error) {
	vbblob := &vbBlobInternal{
		vb:                vb,
		key:               key,
		checkpointConfig:  checkpointConfig,
		vbBlob:            nil,
		collectionHandler: collectionHandler,
		observer:          observer,
	}

	nodeUUID, err := vbblob.syncFromServerAndOwnTheKey(forced)
	if errors.Is(err, errOwnerNotGivenUp) {
		return nil, nodeUUID, err
	}

	if err != nil {
		return nil, nodeUUID, err
	}

	vbblob.dirtyField = make([]interface{}, 4)
	return vbblob, nodeUUID, nil
}

func (vbi *vbBlobInternal) unsetVbBlob() *VbBlob {
	vbi.Lock()
	defer vbi.Unlock()

	return vbi.unsetVbBlobLocked()
}

func (vbi *vbBlobInternal) close() (*VbBlob, error) {
	logPrefix := fmt.Sprintf("vbBlobInternal::close[%s:%d]", vbi.checkpointConfig.AppLocation, vbi.vb)
	collection := vbi.collectionHandler.GetCollectionHandle()
	cas := noCas
	current := &VbBlob{}
	result, err := get(collection, vbi.observer, vbi.checkpointConfig.Keyspace, vbi.key, current)
	switch {
	case errors.Is(err, ErrDocumentNotFound):
		return vbi.unsetVbBlob(), nil

	case err != nil:
		logging.Warnf("%s Unable to read checkpoint before releasing ownership, releasing without cas. err: %v", logPrefix, err)

	case current.NodeUUID != vbi.checkpointConfig.OwnerNodeUUID:
		if current.NodeUUID != "" {
			logging.Infof("%s vb %d already owned by node uuid: %q. Closing without releasing ownership", logPrefix, vbi.vb, current.NodeUUID)
		}
		return vbi.unsetVbBlob(), nil

	default:
		cas = result.Cas()
	}

	gocbMutateIn := vbi.collectionHandler.GetGocbMutateIn()

	// Capacity of the slice will be enough to put all so new list won't be created
	gocbMutateIn = append(gocbMutateIn, gocb.UpsertSpec("node_uuid", "", upsertOptions))
	gocbMutateIn, _, _ = vbi.getDirtyUpdates(gocbMutateIn)

	err = subdocUpdate(collection, vbi.observer, vbi.checkpointConfig.Keyspace, vbi.key, cas, gocbMutateIn)
	if errors.Is(err, ErrDocumentNotFound) {
		return vbi.unsetVbBlob(), nil
	}

	return nil, err
}

func (vbi *vbBlobInternal) unsetVbBlobLocked() *VbBlob {
	vbi.dirty = false
	vbBlob := vbi.vbBlob
	vbi.vbBlob = nil
	vbi.dirtyField = make([]interface{}, 4)
	return vbBlob
}

func (vbi *vbBlobInternal) syncCheckpointBlob() error {
	dirty, version := false, uint64(0)

	gocbMutateIn := vbi.collectionHandler.GetGocbMutateIn()
	gocbMutateIn, dirty, version = vbi.getDirtyUpdates(gocbMutateIn)
	if !dirty {
		return nil
	}

	err := subdocUpdate(vbi.collectionHandler.GetCollectionHandle(), vbi.observer, vbi.checkpointConfig.Keyspace, vbi.key, noCas, gocbMutateIn)
	if err != nil {
		return err
	}

	vbi.Lock()
	defer vbi.Unlock()
	if version == vbi.dirtyVersion {
		for index := range vbi.dirtyField {
			vbi.dirtyField[index] = nil
		}

		vbi.dirty = false
	}

	return nil
}

func (vbi *vbBlobInternal) getDirtyUpdates(mutateIn []gocb.MutateInSpec) ([]gocb.MutateInSpec, bool, uint64) {
	vbi.RLock()
	defer vbi.RUnlock()

	if !vbi.dirty {
		return mutateIn, false, vbi.dirtyVersion
	}

	uuid, ok := vbi.dirtyField[0].(uint64)
	if ok {
		mutateIn = append(mutateIn, gocb.UpsertSpec("vb_uuid", uuid, upsertOptions))
	}

	manifestID, ok := vbi.dirtyField[1].(string)
	if ok {
		mutateIn = append(mutateIn, gocb.UpsertSpec("manifest_id", manifestID, upsertOptions))
	}

	flog, ok := vbi.dirtyField[2].(dcpConn.FailoverLog)
	if ok {
		mutateIn = append(mutateIn, gocb.UpsertSpec("failover_log", flog, upsertOptions))
	}

	seqNo, ok := vbi.dirtyField[3].(uint64)
	if ok {
		mutateIn = append(mutateIn, gocb.UpsertSpec("last_processed_seq_no", seqNo, upsertOptions))
	}

	return mutateIn, true, vbi.dirtyVersion
}

func (vbi *vbBlobInternal) updateCheckpointBlob(field checkpointField, value interface{}) {
	vbi.Lock()
	defer vbi.Unlock()

	if vbi.vbBlob == nil {
		return
	}

	switch field {
	case Checkpoint_ManifestID:
		if vbi.vbBlob.ManifestID == value.(string) {
			return
		}
		vbi.vbBlob.ManifestID = value.(string)
		vbi.dirtyField[int(Checkpoint_ManifestID)] = value

	case Checkpoint_FailoverLog:
		vbi.vbBlob.FailoverLog = value.(dcpConn.FailoverLog)
		vbi.dirtyField[int(Checkpoint_FailoverLog)] = value

	case Checkpoint_SeqNum:
		vbinfo := value.([]uint64)
		if vbi.vbBlob.ProcessedSeqNum == vbinfo[0] && vbi.vbBlob.Vbuuid == vbinfo[1] {
			return
		}
		vbi.dirtyField[int(Checkpoint_ProcessedSeqNum)] = vbinfo[0]
		vbi.vbBlob.ProcessedSeqNum = vbinfo[0]
		vbi.dirtyField[int(Checkpoint_Vbuuid)] = vbinfo[1]
		vbi.vbBlob.Vbuuid = vbinfo[1]

	default:
		return
	}

	vbi.dirty = true
	vbi.dirtyVersion++
}

func (vbi *vbBlobInternal) getVbBlob() VbBlob {
	vbi.RLock()
	defer vbi.RUnlock()

	return vbi.vbBlob.Copy()
}

// checkpointDoc is one stored copy of a vb checkpoint blob.
type checkpointDoc struct {
	key   string
	blob  *VbBlob
	cas   gocb.Cas
	found bool
}

func readCheckpointDoc(collection *gocb.Collection, observer notifier.Observer, keyspace application.Keyspace, key string) (checkpointDoc, error) {
	doc := checkpointDoc{key: key, blob: &VbBlob{}}
	result, err := get(collection, observer, keyspace, key, doc.blob)
	if errors.Is(err, ErrDocumentNotFound) {
		return doc, nil
	}
	if err != nil {
		return doc, err
	}

	doc.found = true
	doc.cas = result.Cas()
	return doc, nil
}

func readCheckpointDocs(collection *gocb.Collection, observer notifier.Observer, keyspace application.Keyspace,
	appID uint32, vb uint16, newKey string) (newDoc, oldDoc checkpointDoc, err error) {

	newDoc, err = readCheckpointDoc(collection, observer, keyspace, newKey)
	if err != nil {
		return
	}

	oldDoc, err = readCheckpointDoc(collection, observer, keyspace, fmt.Sprintf(mismtachedCheckpointTemplate, appID, vb))
	return
}

func pickAuthoritativeDoc(newDoc, oldDoc checkpointDoc) *checkpointDoc {
	switch {
	case newDoc.found && oldDoc.found:
		if uint64(oldDoc.cas) > uint64(newDoc.cas) {
			return &oldDoc
		}
		return &newDoc
	case newDoc.found:
		return &newDoc
	case oldDoc.found:
		return &oldDoc
	}
	return nil
}

// sync from server only if this is the owner otherwise ignore
// and make the owner
func (vbi *vbBlobInternal) syncFromServerAndOwnTheKey(forced bool) (string, error) {
	logPrefix := fmt.Sprintf("vbBlobInternal::syncFromServerAndOwnTheKey[%s:%d]", vbi.checkpointConfig.AppLocation, vbi.vb)

	ownerUUID := vbi.checkpointConfig.OwnerNodeUUID
	collection := vbi.collectionHandler.GetCollectionHandle()
	keyspace := vbi.checkpointConfig.Keyspace

	newDoc, oldDoc, err := readCheckpointDocs(collection, vbi.observer, keyspace, vbi.checkpointConfig.AppID, vbi.vb, vbi.key)
	if err != nil {
		return "", fmt.Errorf("error for get op: %w", err)
	}

	src := pickAuthoritativeDoc(newDoc, oldDoc)
	if src == nil {
		vbBlob := &VbBlob{NodeUUID: ownerUUID}
		if err = insert(collection, vbi.observer, keyspace, vbi.key, vbBlob); err != nil {
			return "", fmt.Errorf("error in creating checkpoint: %w", err)
		}

		vbi.vbBlob = vbBlob
		vbi.ownedTime = time.Now()
		return ownerUUID, nil
	}

	if !forced && (src.blob.NodeUUID != "") && (src.blob.NodeUUID != ownerUUID) {
		return src.blob.NodeUUID, errOwnerNotGivenUp
	}

	if newDoc.found && oldDoc.found {
		logging.Infof("%s both checkpoint formats present, using %s (cas %d) over %s (cas %d), previous owner: %q",
			logPrefix, src.key, src.cas, otherDoc(src, newDoc, oldDoc).key, otherDoc(src, newDoc, oldDoc).cas, src.blob.NodeUUID)
	}
	vbBlob := src.blob
	vbBlob.NodeUUID = ownerUUID
	if newDoc.found {
		err = replace(collection, vbi.observer, keyspace, vbi.key, vbBlob, newDoc.cas)
	} else {
		err = insert(collection, vbi.observer, keyspace, vbi.key, vbBlob)
	}

	if err != nil {
		if errors.Is(err, gocb.ErrCasMismatch) || errors.Is(err, gocb.ErrDocumentExists) || errors.Is(err, ErrDocumentNotFound) {
			return "", fmt.Errorf("checkpoint changed concurrently, will retry: %w", err)
		}
		return "", fmt.Errorf("error updating node_uuid: %w", err)
	}

	if oldDoc.found {
		if err = remove(collection, vbi.observer, keyspace, oldDoc.key); err != nil {
			logging.Warnf("%s Error deleting mismatched checkpoint key: %s err: %v", logPrefix, oldDoc.key, err)
		}
	}

	vbi.vbBlob = vbBlob
	vbi.ownedTime = time.Now()
	return ownerUUID, nil
}

func otherDoc(src *checkpointDoc, newDoc, oldDoc checkpointDoc) checkpointDoc {
	if src.key == newDoc.key {
		return oldDoc
	}
	return newDoc
}

func (vbi *vbBlobInternal) createCheckpointBlob() error {
	upsertOption := &gocb.UpsertOptions{
		Timeout: opsTimeout,
	}

	vbi.Lock()
	vbBlob := vbi.vbBlob
	if vbi.vbBlob != nil {
		vbi.dirty = false
		for index, _ := range vbi.dirtyField {
			vbi.dirtyField[index] = nil
		}
	}
	vbi.Unlock()

	_, err := vbi.collectionHandler.GetCollectionHandle().Upsert(vbi.key, vbBlob, upsertOption)
	return err
}

type stats struct {
	VbsToOwn   []uint16                   `json:"vbs_to_own"`
	VbsToClose []uint16                   `json:"vbs_to_close"`
	VbiDetails map[uint16]*vbBlobInternal `json:"vb_blobs"`
}

type checkpointManager struct {
	sync.RWMutex

	prefixTemplate    string
	checkpointConfig  CheckpointConfig
	observer          notifier.Observer
	interruptCallback InterruptFunction
	broadcaster       common.Broadcaster

	collectionHandler atomic.Value
	keyspaceExists    atomic.Bool

	notifier *common.Signal

	// TODO: Use copy map such that we can avoid creating lot of copies
	vbBlobSlice map[uint16]*vbBlobInternal
	vbsToOwn    map[uint16]struct{}
	vbsToClose  map[uint16]*vbBlobInternal

	gocbMutateIn    []gocb.MutateInSpec
	unresolvedOwner map[uint16]ownerWait

	close func()
}

type ownerWait struct {
	owner string
	since time.Time
}

func (cm *checkpointManager) forceClaimGrace() time.Duration {
	return 3*time.Duration(cm.checkpointConfig.ExecutionTimeout)*time.Second + failoverCheck + updateInterval
}

func unresolvedTooLong(waits map[uint16]ownerWait, vb uint16, owner string, now time.Time, grace time.Duration) bool {
	w, ok := waits[vb]
	if !ok || w.owner != owner {
		waits[vb] = ownerWait{owner: owner, since: now}
		return false
	}
	return now.Sub(w.since) >= grace
}

func NewCheckpointManager(cc CheckpointConfig, cluster *gocb.Cluster, clusterConfig *common.ClusterSettings,
	interruptCallback InterruptFunction, observer notifier.Observer, broadcaster common.Broadcaster) Checkpoint {

	bucket, _ := GetBucketObjectWithRetry(cluster, 5, observer, cc.Keyspace.BucketName)
	return NewCheckpointManagerForKeyspace(cc, interruptCallback, bucket, observer, broadcaster)
}

func NewCheckpointManagerForKeyspace(cc CheckpointConfig, interruptCallback InterruptFunction,
	bucket *gocb.Bucket, observer notifier.Observer, broadcaster common.Broadcaster) Checkpoint {

	return NewCheckpointManagerForKeyspaceWithContext(context.Background(), cc, interruptCallback, bucket, observer, broadcaster)
}

func NewCheckpointManagerForKeyspaceWithContext(ctx context.Context, cc CheckpointConfig, interruptCallback InterruptFunction,
	bucket *gocb.Bucket, observer notifier.Observer, broadcaster common.Broadcaster) Checkpoint {

	logPrefix := "checkpointManager::NewCheckpointManager"
	cm := &checkpointManager{
		checkpointConfig:  cc,
		prefixTemplate:    getCheckpointKeyTemplate(cc.AppID, cc.AppInstance, cc.AppLocation),
		interruptCallback: interruptCallback,
		observer:          observer,
		broadcaster:       broadcaster,

		vbsToOwn:    make(map[uint16]struct{}),
		vbsToClose:  make(map[uint16]*vbBlobInternal),
		vbBlobSlice: make(map[uint16]*vbBlobInternal),

		notifier: common.NewSignal(),

		gocbMutateIn:    make([]gocb.MutateInSpec, 0, 6),
		unresolvedOwner: make(map[uint16]ownerWait),
	}

	// Store true and lazily detect if keyspace exists or not
	cm.keyspaceExists.Store(true)
	cm.collectionHandler.Store(GetCollectionHandle(bucket, cc.Keyspace))

	ctx, close := context.WithCancel(ctx)
	cm.close = close

	logging.Infof("%s Started new checkpoint manager with config: %s", logPrefix, cc)
	go cm.checkpointRoutine(ctx)

	return cm
}

func (cm *checkpointManager) OwnVbCheckpoint(vb uint16) {
	cm.Lock()
	// No need to delete from close vbs since close followed by own for same vb not possible
	cm.vbsToOwn[vb] = struct{}{}
	cm.Unlock()

	cm.notifier.Notify()
}

func (cm *checkpointManager) UpdateVal(vb uint16, field checkpointField, value interface{}) {
	// update the dirty value
	cm.RLock()
	blob, err := cm.getCheckpointBlobLocked(vb)
	cm.RUnlock()

	if err != nil {
		return
	}

	blob.updateCheckpointBlob(field, value)
}

func (cm *checkpointManager) StopCheckpoint(vb uint16) {
	cm.Lock()
	if _, ok := cm.vbsToOwn[vb]; ok {
		delete(cm.vbsToOwn, vb)
		cm.Unlock()
		vbBlob := getDummyVbBlob()
		cm.interruptCallback(OWNERSHIP_CLOSED, vb, vbBlob)
		return
	}

	blob, err := cm.getCheckpointBlobLocked(vb)
	if err != nil {
		cm.Unlock()
		vbBlob := getDummyVbBlob()
		cm.interruptCallback(OWNERSHIP_CLOSED, vb, vbBlob)
		return
	}

	cm.vbsToClose[vb] = blob
	cm.Unlock()
	cm.notifier.Notify()
}

func (cm *checkpointManager) TlsSettingChange(bucket *gocb.Bucket) {
	cm.keyspaceExists.Store(common.CheckKeyspaceExist(cm.observer, cm.checkpointConfig.Keyspace))
	cm.collectionHandler.Store(GetCollectionHandle(bucket, cm.checkpointConfig.Keyspace))
}

func (cm *checkpointManager) WaitTillAllGiveUp(numVbs uint16) {
	logPrefix := fmt.Sprintf("checkpointManager::WaitTillAllGiveUp[%s]", cm.checkpointConfig.AppLocation)

	// Check if all the nodes given up the ownership
	checkVbs := make(map[uint16]struct{})
	for vb := uint16(0); vb < numVbs; vb++ {
		checkVbs[vb] = struct{}{}
	}

	for vb := range checkVbs {
		owner, err := cm.vbCurrentOwner(vb)
		if err != nil || owner != "" {
			continue
		}
		delete(checkVbs, vb)
	}
	if len(checkVbs) == 0 {
		return
	}

	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()

	failoverCheckTicker := time.NewTicker(failoverCheck)
	defer failoverCheckTicker.Stop()

	// Don't wait forever for owners to give up
	grace := cm.forceClaimGrace()
	maxWait := time.NewTimer(grace)
	defer maxWait.Stop()

	for len(checkVbs) > 0 {
		select {
		case <-maxWait.C:
			logging.Warnf("%s Ownership not given up within %v for vbs: %s. Not waiting for them anymore",
				logPrefix, grace, utils.Condense(slices.Collect(maps.Keys(checkVbs))))
			return

		case <-t.C:
			for vb := range checkVbs {
				owner, err := cm.vbCurrentOwner(vb)
				if err != nil || owner != "" {
					continue
				}
				delete(checkVbs, vb)
			}

		case <-failoverCheckTicker.C:
			nodesToVbs := make(map[string][]uint16)
			for vb := range checkVbs {
				owner, err := cm.vbCurrentOwner(vb)
				if err != nil {
					logging.Errorf("%s Error getting ownership info of vb: %d err: %v", logPrefix, vb, err)
					continue
				}

				if owner != "" {
					nodesToVbs[owner] = append(nodesToVbs[owner], vb)
					continue
				}
				delete(checkVbs, vb)
			}

			if len(nodesToVbs) == 0 {
				continue
			}

			logging.Infof("%s Ownership not given up for %s. Querying its owners", logPrefix, utils.CondenseMap(nodesToVbs))

			for uuid, vbs := range nodesToVbs {
				rebalanceProgress, err := cm.getOwnershipVbs(uuid)
				// This function is called when we are trying to undeploy function so that all the vbuckets are given up
				// and no more timer checkpoints are created. So no need to update the ownership in checkpoint.
				if errors.Is(err, common.ErrNodeNotAvailable) {
					logging.Errorf("%s Node %s not available so its vbs not gonna close. Continuing...", logPrefix, uuid)
					for _, vb := range vbs {
						delete(checkVbs, vb)
					}
					continue
				}

				if err != nil {
					logging.Errorf("%s Error getting progress details from uuid: %s err: %v", logPrefix, uuid, err)
					continue
				}

				logging.Infof("%s Node %s current owning vbs: %v", logPrefix, uuid, rebalanceProgress.OwnedVbs)
				for _, waitingVb := range vbs {
					found := false
					for _, ownedVb := range rebalanceProgress.OwnedVbs {
						if ownedVb == waitingVb {
							found = true
							break
						}
					}

					if !found {
						delete(checkVbs, waitingVb)
					}
				}
			}
		}
	}
}

func (cm *checkpointManager) CloseCheckpointManager() {
	cm.close()

	if !cm.keyspaceExists.Load() {
		return
	}

	cm.Lock()
	vbBlobSlice := cm.vbBlobSlice
	cm.vbBlobSlice = make(map[uint16]*vbBlobInternal)
	cm.Unlock()

	for vb, vbi := range vbBlobSlice {
		_, err := cm.closeOwnership(vb, vbi)
		if err != nil {
			logging.Errorf("checkpointManager::CloseCheckpointManager[%s] Error closing ownership for vb: %d err: %v", cm.checkpointConfig.AppLocation, vb, err)

			if errors.Is(err, errKeyspaceNotFound) {
				cm.keyspaceExists.Store(false)
				return
			}
		}
	}
}

func (cm *checkpointManager) DeleteCheckpointBlob(vb uint16) error {
	if !cm.keyspaceExists.Load() {
		return nil
	}

	key := cm.getKey(vb)
	err := remove(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, key)
	cm.keyspaceExists.Store(!errors.Is(err, errKeyspaceNotFound))
	return err
}

func (cm *checkpointManager) SyncUpsertCheckpoint(vb uint16, vbBlob *VbBlob) error {
	key := cm.getKey(vb)
	err := upsert(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, key, vbBlob)
	cm.keyspaceExists.Store(!errors.Is(err, errKeyspaceNotFound))
	return err
}

func (cm *checkpointManager) OwnershipSnapshot(snapshot *common.AppRebalanceProgress) {
	cm.RLock()
	defer cm.RUnlock()

	for vb := range cm.vbsToOwn {
		snapshot.ToOwn = append(snapshot.ToOwn, vb)
	}

	for vb := range cm.vbsToClose {
		snapshot.ToClose = append(snapshot.ToClose, vb)
	}

	for vb := range cm.vbBlobSlice {
		snapshot.OwnedVbs = append(snapshot.OwnedVbs, vb)
	}
}

// GetAllCheckpoints returns all the metadata checkpoints (vb and timer) for the app
func (cm *checkpointManager) GetAllCheckpoints(appId uint32) (*gocb.ScanResult, error) {
	startKey := fmt.Sprintf(checkpointTemplatePrefix, appId) + ":"
	endKey := fmt.Sprintf(checkpointTemplatePrefix, appId) + "z"
	return scan(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, startKey, endKey, true)
}

func (cm *checkpointManager) DeleteKeys(deleteKeys []string) {
	if !cm.keyspaceExists.Load() {
		return
	}

	if len(deleteKeys) == 0 {
		return
	}

	err := deleteBulk(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, deleteKeys)
	cm.keyspaceExists.Store(!errors.Is(err, errKeyspaceNotFound))
}

func (cm *checkpointManager) GetRuntimeStats() common.StatsInterface {
	s := &stats{}
	cm.RLock()
	defer cm.RUnlock()

	s.VbsToOwn = make([]uint16, 0, len(cm.vbsToOwn))
	for vb := range cm.vbsToOwn {
		s.VbsToOwn = append(s.VbsToOwn, vb)
	}

	s.VbsToClose = make([]uint16, 0, len(cm.vbsToClose))
	for vb := range cm.vbsToClose {
		s.VbsToClose = append(s.VbsToClose, vb)
	}

	s.VbiDetails = utils.CopyMap(cm.vbBlobSlice)

	return common.NewMarshalledData(s)
}

// TryToBeLeaderUrl try to be leader for this debugger session
// returns true if able to be leader false otherwise
func (cm *checkpointManager) TryTobeLeader(lType leaderType, seq uint32) (bool, error) {
	switch lType {
	case DebuggerLeader:
		result, checkpoint, err := getDebuggerCheckpoint(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace,
			cm.checkpointConfig.AppID, cm.checkpointConfig.AppInstance, cm.checkpointConfig.AppLocation)
		// Already someone deleted the file. Maybe someone stopped the debugger
		if errors.Is(err, ErrDocumentNotFound) {
			return false, nil
		}

		if err != nil {
			return false, err
		}

		checkpoint.LeaderElected = true
		key := getDebuggerKey(cm.checkpointConfig.AppID, cm.checkpointConfig.AppInstance, cm.checkpointConfig.AppLocation)
		err = replace(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, key, checkpoint, result.Result.Cas())
		if errors.Is(err, gocb.ErrCasMismatch) || errors.Is(err, ErrDocumentNotFound) {
			return false, nil
		}

		if err != nil {
			return false, err
		}
		return true, nil

	case OnDeployLeader:
		doc := OnDeployCheckpoint{
			NodeUUID: cm.checkpointConfig.OwnerNodeUUID,
			Seq:      seq,
			Status:   PendingOnDeploy,
		}
		key := getOnDeployKey(cm.checkpointConfig.AppLocation)
		for {
			err := insert(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, key, doc)
			if err != nil {
				if errors.Is(err, gocb.ErrDocumentExists) {
					_, checkpoint := pollAndGetCheckpoint(cm.checkpointConfig.AppLocation, cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace)
					// This case can occur when OnDeploy node leader respawned
					// and is trying to become leader again
					if checkpoint.Status == PendingOnDeploy && checkpoint.NodeUUID == cm.checkpointConfig.OwnerNodeUUID {
						// Fail OnDeploy due to leader node failure
						cm.PublishOnDeployStatus(FailedStateOnDeploy)
					}
					return false, nil
				}

				if errors.Is(err, errKeyspaceNotFound) {
					cm.keyspaceExists.Store(false)
					return false, nil
				}
				// Let the caller routine handle this
				time.Sleep(100 * time.Millisecond)
				continue
			}
			break
		}
		return true, nil
	}
	return true, nil
}

// Caller should lock before calling this function
func (cm *checkpointManager) getCheckpointBlobLocked(vb uint16) (*vbBlobInternal, error) {
	blob, ok := cm.vbBlobSlice[vb]
	if !ok {
		return nil, fmt.Errorf("vb %d isn't owned by this node", vb)
	}

	return blob, nil
}

func (cm *checkpointManager) checkpointRoutine(ctx context.Context) {
	logPrefix := fmt.Sprintf("checkpointManager::checkpointRoutine[%s]", cm.checkpointConfig.AppLocation)

	ownershipRoutineTicker := time.NewTicker(ownershipCheckInterval)
	periodicUpdateTicker := time.NewTicker(updateInterval)
	failoverCheckTicker := time.NewTicker(failoverCheck)

	defer func() {
		periodicUpdateTicker.Stop()
		failoverCheckTicker.Stop()
	}()
	grace := cm.forceClaimGrace()

	for {
		select {
		case <-periodicUpdateTicker.C:
			cm.updateCheckpoint()

		case <-cm.notifier.Wait():
			cm.notifier.Ready()
			cm.ownershipTakeover()

		case <-ownershipRoutineTicker.C:
			cm.ownershipTakeover()

		case <-failoverCheckTicker.C:
			nodesToVbs := cm.ownershipTakeover()
			waiting := make(map[uint16]struct{})
			for _, vbs := range nodesToVbs {
				for _, vb := range vbs {
					waiting[vb] = struct{}{}
				}
			}
			for vb := range cm.unresolvedOwner {
				if _, ok := waiting[vb]; !ok {
					delete(cm.unresolvedOwner, vb)
				}
			}

			if len(nodesToVbs) == 0 {
				continue
			}

			logging.Infof("%s Ownership not given up for %s. Querying its owners", logPrefix, utils.CondenseMap(nodesToVbs))
			var vbsStatus []struct {
				vb     uint16
				vbBlob *VbBlob
			}

			forceClaim := func(vb uint16) {
				cm.RLock()
				_, ok := cm.vbsToOwn[vb]
				cm.RUnlock()
				if !ok {
					return
				}

				vbBlob, _, err := cm.getOwnership(vb, true)
				if err != nil {
					return
				}

				delete(cm.unresolvedOwner, vb)
				vbsStatus = append(vbsStatus, struct {
					vb     uint16
					vbBlob *VbBlob
				}{
					vb:     vb,
					vbBlob: vbBlob,
				})
			}

			now := time.Now()
			for uuid, vbs := range nodesToVbs {
				rebalanceProgress, err := cm.getOwnershipVbs(uuid)
				if errors.Is(err, common.ErrNodeNotAvailable) {
					logging.Infof("%s Node uuid %s not active. Forcefully taking over all vbs from this node", logPrefix, uuid)
					for _, vb := range vbs {
						forceClaim(vb)
					}
					continue
				}

				if err != nil {
					logging.Errorf("%s Error getting progress details from node uuid: %s err: %v", logPrefix, uuid, err)
					for _, vb := range vbs {
						if !isOwnerUnresolved(err) {
							// Owner answered
							delete(cm.unresolvedOwner, vb)
							continue
						}

						// put them on a counter and after no response till grace period forcefully acquire it
						if !unresolvedTooLong(cm.unresolvedOwner, vb, uuid, now, grace) {
							continue
						}

						logging.Warnf("%s Owner node uuid: %s unresolved for vb: %d for more than %v. Forcefully taking control now",
							logPrefix, uuid, vb, grace)
						forceClaim(vb)
					}
					continue
				}

				for _, waitingVb := range vbs {
					found := false
					for _, ownedVb := range rebalanceProgress.OwnedVbs {
						if ownedVb == waitingVb {
							found = true
							break
						}
					}

					if found {
						// restart the timer since owner still holds this
						delete(cm.unresolvedOwner, waitingVb)
						continue
					}

					logging.Infof("%s Node uuid: %s already own given up vb: %d. Forcefully taking control now", logPrefix, uuid, waitingVb)
					forceClaim(waitingVb)
				}
			}

			for _, status := range vbsStatus {
				cm.interruptCallback(OWNERSHIP_OBTAINED, status.vb, status.vbBlob)
			}

			cm.Lock()
			for _, vb := range vbsStatus {
				delete(cm.vbsToClose, vb.vb)
			}
			cm.Unlock()

		case <-ctx.Done():
			return
		}
	}
}

func (cm *checkpointManager) getOwnershipVbs(uuid string) (*common.AppRebalanceProgress, error) {
	query := application.QueryMap(cm.checkpointConfig.AppLocation)
	req := &pc.Request{
		Query:   query,
		Timeout: common.HttpCallWaitTime,
	}

	responseBytes, res, err := cm.broadcaster.RequestFor(uuid, "/getOwnedVbsForApp", req)
	if errors.Is(err, common.ErrNodeNotAvailable) {
		return nil, err
	}

	if err != nil {
		if res == nil || res.StatusCode == 0 {
			return nil, fmt.Errorf("%w: %v", errOwnerUnreachable, err)
		}
		return nil, fmt.Errorf("error for getOwnership call: %v", err)
	}

	if len(responseBytes) == 0 {
		// Check if node is healthy or not
		err := cm.healthCheck(uuid)
		if err == nil {
			err = errOwnerNoResponse
		}
		return nil, err
	}

	rebalanceProgress := &common.AppRebalanceProgress{}
	_ = json.Unmarshal(responseBytes[0], &rebalanceProgress)
	return rebalanceProgress, nil
}

func isOwnerUnresolved(err error) bool {
	return errors.Is(err, errOwnerUnreachable) || errors.Is(err, errOwnerNoResponse)
}

func (cm *checkpointManager) healthCheck(uuid string) error {
	nodesInterface, err := cm.observer.GetCurrentState(notifier.InterestedEvent{
		Event: notifier.EventEventingTopologyChanges,
	})

	if err != nil {
		return err
	}

	nodes := nodesInterface.([]*notifier.Node)
	for _, node := range nodes {
		if node.NodeUUID == uuid && node.Status == notifier.NodeStatusHealthy {
			return nil
		}
	}

	return common.ErrNodeNotAvailable
}

func (cm *checkpointManager) updateCheckpoint() {
	logPrefix := fmt.Sprintf("checkpointManager::updateCheckpoint[%s]", cm.checkpointConfig.AppLocation)

	if !cm.keyspaceExists.Load() {
		return
	}

	cm.RLock()
	if len(cm.vbBlobSlice) == 0 {
		cm.RUnlock()
		return
	}
	vbBlobSlice := make(map[uint16]*vbBlobInternal)
	maps.Copy(vbBlobSlice, cm.vbBlobSlice)
	cm.RUnlock()

	for _, vbBlob := range vbBlobSlice {
		err := vbBlob.syncCheckpointBlob()
		if err != nil {
			if errors.Is(err, errKeyspaceNotFound) {
				cm.keyspaceExists.Store(false)
				return
			}
			if errors.Is(err, ErrDocumentNotFound) {
				err = vbBlob.createCheckpointBlob()
				logging.Errorf("%s Checkpoint blob deleted. Recreating checkpoint blob from inmemory blob for %s. error creating blob? %v", logPrefix, vbBlob.key, err)
			} else {
				logging.Errorf("%s Error while syncing vb blob: %s err: %v", logPrefix, vbBlob.key, err)
			}
		}
	}
}

func (cm *checkpointManager) vbCurrentOwner(vb uint16) (string, error) {
	if !cm.keyspaceExists.Load() {
		return "", nil
	}

	newDoc, oldDoc, err := readCheckpointDocs(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace,
		cm.checkpointConfig.AppID, vb, cm.getKey(vb))
	if err != nil {
		if errors.Is(err, errKeyspaceNotFound) {
			cm.keyspaceExists.Store(false)
			return "", nil
		}

		return "", err
	}

	src := pickAuthoritativeDoc(newDoc, oldDoc)
	if src == nil {
		return "", nil
	}
	return src.blob.NodeUUID, nil
}

func (cm *checkpointManager) getCollectionHandle() *gocb.Collection {
	return cm.collectionHandler.Load().(*gocb.Collection)
}

func (cm *checkpointManager) GetCollectionHandle() *gocb.Collection {
	return cm.getCollectionHandle()
}

func (cm *checkpointManager) GetGocbMutateIn() []gocb.MutateInSpec {
	cm.gocbMutateIn = cm.gocbMutateIn[:0]
	return cm.gocbMutateIn
}

func (cm *checkpointManager) getOwnership(vb uint16, forced bool) (*VbBlob, string, error) {
	key := cm.getKey(vb)
	vbi, uuid, err := NewVbBlobInternal(key, vb, cm.observer, &cm.checkpointConfig, cm, forced)
	if err != nil {
		return nil, uuid, err
	}

	cm.Lock()
	cm.vbBlobSlice[vb] = vbi
	cm.Unlock()
	copyVbBlob := vbi.getVbBlob()
	return &copyVbBlob, uuid, nil
}

func (cm *checkpointManager) closeOwnership(vb uint16, vbi *vbBlobInternal) (*VbBlob, error) {
	vbBlob, err := vbi.close()
	if err != nil {
		return nil, err
	}

	cm.Lock()
	delete(cm.vbBlobSlice, vb)
	cm.Unlock()
	return vbBlob, nil
}

func (cm *checkpointManager) getKey(vb uint16) string {
	return fmt.Sprintf("%s%d", cm.prefixTemplate, vb)
}

func (cm *checkpointManager) ownershipTakeover() map[string][]uint16 {
	logPrefix := fmt.Sprintf("checkpointManager::ownershipTakeover[%s]", cm.checkpointConfig.AppLocation)

	cm.RLock()
	if len(cm.vbsToOwn) == 0 && len(cm.vbsToClose) == 0 {
		cm.RUnlock()
		return nil
	}

	nodesToVbs := make(map[string][]uint16)
	vbsStatus := make(map[OwnMsg][]struct {
		vb     uint16
		vbBlob *VbBlob
	})
	vbsToOwn := make(map[uint16]struct{})
	maps.Copy(vbsToOwn, cm.vbsToOwn)

	vbsToClose := make(map[uint16]*vbBlobInternal)
	maps.Copy(vbsToClose, cm.vbsToClose)
	cm.RUnlock()

	if !cm.keyspaceExists.Load() {
		for vb := range vbsToOwn {
			vbsStatus[OWNERSHIP_OBTAINED] = append(vbsStatus[OWNERSHIP_OBTAINED], struct {
				vb     uint16
				vbBlob *VbBlob
			}{
				vb:     vb,
				vbBlob: getDummyVbBlob(),
			})
		}

		for vb, vbi := range vbsToClose {
			vbBlob := vbi.unsetVbBlob()
			vbsStatus[OWNERSHIP_CLOSED] = append(vbsStatus[OWNERSHIP_CLOSED], struct {
				vb     uint16
				vbBlob *VbBlob
			}{
				vb:     vb,
				vbBlob: vbBlob,
			})
		}

	} else {
		for vb := range vbsToOwn {
			vbBlob, uuid, err := cm.getOwnership(vb, false)
			if errors.Is(err, errOwnerNotGivenUp) {
				nodesToVbs[uuid] = append(nodesToVbs[uuid], vb)
				continue
			}

			if err != nil {
				logging.Errorf("%s Error while taking over vbucket ownership: %v err: %v", logPrefix, vb, err)
				if !errors.Is(err, errKeyspaceNotFound) {
					// Ownership not closed continue
					continue
				}

				cm.keyspaceExists.Store(false)
				vbBlob = getDummyVbBlob()

				for vb := range vbsToOwn {
					vbsStatus[OWNERSHIP_OBTAINED] = append(vbsStatus[OWNERSHIP_OBTAINED], struct {
						vb     uint16
						vbBlob *VbBlob
					}{
						vb:     vb,
						vbBlob: vbBlob,
					})
				}
				break
			}

			vbsStatus[OWNERSHIP_OBTAINED] = append(vbsStatus[OWNERSHIP_OBTAINED], struct {
				vb     uint16
				vbBlob *VbBlob
			}{
				vb:     vb,
				vbBlob: vbBlob,
			})
		}

		for vb, vbBlobInternal := range vbsToClose {
			vbBlob, err := cm.closeOwnership(vb, vbBlobInternal)
			if err != nil {
				logging.Errorf("%s Error while closing ownership for: %d err: %v", logPrefix, vb, err)
				if !errors.Is(err, errKeyspaceNotFound) {
					// Ownership not closed continue
					continue
				}

				// keyspace is deleted
				cm.keyspaceExists.Store(false)
				for vb, vbi := range vbsToClose {
					vbBlob := vbi.unsetVbBlob()

					vbsStatus[OWNERSHIP_CLOSED] = append(vbsStatus[OWNERSHIP_CLOSED], struct {
						vb     uint16
						vbBlob *VbBlob
					}{
						vb:     vb,
						vbBlob: vbBlob,
					})
				}
				return nodesToVbs
			}

			vbsStatus[OWNERSHIP_CLOSED] = append(vbsStatus[OWNERSHIP_CLOSED], struct {
				vb     uint16
				vbBlob *VbBlob
			}{
				vb:     vb,
				vbBlob: vbBlob,
			})
		}
	}

	for _, vbs := range vbsStatus[OWNERSHIP_CLOSED] {
		cm.interruptCallback(OWNERSHIP_CLOSED, vbs.vb, vbs.vbBlob)
	}

	for _, vbs := range vbsStatus[OWNERSHIP_OBTAINED] {
		cm.interruptCallback(OWNERSHIP_OBTAINED, vbs.vb, vbs.vbBlob)
	}

	cm.Lock()
	for _, vbs := range vbsStatus[OWNERSHIP_CLOSED] {
		// closed so just delete from the vbsBlobSlice so that no more updates are done
		delete(cm.vbBlobSlice, vbs.vb)
		delete(cm.vbsToClose, vbs.vb)
	}

	for _, vbs := range vbsStatus[OWNERSHIP_OBTAINED] {
		delete(cm.vbsToOwn, vbs.vb)
	}
	cm.Unlock()

	return nodesToVbs
}

func (cm *checkpointManager) PollUntilOnDeployCompletes() *OnDeployCheckpoint {
	logPrefix := fmt.Sprintf("checkpointManager::PollUntilOnDeployCompletes[%s]", cm.checkpointConfig.AppLocation)

	failoverCheckTicker := time.NewTicker(failoverCheck)
	defer failoverCheckTicker.Stop()
	onDeployStatusCheckTicker := time.NewTicker(onDeployStatusCheck)
	defer onDeployStatusCheckTicker.Stop()

	ownerNode := ""
	for {
		select {
		case <-failoverCheckTicker.C:
			if ownerNode == "" {
				continue
			}

			if err := cm.healthCheck(ownerNode); err != nil {
				logging.Errorf("%s Failing OnDeploy since leader node %s is not alive", logPrefix, ownerNode)
				checkpoint := cm.PublishOnDeployStatus(FailedStateOnDeploy)
				return checkpoint
			}

		case <-onDeployStatusCheckTicker.C:
			_, checkpoint, err := readOnDeployCheckpoint(cm.checkpointConfig.AppLocation, cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace)
			if err != nil {
				if errors.Is(err, ErrDocumentNotFound) {
					checkpoint.Status = FailedStateOnDeploy
					return checkpoint
				}

				if errors.Is(err, errKeyspaceNotFound) {
					cm.keyspaceExists.Store(false)
					checkpoint.Status = FailedStateOnDeploy
					return checkpoint
				}
				continue
			}

			ownerNode = checkpoint.NodeUUID
			if checkpoint.Status != PendingOnDeploy {
				return checkpoint
			}
		}
	}
}

// PublishOnDeployStatus upserts the status field in the OnDeploy checkpoint
func (cm *checkpointManager) PublishOnDeployStatus(status OnDeployState) *OnDeployCheckpoint {

	gocbResult, checkpoint := pollAndGetCheckpoint(cm.checkpointConfig.AppLocation, cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace)
	// Some other node already written the status
	if checkpoint.Status != PendingOnDeploy {
		return checkpoint
	}

	cas := gocbResult.Cas()
	mutateIn := []gocb.MutateInSpec{gocb.UpsertSpec("on_deploy_status", status, upsertOptions)}
	key := getOnDeployKey(cm.checkpointConfig.AppLocation)

	for {
		err := subdocUpdate(cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace, key, cas, mutateIn)
		if err != nil {
			if errors.Is(err, ErrDocumentNotFound) {
				checkpoint.Status = FailedStateOnDeploy
				return checkpoint
			}

			if errors.Is(err, errKeyspaceNotFound) {
				cm.keyspaceExists.Store(false)
				checkpoint.Status = FailedStateOnDeploy
				return checkpoint
			}

			if errors.Is(err, gocb.ErrCasMismatch) {
				_, checkpoint = pollAndGetCheckpoint(cm.checkpointConfig.AppLocation, cm.getCollectionHandle(), cm.observer, cm.checkpointConfig.Keyspace)
				return checkpoint
			}
			continue
		}
		break
	}
	// Able to write the status
	checkpoint.Status = status
	return checkpoint
}

func pollAndGetCheckpoint(applocation application.AppLocation, collectionHandler *gocb.Collection,
	observer notifier.Observer, keyspace application.Keyspace) (gocbResult *gocb.GetResult, checkpoint *OnDeployCheckpoint) {

	var err error
	for {
		gocbResult, checkpoint, err = readOnDeployCheckpoint(applocation, collectionHandler, observer, keyspace)
		if err != nil {
			if errors.Is(err, ErrDocumentNotFound) {
				return nil, &OnDeployCheckpoint{
					Status: FailedStateOnDeploy,
				}
			}

			if errors.Is(err, errKeyspaceNotFound) {
				return nil, &OnDeployCheckpoint{
					Status: FailedStateOnDeploy,
				}
			}
			time.Sleep(onDeployStatusCheck)
			continue
		}
		return
	}
}
