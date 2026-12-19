package assistant_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type snapshotFakeState struct {
	mu sync.Mutex
	strictCursors bool
	epoch string
	head int64
	digestTo int64
	digests [][]driver.Value
	commandRows map[string][]driver.Value
	snapshotRows map[int64][]driver.Value
	slots map[int64][][]driver.Value
	sources [][]driver.Value
	sourcesBySlot map[string][][]driver.Value
	aspects [][]driver.Value
	proposalAspect string
	proposalSources []byte
	manifest []driver.Value
	materials [][]driver.Value
	proposals [][]driver.Value
	manifestReplay map[string][]driver.Value
	slotState string
	slotExpires any
	claims [][]driver.Value
	claimByID map[string][]driver.Value
	execs []string
	commits int
	pinnedSource string
}
type snapshotFakeDriver struct{ state *snapshotFakeState }
type snapshotFakeConn struct {
	state      *snapshotFakeState
	activeRows *snapshotFakeRows
}
type snapshotFakeTx struct{ state *snapshotFakeState }
type snapshotFakeRows struct {
	columns []string
	rows    [][]driver.Value
	conn    *snapshotFakeConn
}
type snapshotFakeResult int64

func (r snapshotFakeResult) LastInsertId()(int64,error){return 0,nil}
func (r snapshotFakeResult) RowsAffected()(int64,error){return int64(r),nil}
func snapshotRows(columns []string, rows ...[]driver.Value) *snapshotFakeRows { return &snapshotFakeRows{columns:columns,rows:rows} }
func (d snapshotFakeDriver) Open(string)(driver.Conn,error){return &snapshotFakeConn{state:d.state},nil}
func(c *snapshotFakeConn)Prepare(string)(driver.Stmt,error){return nil,errors.New("prepare unsupported")}
func(c *snapshotFakeConn)Close()error{return nil}
func(c *snapshotFakeConn)Begin()(driver.Tx,error){return snapshotFakeTx{c.state},nil}
func(c *snapshotFakeConn)BeginTx(context.Context,driver.TxOptions)(driver.Tx,error){return snapshotFakeTx{c.state},nil}
func(t snapshotFakeTx)Commit()error{t.state.mu.Lock();defer t.state.mu.Unlock();t.state.commits++;return nil}
func(t snapshotFakeTx)Rollback()error{return nil}
func(r *snapshotFakeRows)Columns()[]string{return r.columns}
func(r *snapshotFakeRows)Close()error{
	if r.conn != nil {
		r.conn.activeRows = nil
		r.conn = nil
	}
	return nil
}
func(r *snapshotFakeRows)Next(dest []driver.Value)error{if len(r.rows)==0{return io.EOF};copy(dest,r.rows[0]);r.rows=r.rows[1:];return nil}

func(c *snapshotFakeConn)QueryContext(_ context.Context,q string,args []driver.NamedValue)(driver.Rows,error){
	if c.activeRows != nil {
		return nil, errors.New("snapshot connection already has open rows")
	}
	rows, err := c.query(q, args)
	if err != nil {
		return nil, err
	}
	if c.state.strictCursors {
		c.activeRows = rows
		rows.conn = c
	}
	return rows, nil
}

func(c *snapshotFakeConn)query(q string,args []driver.NamedValue)(*snapshotFakeRows,error){
	q = strings.Join(strings.Fields(q), " ")
	s:=c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case q == "SELECT aspect FROM user_snapshot_aspects WHERE owner_id=$1 AND ledger_epoch=$2":
		if len(args) != 2 || args[0].Value != "owner" || args[1].Value != s.epoch {
			return nil, fmt.Errorf("unexpected aspect lookup: %v", args)
		}
		return snapshotRows([]string{"aspect"}, s.aspects...), nil
	case strings.HasPrefix(q,"SELECT ledger_epoch FROM memory_ledger_meta"):
		if len(args)!=0 { return nil,fmt.Errorf("epoch query args=%d",len(args)) }
		return snapshotRows([]string{"ledger_epoch"},[]driver.Value{s.epoch}),nil
	case strings.HasPrefix(q,"SELECT digest_id, ledger_epoch, from_version, to_version, changes FROM user_snapshot_digests"):
		return snapshotRows([]string{"digest_id","ledger_epoch","from_version","to_version","changes"},s.digests...),nil
	case strings.Contains(q,"SELECT command_sha256, snapshot_version FROM user_snapshots"):
		if len(args)!=3{return nil,fmt.Errorf("command replay args=%d",len(args))}
		if row:=s.commandRows[fmt.Sprint(args[2].Value)];row!=nil{return snapshotRows([]string{"command_sha256","snapshot_version"},row),nil}
		return snapshotRows([]string{"command_sha256","snapshot_version"}),nil
	case strings.Contains(q,"ORDER BY snapshot_version DESC LIMIT 1 FOR UPDATE"):
		if len(args)!=2{return nil,fmt.Errorf("latest args=%d",len(args))}
		if row:=s.snapshotRows[s.head];row!=nil{return snapshotRows([]string{"owner_id","ledger_epoch","snapshot_version","parent_version","base_revision","compiled_by_model","created_at"},row),nil}
		return snapshotRows([]string{"owner_id","ledger_epoch","snapshot_version","parent_version","base_revision","compiled_by_model","created_at"},[]driver.Value{"owner",s.epoch,s.head,s.head-1,s.head,"model",time.Now()}),nil
	case strings.Contains(q,"COALESCE(max(server_revision),0)"):
		if len(args)!=1{return nil,fmt.Errorf("revision head args=%d",len(args))}
		return snapshotRows([]string{"max"},[]driver.Value{int64(100)}),nil
	case strings.Contains(q,"COALESCE(max(to_version),0)"):
		if len(args)!=2{return nil,fmt.Errorf("digest from args=%d",len(args))}
		return snapshotRows([]string{"max"},[]driver.Value{s.digestTo}),nil
	case strings.Contains(q,"SELECT owner_id, ledger_epoch, snapshot_version, parent_version"):
		if strings.Contains(q, "ORDER BY snapshot_version DESC LIMIT 1") && len(args)==1 {
			if row:=s.snapshotRows[s.head];row!=nil{return snapshotRows([]string{"owner_id","ledger_epoch","snapshot_version","parent_version","base_revision","compiled_by_model","created_at"},row),nil}
		}
		if len(args)!=3{return nil,fmt.Errorf("snapshot by version args=%d",len(args))}
		if row:=s.snapshotRows[args[2].Value.(int64)];row!=nil{return snapshotRows([]string{"owner_id","ledger_epoch","snapshot_version","parent_version","base_revision","compiled_by_model","created_at"},row),nil}
		return snapshotRows([]string{"owner_id","ledger_epoch","snapshot_version","parent_version","base_revision","compiled_by_model","created_at"},[]driver.Value{"owner",s.epoch,args[2].Value,int64(0),int64(0),"model",time.Now()}),nil
	case strings.Contains(q,"SELECT slot_id, key, value_code"):
		if len(args)!=3{return nil,fmt.Errorf("slots args=%d",len(args))}
		return snapshotRows([]string{"slot_id","key","value_code","scope","aspect","kind","tag","tier","state","sensitivity_class","evidence_count","last_reinforced_at","expires_at"},s.slots[args[2].Value.(int64)]...),nil
	case strings.Contains(q,"SELECT memory_id, server_revision FROM user_snapshot_slot_sources"):
		if !strings.Contains(q, "ORDER BY memory_id, server_revision") { return nil,fmt.Errorf("slot sources missing order: %s",q) }
		if len(args)!=4{return nil,fmt.Errorf("slot sources args=%d",len(args))}
		if rows, ok := s.sourcesBySlot[fmt.Sprint(args[3].Value)]; ok { return snapshotRows([]string{"memory_id","server_revision"},rows...),nil }
		return snapshotRows([]string{"memory_id","server_revision"},s.sources...),nil
	case strings.Contains(q,"SELECT EXISTS(SELECT 1 FROM user_snapshot_aspects"):
		if len(args)!=3{return nil,fmt.Errorf("aspect registered args=%d",len(args))}
		return snapshotRows([]string{"exists"},[]driver.Value{true}),nil
	case strings.Contains(q,"SELECT aspect FROM user_snapshot_aspect_proposals"):
		if len(args)!=3{return nil,fmt.Errorf("proposal args=%d",len(args))}
		if strings.Contains(q,"sources") { return snapshotRows([]string{"aspect","sources"},[]driver.Value{s.proposalAspect,s.proposalSources}),nil }
		return snapshotRows([]string{"aspect"},[]driver.Value{s.proposalAspect}),nil
	case strings.Contains(q,"SELECT aspect, sources FROM user_snapshot_aspect_proposals"):
		if len(args)!=3{return nil,fmt.Errorf("proposal args=%d",len(args))}
		return snapshotRows([]string{"aspect","sources"},[]driver.Value{s.proposalAspect,s.proposalSources}),nil
	case strings.Contains(q,"SELECT forgotten_at IS NOT NULL, claim_status,") && strings.Contains(q,"verification_state"):
		if len(args)!=2{return nil,fmt.Errorf("claim verification args=%d",len(args))}
		if row:=s.claimByID[fmt.Sprint(args[1].Value)];row!=nil{return snapshotRows([]string{"forgotten","claim_status","verification_state","current_revision"},row),nil}
		return snapshotRows([]string{"forgotten","claim_status","verification_state","current_revision"},[]driver.Value{false,"supported","user_verified",int64(1)}),nil
	case strings.Contains(q,"SELECT pinned FROM memory_claims"):
		return snapshotRows([]string{"pinned"},[]driver.Value{false}),nil
	case strings.Contains(q,"SELECT source_id, data_class FROM memory_claims"):
		return snapshotRows([]string{"source_id","data_class"},[]driver.Value{"session-"+fmt.Sprint(args[1].Value),"personal"}),nil
	case strings.Contains(q,"SELECT forgotten_at IS NOT NULL, claim_status FROM memory_claims"):
		if len(args)!=2{return nil,fmt.Errorf("claim status args=%d",len(args))}
		if row:=s.claimByID[fmt.Sprint(args[1].Value)];row!=nil{return snapshotRows([]string{"forgotten","claim_status"},row[:2]),nil}
		return snapshotRows([]string{"forgotten","claim_status"},[]driver.Value{false,"supported"}),nil
	case strings.Contains(q,"SELECT forgotten_at IS NOT NULL, claim_status, current_revision, scope"):
		row := s.claimByID[fmt.Sprint(args[1].Value)]
		if row == nil && len(s.claims) > 0 { row = s.claims[0] }
		if row == nil { row = []driver.Value{true, "forgotten", int64(1)} }
		return snapshotRows([]string{"forgotten", "claim_status", "current_revision", "scope"}, append(row[:3:3], "work")), nil
	case strings.Contains(q,"SELECT forgotten_at IS NOT NULL, claim_status, data_class, allowed_purposes, permitted_routes, scope"):
		row := s.claimByID[fmt.Sprint(args[1].Value)]
		if len(row) < 5 { row = []driver.Value{false, "supported", "personal", []byte(`["chat"]`), []byte(`["route"]`)} }
		return snapshotRows([]string{"forgotten", "claim_status", "data_class", "allowed_purposes", "permitted_routes", "scope"}, append(row[:5:5], "work")), nil
	case strings.Contains(q,"SELECT forgotten_at IS NOT NULL, claim_status, data_class"):
		if row:=s.claimByID[fmt.Sprint(args[1].Value)];row!=nil && len(row)>=5 { return snapshotRows([]string{"forgotten","claim_status","data_class","allowed_purposes","permitted_routes"},row),nil }
		return snapshotRows([]string{"forgotten","claim_status","data_class","allowed_purposes","permitted_routes"},
			[]driver.Value{false,"supported","personal",[]byte(`["chat"]`),[]byte(`["route"]`)}),nil
	case strings.Contains(q,"SELECT COALESCE(max(snapshot_version),0)"):
		return snapshotRows([]string{"max"},[]driver.Value{s.head}),nil
	case strings.Contains(q,"SELECT state, expires_at FROM user_snapshot_slots"):
		return snapshotRows([]string{"state","expires_at"},[]driver.Value{s.slotState,s.slotExpires}),nil
	case strings.Contains(q,"SELECT proposal_id, aspect, sources, status FROM user_snapshot_aspect_proposals"):
		return snapshotRows([]string{"proposal_id","aspect","sources","status"},s.proposals...),nil
	case strings.Contains(q,"SELECT r.source_id, r.source_device_id, r.data_class FROM memory_revisions r"):
		if len(args)!=3{return nil,fmt.Errorf("revision source args=%d",len(args))}
		return snapshotRows([]string{"source_id","source_device_id","data_class"},[]driver.Value{"session","device","ordinary"}),nil
	case strings.Contains(q,"SELECT memory_id, server_revision FROM user_snapshot_slot_sources"):
		return snapshotRows([]string{"memory_id","server_revision"},s.sources...),nil
	case strings.Contains(q,"SELECT forgotten_at IS NOT NULL, claim_status,"):
		if len(args)!=2{return nil,fmt.Errorf("claim args=%d",len(args))}
		if row:=s.claimByID[fmt.Sprint(args[1].Value)];row!=nil{return snapshotRows([]string{"forgotten","claim_status","current_revision"},row),nil}
		if len(s.claims)>0{return snapshotRows([]string{"forgotten","claim_status","current_revision"},s.claims...),nil}
		return snapshotRows([]string{"forgotten","claim_status","current_revision"},[]driver.Value{true,"forgotten",int64(1)}),nil
	case strings.Contains(q,"SELECT turn_id, request_id, ledger_epoch"):
		if len(args)!=3{return nil,fmt.Errorf("manifest read args=%d",len(args))}
		if len(s.manifest)==0{return snapshotRows([]string{"turn_id","request_id","ledger_epoch","model_route","purpose","snapshot_version","loaded_aspects"}),nil}
		return snapshotRows([]string{"turn_id","request_id","ledger_epoch","model_route","purpose","snapshot_version","loaded_aspects"},s.manifest),nil
	case strings.Contains(q,"SELECT current_revision FROM memory_claims"):
		if len(args)!=2{return nil,fmt.Errorf("claim revision args=%d",len(args))}
		return snapshotRows([]string{"current_revision"},[]driver.Value{int64(1)}),nil
	case strings.Contains(q,"SELECT EXISTS(SELECT 1 FROM memory_revisions"):
		if len(args)!=3{return nil,fmt.Errorf("revision invalidation args=%d",len(args))}
		if !strings.Contains(q,"operation IN") { return snapshotRows([]string{"exists"},[]driver.Value{true}),nil }
		return snapshotRows([]string{"exists"},[]driver.Value{false}),nil
	case strings.Contains(q,"SELECT owner_id, ledger_epoch, turn_id, request_id, device_id"):
		if len(args)!=3{return nil,fmt.Errorf("manifest replay args=%d",len(args))}
		if row:=s.manifestReplay[fmt.Sprint(args[2].Value)];row!=nil{return snapshotRows([]string{"owner_id","ledger_epoch","turn_id","request_id","device_id","model_route","purpose","snapshot_version","loaded_aspects","recorded_at"},row),nil}
		return snapshotRows([]string{"owner_id","ledger_epoch","turn_id","request_id","device_id","model_route","purpose","snapshot_version","loaded_aspects","recorded_at"}),nil
	case strings.Contains(q,"SELECT material_id, kind, ref_id"):
		if len(args)!=3{return nil,fmt.Errorf("materials read args=%d",len(args))}
		return snapshotRows([]string{"material_id","kind","ref_id","sha256","scope","aspect","sources"},s.materials...),nil
	case strings.Contains(q, "SELECT data_class FROM memory_revisions"):
		if len(args) != 3 {
			return nil, fmt.Errorf("data_class args=%d", len(args))
		}
		return snapshotRows([]string{"data_class"}, []driver.Value{"personal"}), nil
	case strings.Contains(q,"SELECT last_value, is_called FROM memory_revisions_server_revision_seq"):
		return snapshotRows([]string{"last_value","is_called"},[]driver.Value{int64(7),true}),nil
	case strings.Contains(q, "INSERT INTO memory_revisions"):
		s.execs = append(s.execs, q)
		if len(args)>1 { s.pinnedSource=fmt.Sprint(args[1].Value) }
		return snapshotRows([]string{"server_revision"}, []driver.Value{int64(2)}), nil
	}
	return nil,errors.New("unexpected snapshot query: "+q)
}
func(c *snapshotFakeConn)ExecContext(_ context.Context,q string,args []driver.NamedValue)(driver.Result,error){
	if c.activeRows != nil {
		return nil, errors.New("snapshot connection already has open rows")
	}
	s:=c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	count:=strings.Count(q,"$") // every real placeholder is numbered once
	if count!=len(args){return nil,fmt.Errorf("exec args=%d placeholders=%d query=%s",len(args),count,q)}
	s.execs=append(s.execs,q)
	if strings.Contains(q, "INSERT INTO user_snapshot_aspects") {
		s.aspects = append(s.aspects, []driver.Value{args[2].Value})
	}
	if strings.Contains(q,"INSERT INTO user_snapshots") && len(args)==9 {
		version:=args[2].Value.(int64)
		s.head=version
		s.snapshotRows[version]=[]driver.Value{args[0].Value,args[1].Value,version,args[3].Value,args[4].Value,args[5].Value,args[6].Value}
	}
	return snapshotFakeResult(1),nil
}

var snapshotDriverSequence uint64
var snapshotDriverMu sync.Mutex
func newSnapshotStore(t *testing.T,state *snapshotFakeState)*assistant.SQLLedger{
	t.Helper()
	snapshotDriverMu.Lock()
	snapshotDriverSequence++
	name:=fmt.Sprintf("fake_snapshot_pg_%d",snapshotDriverSequence)
	sql.Register(name,snapshotFakeDriver{state})
	snapshotDriverMu.Unlock()
	db,err:=sql.Open(name,"");if err!=nil{t.Fatal(err)}
	if state.strictCursors {
		db.SetMaxOpenConns(1)
	}
	t.Cleanup(func(){db.Close()})
	store,err:=assistant.NewSQLLedger(db);if err!=nil{t.Fatal(err)}
	return store
}
func newSingleConnSnapshotStore(t *testing.T, state *snapshotFakeState) (*assistant.SQLLedger, context.Context) {
	t.Helper()
	state.strictCursors = true
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	return newSnapshotStore(t, state), ctx
}
func snapshotState() *snapshotFakeState{return &snapshotFakeState{aspects:[][]driver.Value{{"core"},{"work"},{"personal_dev"},{"daily"}},epoch:"epoch-test",head:1,digestTo:0,commandRows:map[string][]driver.Value{},snapshotRows:map[int64][]driver.Value{1:{"owner","epoch-test",int64(1),int64(0),int64(7),"model",time.Now()}},slots:map[int64][][]driver.Value{},proposalAspect:"hobbies",manifest:[]driver.Value{"turn","request","epoch-test","route","chat",int64(1),[]byte(`["core"]`)}}}
func write(owner,command string,parent int64) contracts.Write{return contracts.Write{Identity:contracts.Identity{OwnerID:owner,DeviceID:"device"},ExpectedLedgerEpoch:"epoch-test",CommandID:command,ParentVersion:parent}}

func TestSnapshotSQLCompileEpochAndTransaction(t *testing.T){
	state:=snapshotState();store:=newSnapshotStore(t,state)
	base:=contracts.CompileRequest{OwnerID:"owner",DeviceID:"worker",ExpectedLedgerEpoch:"wrong",CommandID:"c",CompiledByModel:"model"}
	_,err:=store.Compile(context.Background(),base);var epochErr *assistant.LedgerEpochMismatchError
	if !errors.As(err,&epochErr){t.Fatalf("epoch check error = %v",err)}
	base.ExpectedLedgerEpoch=state.epoch;base.CommandID="replay"
	state.commandRows["replay"]=[]driver.Value{"different",int64(1)}
	if _,err=store.Compile(context.Background(),base);!errors.Is(err,assistant.ErrIdempotencyMismatch){t.Fatalf("replay error = %v",err)}
	base.CommandID="normal";base.ParentVersion=1;base.FromRevision=7;base.ThroughRevision=7
	got,err:=store.Compile(context.Background(),base);if err!=nil{t.Fatal(err)}
	if got.SnapshotVersion!=2{t.Fatalf("version=%d",got.SnapshotVersion)}
}
func TestSnapshotSQLReadSnapshotExcludesSourceFreeActiveSlots(t *testing.T) {
	state:=snapshotState()
	now:=time.Now()
	state.slots[1]=[][]driver.Value{
		{"source-free","k","v","private","core","stable_profile","observed_pattern","tier1","active","ordinary",int64(1),now,nil},
		{"sourced","k2","v2","private","core","stable_profile","observed_pattern","tier1","active","ordinary",int64(1),now,nil},
	}
	state.sourcesBySlot=map[string][][]driver.Value{"source-free":{},"sourced":{{"memory",int64(1)}}}
	state.claimByID=map[string][]driver.Value{"memory":{false,"active","personal",[]byte(`["chat"]`),[]byte(`["route"]`)}}
	store,ctx:=newSingleConnSnapshotStore(t,state)
	got,err:=store.ReadSnapshot(ctx,contracts.SnapshotQuery{
		Identity:contracts.Identity{OwnerID:"owner",DeviceID:"device"},Purpose:"chat",ModelRoute:"route",
	})
	if err!=nil{t.Fatal(err)}
	if len(got.Slots)!=1||got.Slots[0].SlotID!="sourced"{t.Fatalf("visible slots=%+v",got.Slots)}
}
func TestSnapshotSQLCompileRejectsLiveTier3ActiveContextExpiry(t *testing.T) {
	for _,tc:=range []struct{name,kind,tier,state string}{{"tier3","stable_profile","tier3","candidate"},{"live_active_context","active_context","tier1","active"}}{
		t.Run(tc.name,func(t *testing.T){
			state:=snapshotState()
			state.slots[1]=[][]driver.Value{{"target","k","v","private","core",tc.kind,"observed_pattern",tc.tier,tc.state,"ordinary",int64(1),time.Now(),time.Now().Add(time.Hour)}}
			state.sourcesBySlot=map[string][][]driver.Value{"target":{{"memory",int64(1)}}}
			state.claimByID=map[string][]driver.Value{"memory":{false,"active",int64(1)}}
			store:=newSnapshotStore(t,state)
			_,err:=store.Compile(context.Background(),contracts.CompileRequest{
				OwnerID:"owner",DeviceID:"worker",ExpectedLedgerEpoch:state.epoch,CommandID:"expire-"+tc.name,
				CompiledByModel:"model",ParentVersion:1,FromRevision:7,ThroughRevision:7,
				Patches:[]contracts.SnapshotPatch{{Op:contracts.OpExpire,SlotID:"target"}},
			})
			if !errors.Is(err,assistant.ErrInvalidMutation){t.Fatalf("expiry error=%v",err)}
		})
	}
}
func TestSnapshotSQLListProposalsFiltersForgottenSources(t *testing.T) {
	state:=snapshotState()
	state.proposals=[][]driver.Value{
		{"valid","hobbies",[]byte(`[{"memory_id":"live","server_revision":1}]`),"pending"},
		{"forgotten","work",[]byte(`[{"memory_id":"gone","server_revision":1}]`),"pending"},
	}
	state.claimByID=map[string][]driver.Value{"live":{false,"active",int64(1)},"gone":{true,"forgotten",int64(1)}}
	store,ctx:=newSingleConnSnapshotStore(t,state)
	got,err:=store.ListProposals(ctx,contracts.Identity{OwnerID:"owner",DeviceID:"device"})
	if err!=nil{t.Fatal(err)}
	if len(got.Proposals)!=1||got.Proposals[0].ProposalID!="valid"{t.Fatalf("proposals=%+v",got.Proposals)}
}
func TestSnapshotSQLRecordManifestSlotRequiresActiveUnexpiredSlot(t *testing.T) {
	cases:=[]struct{name,state string; expires any}{{"non_active","candidate",nil},{"expired","active",time.Now().Add(-time.Hour)}}
	for _,tc:=range cases {
		t.Run(tc.name,func(t *testing.T){
			state:=snapshotState();state.slotState=tc.state;state.slotExpires=tc.expires
			state.sourcesBySlot=map[string][][]driver.Value{"slot":{{"memory",int64(1)}}}
			store:=newSnapshotStore(t,state)
			manifest:=contracts.TurnContextManifest{OwnerID:"owner",DeviceID:"device",LedgerEpoch:state.epoch,
				TurnID:"turn",RequestID:"request",ModelRoute:"route",Purpose:"chat",SnapshotVersion:1,
				Materials:[]contracts.TurnMaterial{{MaterialID:"material",Kind:"slot",RefID:"slot",SHA256:strings.Repeat("a",64)}}}
			if _,err:=store.RecordManifest(context.Background(),manifest);!errors.Is(err,assistant.ErrSnapshotInvalid){
				t.Fatalf("slot state %q expiry %v error=%v",tc.state,tc.expires,err)
			}
		})
	}
}
func TestSnapshotSQLRecordManifestExactReplayReloadsOrderedMaterials(t *testing.T) {
	state:=snapshotState();state.slotState="active"
	state.sourcesBySlot=map[string][][]driver.Value{"slot-a":{{"memory-a",int64(1)}},"slot-b":{{"memory-b",int64(2)}}}
	aspects,_:=json.Marshal([]contracts.AspectID{contracts.AspectCore})
	sourcesA,_:=json.Marshal([]contracts.SnapshotSource{{MemoryID:"memory-a",ServerRevision:1}})
	sourcesB,_:=json.Marshal([]contracts.SnapshotSource{{MemoryID:"memory-b",ServerRevision:2}})
	recorded:=time.Date(2026,1,2,3,4,5,0,time.UTC)
	state.manifestReplay=map[string][]driver.Value{"turn": {"owner",state.epoch,"turn","request","device","route","chat",int64(1),aspects,recorded}}
	state.materials=[][]driver.Value{
		{"first","slot","slot-a",strings.Repeat("a",64),"private","core",sourcesA},
		{"second","slot","slot-b",strings.Repeat("b",64),"private","core",sourcesB},
	}
	store:=newSnapshotStore(t,state)
	input:=contracts.TurnContextManifest{OwnerID:"owner",DeviceID:"device",LedgerEpoch:state.epoch,TurnID:"turn",RequestID:"request",
		ModelRoute:"route",Purpose:"chat",SnapshotVersion:1,LoadedAspects:[]contracts.AspectID{contracts.AspectCore},
		Materials:[]contracts.TurnMaterial{{MaterialID:"first",Kind:"slot",RefID:"slot-a",SHA256:strings.Repeat("a",64),Scope:"private",Aspect:contracts.AspectCore},
			{MaterialID:"second",Kind:"slot",RefID:"slot-b",SHA256:strings.Repeat("b",64),Scope:"private",Aspect:contracts.AspectCore}}}
	got,err:=store.RecordManifest(context.Background(),input);if err!=nil{t.Fatal(err)}
	if len(got.Materials)!=2||got.Materials[0].MaterialID!="first"||got.Materials[1].MaterialID!="second"||
		len(got.Materials[0].Sources)!=1||got.Materials[0].Sources[0].MemoryID!="memory-a"||
		got.Materials[1].Sources[0].MemoryID!="memory-b"{
		t.Fatalf("replayed materials=%+v",got.Materials)
	}
}
func TestSnapshotSQLDecideAspectAndSlot(t *testing.T){
	state:=snapshotState();state.proposalSources=[]byte(`[{"memory_id":"memory","server_revision":1}]`)
	state.claimByID=map[string][]driver.Value{"memory":{false,"active",int64(1)}}
	store:=newSnapshotStore(t,state);ctx:=context.Background()
	if _,err:=store.DecideAspect(ctx,contracts.AspectDecision{Write:write("owner","aspect",1),ProposalID:"p",Decision:"confirm"});err!=nil{t.Fatal(err)}
	if !hasSnapshotExec(state,"INSERT INTO user_snapshot_aspects"){t.Fatal("confirmed aspect was not registered")}
	snapIdx, aspectIdx := -1, -1
	for i, exec := range state.execs {
		if snapIdx < 0 && strings.Contains(exec, "INSERT INTO user_snapshots") { snapIdx = i }
		if aspectIdx < 0 && strings.Contains(exec, "INSERT INTO user_snapshot_aspects") { aspectIdx = i }
	}
	if snapIdx < 0 || aspectIdx < 0 || snapIdx > aspectIdx {
		t.Fatalf("FK violation ordering: user_snapshots idx=%d, user_snapshot_aspects idx=%d", snapIdx, aspectIdx)
	}
	slot:=contracts.SnapshotSlot{SlotID:"slot",Key:"k",ValueCode:"v",Scope:"private",Aspect:contracts.AspectCore,Kind:contracts.SlotStableProfile,Tag:contracts.TagObservedPattern,Tier:contracts.Tier1,State:contracts.StateCandidate,Sources:[]contracts.SnapshotSource{{MemoryID:"memory",ServerRevision:1}},LastReinforcedAt:time.Now(),EvidenceCount:1}
	state.head=1;state.snapshotRows[1]=[]driver.Value{"owner",state.epoch,int64(1),int64(0),int64(7),"model",time.Now()}
	state.slots[1]=[][]driver.Value{{"slot","k","v","private","core","stable_profile","observed_pattern","tier1","candidate","ordinary",int64(1),time.Now(),nil}}
	_,err:=store.DecideSlot(ctx,contracts.SlotDecision{Write:write("owner","reject-slot",1),SlotID:slot.SlotID,Decision:"reject"});if err!=nil{t.Fatal(err)}
	state.head=1
	state.slots[1][0][8]="active"
	state.sources=[][]driver.Value{{"memory-2",int64(2)},{"memory",int64(1)}}
	state.claims=[][]driver.Value{{false,"active",int64(1)}}
	state.claimByID=map[string][]driver.Value{"memory":{false,"active","user_verified",int64(1)},"memory-2":{false,"active","supported",int64(2)}}
	_,err=store.DecideSlot(ctx,contracts.SlotDecision{Write:write("owner","pin-slot",1),SlotID:slot.SlotID,Decision:"pin"});if err!=nil{t.Fatal(err)}
	if state.pinnedSource!="memory" { t.Fatalf("pin mutated source %q, want verified source memory",state.pinnedSource) }
	if !hasSnapshotExec(state,"INSERT INTO memory_revisions"){t.Fatal("pinned slot did not write revision")}
	if !hasSnapshotExec(state,"INSERT INTO user_snapshot_slot_sources"){t.Fatal("pin did not persist source dependencies")}
}
func TestSnapshotSQLDecideAspectRejectsForgottenSource(t *testing.T) {
	state:=snapshotState();state.proposalSources=[]byte(`[{"memory_id":"gone","server_revision":1}]`)
	state.claimByID=map[string][]driver.Value{"gone":{true,"forgotten",int64(1)}}
	store:=newSnapshotStore(t,state)
	_,err:=store.DecideAspect(context.Background(),contracts.AspectDecision{Write:write("owner","reject-forgotten-aspect",1),ProposalID:"p",Decision:"confirm"})
	if !errors.Is(err,assistant.ErrSnapshotInvalid){t.Fatalf("forgotten proposal source error=%v",err)}
}

func TestSnapshotSQLCompileReinforceMergesExistingSlot(t *testing.T) {
	state:=snapshotState()
	state.slots[1]=[][]driver.Value{{"slot","layout","compact","private","core","stable_profile","observed_pattern","tier1","candidate","ordinary",int64(1),time.Now(),nil}}
	state.sources=[][]driver.Value{{"old",int64(1)}}
	state.claimByID=map[string][]driver.Value{"old":{false,"active",int64(1)},"new":{false,"active",int64(8)}}
	store,ctx:=newSingleConnSnapshotStore(t,state)
	request:=contracts.CompileRequest{OwnerID:"owner",DeviceID:"worker",ExpectedLedgerEpoch:state.epoch,
		CommandID:"reinforce",CompiledByModel:"model",ParentVersion:1,FromRevision:7,ThroughRevision:9,
		Patches:[]contracts.SnapshotPatch{{Op:contracts.OpReinforce,SlotID:"slot",Key:"layout",ValueCode:"compact",
			Scope:"private",Aspect:contracts.AspectCore,Kind:contracts.SlotStableProfile,Tag:contracts.TagObservedPattern,
			Tier:contracts.Tier1,Sources:[]contracts.SnapshotSource{{MemoryID:"new",ServerRevision:8}}}}}
	got,err:=store.Compile(ctx,request)
	if err!=nil{t.Fatal(err)}
	if len(got.Slots)!=1||got.Slots[0].SlotID!="slot"{t.Fatalf("slots=%+v",got.Slots)}
	if !hasSnapshotExec(state,"INSERT INTO user_snapshot_observations"){t.Fatal("observation was not recorded")}
	execs := joinSnapshotExecs(state)
	snapshotInsert := strings.Index(execs, "INSERT INTO user_snapshots")
	slotInsert := strings.Index(execs, "INSERT INTO user_snapshot_slots")
	observationInsert := strings.Index(execs, "INSERT INTO user_snapshot_observations")
	if snapshotInsert < 0 || slotInsert < snapshotInsert || observationInsert < slotInsert {
		t.Fatalf("snapshot inserts are out of FK order: %v", state.execs)
	}
}
func TestSnapshotSQLRollback(t *testing.T){
	state:=snapshotState();state.head=2;state.snapshotRows[2]=[]driver.Value{"owner",state.epoch,int64(2),int64(1),int64(11),"model",time.Now()}
	store:=newSnapshotStore(t,state)
	got,err:=store.Rollback(context.Background(),contracts.RollbackRequest{Write:write("owner","rollback",2),TargetVersion:0})
	if err!=nil{t.Fatal(err)}
	if got.BaseRevision!=11||got.ParentVersion!=2||got.SnapshotVersion!=3{t.Fatalf("rollback snapshot=%+v",got)}
	if !hasSnapshotExec(state,"INSERT INTO user_snapshots"){t.Fatal("rollback snapshot not inserted")}
}
func TestSnapshotSQLRollbackKeepsRejectionAndOmitsForgottenSlots(t *testing.T) {
	state:=snapshotState();state.head=2
	state.snapshotRows[0]=[]driver.Value{"owner",state.epoch,int64(0),int64(0),int64(0),"model",time.Now()}
	state.snapshotRows[2]=[]driver.Value{"owner",state.epoch,int64(2),int64(1),int64(9),"model",time.Now()}
	mk:=func(id,value,stateName string)[]driver.Value{return []driver.Value{id,id,value,"private","core","stable_profile","observed_pattern","tier1",stateName,"ordinary",int64(1),time.Now(),nil}}
	state.slots[0]=[][]driver.Value{mk("keep","value","active"),mk("gone","secret","active")}
	state.slots[2]=[][]driver.Value{mk("keep","value","rejected"),mk("gone","secret","active")}
	state.sourcesBySlot=map[string][][]driver.Value{"keep":{{"live",int64(1)}},"gone":{{"forgotten",int64(1)}}}
	state.claimByID=map[string][]driver.Value{"live":{false,"active",int64(1)},"forgotten":{true,"forgotten",int64(1)}}
	store:=newSnapshotStore(t,state)
	got,err:=store.Rollback(context.Background(),contracts.RollbackRequest{Write:write("owner","rollback-filter",2),TargetVersion:0})
	if err!=nil{t.Fatal(err)}
	if len(got.Slots)!=1||got.Slots[0].SlotID!="keep"||got.Slots[0].State!=contracts.StateRejected{
		t.Fatalf("rollback slots=%+v",got.Slots)
	}
}
func TestSnapshotSQLPublishSnapshotDigest(t *testing.T){
	state:=snapshotState();state.head=1;store:=newSnapshotStore(t,state)
	digest,err:=store.PublishSnapshotDigest(context.Background(),"owner");if err!=nil{t.Fatal(err)}
	if digest==nil{t.Fatal("expected digest")}
	if !hasSnapshotExec(state,"INSERT INTO user_snapshot_digests")||!hasSnapshotExec(state,"INSERT INTO device_outbox_events"){t.Fatalf("digest/outbox inserts missing: %v",state.execs)}
	if !strings.Contains(joinSnapshotExecs(state),"snapshot_diff")||!strings.Contains(joinSnapshotExecs(state),"'snapshot'"){t.Fatal("outbox origin/source literals missing")}
	state.head=state.digestTo
	digest,err=store.PublishSnapshotDigest(context.Background(),"owner");if err!=nil||digest!=nil{t.Fatalf("no-op digest=%v err=%v",digest,err)}
}
func TestSnapshotSQLListDigestsSuppressesForgottenChange(t *testing.T) {
	state:=snapshotState()
	changes,_:=json.Marshal([]contracts.SnapshotChange{
		{SlotID:"forgotten-slot",Change:"rolled_back",SourceMemoryIDs:[]string{"forgotten-memory"}},
		{SlotID:"live-slot",Change:"promoted",SourceMemoryIDs:[]string{"live-memory"}},
	})
	state.digests=[][]driver.Value{{"digest",state.epoch,int64(0),int64(1),changes}}
	state.claimByID=map[string][]driver.Value{
		"forgotten-memory":{true,"forgotten"},
		"live-memory":{false,"supported"},
	}
	store,ctx:=newSingleConnSnapshotStore(t,state)
	got,err:=store.ListDigests(ctx,contracts.DigestQuery{
		Identity:contracts.Identity{OwnerID:"owner"},
	})
	if err!=nil{t.Fatal(err)}
	if len(got.Digests)!=1||len(got.Digests[0].Changes)!=1||
		got.Digests[0].Changes[0].SlotID!="live-slot"||
		got.Digests[0].Changes[0].Change!="promoted"||
		len(got.Digests[0].Changes[0].SourceMemoryIDs)!=1||
		got.Digests[0].Changes[0].SourceMemoryIDs[0]!="live-memory" {
		t.Fatalf("digest list=%+v",got)
	}
}
func TestSnapshotSQLDigestPreservesRepeatedSlotTransitionsInVersionOrder(t *testing.T) {
	state:=snapshotState();state.head=2
	for version:=int64(0);version<=2;version++ { state.snapshotRows[version]=[]driver.Value{"owner",state.epoch,version,version-1,version,"model",time.Now()} }
	mk:=func(value,stateName string)[]driver.Value{return []driver.Value{"slot","key",value,"private","core","stable_profile","observed_pattern","tier1",stateName,"ordinary",int64(1),time.Now(),nil}}
	state.slots[0]=nil
	state.slots[1]=[][]driver.Value{mk("a","active")}
	state.slots[2]=[][]driver.Value{mk("b","active")}
	state.sourcesBySlot=map[string][][]driver.Value{"slot":{{"memory",int64(1)}}}
	store:=newSnapshotStore(t,state)
	digest,err:=store.PublishSnapshotDigest(context.Background(),"owner");if err!=nil{t.Fatal(err)}
	if len(digest.Changes)!=2||digest.Changes[0].SlotID!="slot"||digest.Changes[0].Change!="promoted"||
		digest.Changes[1].SlotID!="slot"||digest.Changes[1].Change!="modified"{
		t.Fatalf("ordered transitions=%+v",digest.Changes)
	}
}
func TestSnapshotSQLDigestSkipsUnchangedRejectedAndPinnedAndKeepsRollbackSources(t *testing.T) {
	state:=snapshotState();state.head=3
	for version:=int64(0);version<=3;version++ { state.snapshotRows[version]=[]driver.Value{"owner",state.epoch,version,version-1,version,"model",time.Now()} }
	mk:=func(id,value,kind,stateName string)[]driver.Value{return []driver.Value{id,id,value,"private","core",kind,"observed_pattern","tier1",stateName,"ordinary",int64(1),time.Now(),nil}}
	state.slots[0]=[][]driver.Value{mk("rejected","same","stable_profile","rejected"),mk("pinned","same","pinned_rules","active"),mk("removed","old","stable_profile","active")}
	state.slots[1]=[][]driver.Value{mk("rejected","same","stable_profile","rejected"),mk("pinned","same","pinned_rules","active"),mk("removed","old","stable_profile","active")}
	state.slots[2]=[][]driver.Value{mk("rejected","same","stable_profile","rejected"),mk("pinned","same","pinned_rules","active")}
	state.slots[3]=[][]driver.Value{mk("rejected","same","stable_profile","rejected"),mk("pinned","same","pinned_rules","active")}
	state.sourcesBySlot=map[string][][]driver.Value{"rejected":{{"rejected-source",int64(1)}},"pinned":{{"pinned-source",int64(2)}},"removed":{{"z-source",int64(3)},{"a-source",int64(1)},{"a-source",int64(1)}}}
	store:=newSnapshotStore(t,state)
	digest,err:=store.PublishSnapshotDigest(context.Background(),"owner");if err!=nil{t.Fatal(err)}
	if len(digest.Changes)!=1||digest.Changes[0].SlotID!="removed"||digest.Changes[0].Change!="rolled_back"||
		len(digest.Changes[0].SourceMemoryIDs)!=2||digest.Changes[0].SourceMemoryIDs[0]!="a-source"||digest.Changes[0].SourceMemoryIDs[1]!="z-source" {
		t.Fatalf("digest changes=%+v",digest.Changes)
	}
}
func TestSnapshotSQLRecordManifestAndForgottenTrace(t *testing.T){
	state:=snapshotState();store,ctx:=newSingleConnSnapshotStore(t,state)
	m:=contracts.TurnContextManifest{OwnerID:"owner",DeviceID:"device",LedgerEpoch:state.epoch,TurnID:"turn-new",RequestID:"request-new",ModelRoute:"route",Purpose:"chat",SnapshotVersion:1,LoadedAspects:[]contracts.AspectID{contracts.AspectCore},Materials:[]contracts.TurnMaterial{{MaterialID:"material",Kind:"revision",RefID:"memory",SHA256:strings.Repeat("a",64),Scope:"private",Aspect:contracts.AspectCore,Sources:[]contracts.SnapshotSource{{MemoryID:"memory",ServerRevision:1}}}}}
	if _,err:=store.RecordManifest(ctx,m);err!=nil{t.Fatal(err)}
	if !hasSnapshotExec(state,"INSERT INTO turn_context_manifests")||!hasSnapshotExec(state,"INSERT INTO turn_manifest_materials"){t.Fatal("manifest/material inserts missing")}
	raw,_:=json.Marshal([]contracts.AspectID{contracts.AspectCore})
	state.manifest=[]driver.Value{"turn","request",state.epoch,"route","chat",int64(1),raw}
	sources,_:=json.Marshal([]contracts.SnapshotSource{{MemoryID:"memory",ServerRevision:1}})
	state.materials=[][]driver.Value{{"material","revision","memory",strings.Repeat("a",64),"private","core",sources}}
	trace,err:=store.Trace(ctx,contracts.TurnTraceQuery{Identity:contracts.Identity{OwnerID:"owner",DeviceID:"device"},TurnID:"turn"})
	if err!=nil{t.Fatal(err)}
	if len(trace.SuppliedContext)!=1||trace.SuppliedContext[0].Display!="[forgotten]"||trace.SuppliedContext[0].Material!=nil{t.Fatalf("trace=%+v",trace)}
}
func hasSnapshotExec(s *snapshotFakeState,part string)bool{return strings.Contains(joinSnapshotExecs(s),part)}
func joinSnapshotExecs(s *snapshotFakeState)string{s.mu.Lock();defer s.mu.Unlock();return strings.Join(s.execs,"\n")}

func routingSnapshotState() *snapshotFakeState {
	state := snapshotState()
	for _, aspect := range []string{"core", "work", "daily", "personal_dev", "finance"} {
		state.slots[1] = append(state.slots[1], []driver.Value{
			aspect, "layout", "compact", aspect, aspect, "stable_profile", "observed_pattern",
			"tier1", "active", "ordinary", int64(1), time.Now(), nil,
		})
	}
	state.sources = [][]driver.Value{{"memory", int64(1)}}
	state.claims = [][]driver.Value{{false, "active", int64(1)}}
	state.claimByID = map[string][]driver.Value{"memory": {false, "active", "personal", []byte(`["chat"]`), []byte(`["route"]`)}}
	return state
}

func TestSnapshotSQLTaskTagRouting(t *testing.T) {
	store, ctx := newSingleConnSnapshotStore(t, routingSnapshotState())
	for _, tc := range []struct {
		tags []string
		explicit contracts.AspectID
		want string
	}{
		{[]string{"work"}, "", "core,work"},
		{[]string{"work", "daily"}, "", "core"},
		{[]string{"work"}, "daily", "core,daily"},
	} {
		got, err := store.ReadSnapshot(ctx, contracts.SnapshotQuery{
			Identity: contracts.Identity{OwnerID: "owner", DeviceID: "device"},
			Purpose: "chat", ModelRoute: "route", Aspect: tc.explicit, TaskTags: tc.tags,
		})
		if err != nil { t.Fatal(err) }
		var ids []string
		for _, slot := range got.Slots { ids = append(ids, slot.SlotID) }
		if strings.Join(ids, ",") != tc.want { t.Errorf("tags=%v aspect=%q slots=%v, want %s", tc.tags, tc.explicit, ids, tc.want) }
	}
}
